"""Integrated live run of the Theme 3 system on real TCP sockets.

Components, all real network services on 127.0.0.1:
  - 3 node agents (RPC servers): reserve / release CPU for sessions; each publishes
    telemetry to the Kafka-semantics topic every 0.5 s (bus.make_bus()).
  - allocator: consumes telemetry, places sessions best-fit, records every session in the
    distributed state store (DSM, compare-and-set), detects dead nodes by missing telemetry
    and fails their sessions over.
  - DFS: NameNode + 3 DataNodes, replication factor 2; the allocation table is snapshotted
    to the file system every 3 s.

Timeline (seconds from start), with deliberate failures:
   8  kill node edge-1 (crash: sessions in memory are lost)
  14  restart edge-1 (empty)
  16  kill DataNode dn1 (a storage replica)
  18  read back the latest snapshot and verify its checksum
  30  stop the workload, reconcile, write results

Checks at the end: every session's node in the state store matches the node that really
holds it; the latest snapshot reads back and matches the hash it was written with.

    python3 live_demo.py [--out results]
    KAFKA_BOOTSTRAP=host:9092 python3 live_demo.py   # use a real broker for telemetry
"""
import argparse
import hashlib
import json
import os
import random
import sys
import threading
import time
import zlib

from bus import TELEMETRY_TOPIC, make_bus
from dfs import DataNode, DFSClient, NameNode
from dsm import DSMClient, StateStore
from rpc import RemoteError, RPCClient, RPCError, RPCServer

T0 = time.monotonic()
LOG = []
LOCK_LOG = threading.Lock()


def log(msg):
    line = f"[{time.monotonic() - T0:6.2f}s] {msg}"
    with LOCK_LOG:
        LOG.append(line)
    print(line, flush=True)


class NodeAgent:
    def __init__(self, name, cap, bus, hb_s=0.5, seed=0):
        self.name, self.cap, self.bus, self.hb_s = name, cap, bus, hb_s
        self.sess = {}
        self.bg = 0.0
        self.lock = threading.Lock()
        self.alive = False
        self.server = None
        self.port = 0
        self.rng = random.Random(seed)

    def _used(self):
        return sum(self.sess.values())

    def _handlers(self):
        def reserve(sid, cpu):
            with self.lock:
                if self._used() + self.bg + cpu > self.cap:
                    raise RuntimeError(f"{self.name} has no capacity for {sid}")
                self.sess[sid] = cpu
                return True

        def release(sid):
            with self.lock:
                return self.sess.pop(sid, None) is not None

        def held():
            with self.lock:
                return sorted(self.sess)

        return {"reserve": reserve, "release": release, "held": held}

    def start(self):
        self.server = RPCServer(self._handlers(), port=self.port).start()
        self.port = self.server.address[1]
        self.alive = True
        threading.Thread(target=self._telemetry_loop, daemon=True).start()
        return self

    @property
    def addr(self):
        return ("127.0.0.1", self.port)

    def _telemetry_loop(self):
        while self.alive:
            if self.rng.random() < 0.3:              # background load changes in bursts
                self.bg = self.rng.uniform(0, 0.3) * self.cap
            with self.lock:
                used = self._used()
            self.bus.publish(TELEMETRY_TOPIC, self.name,
                             {"node": self.name, "cpu_bg": self.bg, "cpu_used": used},
                             ts=time.monotonic())
            time.sleep(self.hb_s)

    def kill(self):
        self.alive = False
        self.server.stop()
        with self.lock:
            self.sess.clear()                        # a crash loses in-memory sessions


class Allocator:
    def __init__(self, agents, dsm_addr, bus, hb_window=1.5):
        self.names = [a.name for a in agents]
        self.cap = {a.name: a.cap for a in agents}
        self.clients = {a.name: RPCClient(a.addr, timeout=0.5) for a in agents}
        self.dsm = DSMClient(dsm_addr)
        self.bus = bus
        self.bus.create_topic(TELEMETRY_TOPIC, partitions=3)
        self.hb_window = hb_window
        self.lock = threading.RLock()
        self.assign = {}                              # sid -> (node, cpu): the allocator's own ledger
        self.bg = {n: 0.0 for n in self.names}
        self.last = {n: time.monotonic() for n in self.names}
        self.suspect = set()
        self.failover_events = []
        self.placed = self.rejected = self.departed = 0
        self.stale_released = 0

    def _alive(self, n):
        return time.monotonic() - self.last[n] <= self.hb_window

    def _own(self, n):
        return sum(c for (nn, c) in self.assign.values() if nn == n)

    def _free(self, n):
        return self.cap[n] - self._own(n) - self.bg[n]

    def consume(self):
        for r in self.bus.poll("allocator-live", TELEMETRY_TOPIC):
            v = r["value"]
            self.bg[v["node"]] = v["cpu_bg"]
            self.last[v["node"]] = time.monotonic()
        with self.lock:
            for n in self.names:
                if self._alive(n):
                    if n in self.suspect:
                        self.suspect.discard(n)
                        log(f"{n} telemetry resumed")
                elif n not in self.suspect:
                    self.suspect.add(n)
                    log(f"{n} suspected dead: no telemetry for > {self.hb_window}s")
                    self._failover(n)

    def reconcile(self):
        """Anti-entropy: a node may hold reservations the ledger no longer knows about
        (e.g. after a false failover). Release them so capacity is not leaked."""
        released = 0
        with self.lock:
            for n in self.names:
                if n in self.suspect:
                    continue
                try:
                    held = set(self.clients[n].call("held"))
                except (RPCError, RemoteError):
                    continue
                expected = {sid for sid, (nn, _c) in self.assign.items() if nn == n}
                for sid in sorted(held - expected):
                    try:
                        self.clients[n].call("release", sid=sid)
                        released += 1
                    except (RPCError, RemoteError):
                        pass
        if released:
            log(f"reconcile: released {released} stale reservation(s)")
        self.stale_released += released

    def place(self, sid, cpu, exclude=()):
        with self.lock:
            cands = [n for n in self.names
                     if n not in exclude and n not in self.suspect and self._free(n) >= cpu]
            cands.sort(key=lambda n: self._free(n) - cpu)        # best fit
            for n in cands:
                try:
                    self.clients[n].call("reserve", sid=sid, cpu=cpu)
                except (RPCError, RemoteError):
                    continue
                self.assign[sid] = (n, cpu)
                self.dsm.cas_update(f"sess/{sid}",
                                    lambda _v, n=n: {"node": n, "cpu": cpu, "state": "active"})
                return n
            return None

    def depart(self, sid):
        with self.lock:
            if sid not in self.assign:
                return
            n, _cpu = self.assign.pop(sid)
            self.departed += 1
        try:
            self.clients[n].call("release", sid=sid)
        except (RPCError, RemoteError):
            pass
        self.dsm.cas_update(f"sess/{sid}", lambda v: {**v, "state": "ended"})

    def _failover(self, dead):
        moved, lost = [], []
        for sid, (n, cpu) in sorted(list(self.assign.items())):
            if n != dead:
                continue
            del self.assign[sid]
            new = self.place(sid, cpu, exclude={dead})
            if new is None:
                lost.append(sid)
                self.dsm.cas_update(f"sess/{sid}", lambda v: {**v, "state": "lost"})
            else:
                moved.append((sid, new))
        self.failover_events.append({"node": dead, "t": round(time.monotonic() - T0, 2),
                                     "moved": len(moved), "lost": len(lost)})
        log(f"failover from {dead}: {len(moved)} sessions re-placed, {len(lost)} lost")


def workload(alloc, stop, rng):
    sid = 0
    while not stop.is_set():
        time.sleep(rng.expovariate(2.0))
        sid += 1
        name, cpu = f"s{sid:04d}", rng.uniform(0.5, 2.0)
        if alloc.place(name, cpu) is None:
            alloc.rejected += 1
        else:
            alloc.placed += 1
            threading.Timer(rng.uniform(4, 10), alloc.depart, args=(name,)).start()


def snapshots(alloc, dfs, stop, out):
    k = 0
    while not stop.wait(3.0):
        with alloc.lock:
            table = {sid: {"node": n, "cpu": c} for sid, (n, c) in alloc.assign.items()}
        k += 1
        body = json.dumps({"seq": k, "sessions": table}, sort_keys=True).encode()
        try:
            dfs.write(f"/snapshots/{k:04d}.json", body)
            dfs.write("/snapshots/latest.json", body)
            out["ok"].append((k, hashlib.sha256(body).hexdigest()))
        except (RPCError, RemoteError, RuntimeError) as exc:
            out["failed"].append((k, str(exc)[:120]))
            log(f"snapshot {k} failed: {str(exc)[:80]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="results")
    ap.add_argument("--duration", type=float, default=30.0)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    bus = make_bus()
    bus.create_topic(TELEMETRY_TOPIC, partitions=3)   # before any agent publishes
    log(f"telemetry bus: {bus.backend}")

    # --- state store (DSM) and DFS
    store = StateStore()
    dsm_srv = RPCServer(store.handlers()).start()
    nn = NameNode(replication=2, dead_after_s=3.0, check_every_s=0.5)
    nn_srv = RPCServer(nn.handlers()).start()
    dns = [DataNode(f"dn{i}", nn_srv.address, hb_every_s=1.0).start() for i in range(3)]
    nn.start_monitor()

    # --- node agents
    agents = [NodeAgent("edge-1", 8, bus, seed=1), NodeAgent("edge-2", 8, bus, seed=2),
              NodeAgent("core-1", 32, bus, seed=3)]
    for a in agents:
        a.start()
    log(f"started: {len(agents)} node agents, DSM at {dsm_srv.address}, "
        f"NameNode at {nn_srv.address}, DataNodes dn0-dn2 (R=2)")
    time.sleep(0.8)

    alloc = Allocator(agents, dsm_srv.address, bus)
    stop = threading.Event()
    snap = {"ok": [], "failed": []}
    rng = random.Random(42)
    threading.Thread(target=workload, args=(alloc, stop, rng), daemon=True).start()
    dfs_writer = DFSClient(nn_srv.address, chunk_size=4096)
    threading.Thread(target=snapshots, args=(alloc, dfs_writer, stop, snap), daemon=True).start()

    def monitor():
        last_reconcile = 0.0
        while not stop.is_set():
            alloc.consume()
            if time.monotonic() - last_reconcile > 2.0:
                alloc.reconcile()
                last_reconcile = time.monotonic()
            stop.wait(0.1)
    threading.Thread(target=monitor, daemon=True).start()

    agent = {a.name: a for a in agents}
    marks = {"kill_edge1": None, "detected_edge1": None, "read_check": None}
    timeline = [
        (8.0, "kill_edge1"), (14.0, "restart_edge1"), (16.0, "kill_dn1"),
        (18.0, "read_check"), (24.0, "dfs_status"), (args.duration, "end"),
    ]
    dfs_reader = DFSClient(nn_srv.address, chunk_size=4096)
    for at, action in timeline:
        while time.monotonic() - T0 < at:
            time.sleep(0.05)
        if action == "kill_edge1":
            marks["kill_edge1"] = time.monotonic()
            log("INJECT: crash node edge-1")
            agent["edge-1"].kill()
        elif action == "restart_edge1":
            log("RECOVER: edge-1 restarted (empty)")
            agent["edge-1"].start()
        elif action == "kill_dn1":
            log("INJECT: crash DataNode dn1")
            dns[1].kill()
        elif action == "read_check":
            # read back every committed snapshot, straight after the DataNode crash
            written = list(snap["ok"])
            good, bad = 0, []
            for seq, digest_written in written:
                try:
                    data = dfs_reader.read(f"/snapshots/{seq:04d}.json")
                    if hashlib.sha256(data).hexdigest() == digest_written:
                        good += 1
                    else:
                        bad.append(seq)
                except (RPCError, RemoteError, FileNotFoundError):
                    bad.append(seq)
            marks["read_check"] = {"snapshots_checked": len(written), "read_and_verified": good,
                                   "failed": bad, "replica_failovers": dfs_reader.failovers}
            log(f"READ all snapshots after DN failure: {marks['read_check']}")
        elif action == "dfs_status":
            log(f"DFS status: {nn.status()}")
        elif action == "end":
            break

    # --- stop and reconcile
    stop.set()
    time.sleep(1.0)
    for a in agents:
        if a.alive:
            with a.lock:
                held = set(a.sess)
            expect = {sid for sid, (n, _c) in alloc.assign.items() if n == a.name}
            if held != expect:
                log(f"MISMATCH on {a.name}: node holds {len(held)}, ledger {len(expect)}")
    node_mismatch = sum(len(set(a.sess) ^ {sid for sid, (n, _c) in alloc.assign.items() if n == a.name})
                        for a in agents if a.alive)
    dsm_active = {}
    for key in store.keys("sess/"):
        v = store.get(key)["value"]
        if v and v.get("state") == "active":
            dsm_active[key[5:]] = v["node"]
    ledger = {sid: n for sid, (n, _c) in alloc.assign.items()}
    state_mismatch = len(set(dsm_active.items()) ^ set(ledger.items()))

    det = None
    kill_rel = (marks["kill_edge1"] - T0) if marks["kill_edge1"] is not None else None
    if kill_rel is not None:
        first = next((e for e in alloc.failover_events
                      if e["node"] == "edge-1" and e["t"] >= kill_rel), None)
        if first:
            det = round(first["t"] - kill_rel, 2)
    summary = {
        "bus_backend": bus.backend,
        "placed": alloc.placed, "rejected": alloc.rejected, "departed": alloc.departed,
        "active_at_end": len(ledger),
        "failover_events": alloc.failover_events,
        "failure_detection_latency_s": det,
        "node_reconciliation_mismatches": node_mismatch,
        "stale_reservations_released": alloc.stale_released,
        "state_store_vs_ledger_mismatches": state_mismatch,
        "dfs_snapshots_ok": len(snap["ok"]), "dfs_snapshots_failed": len(snap["failed"]),
        "dfs_snapshot_failures": snap["failed"],
        "dfs_read_check": marks["read_check"],
        "namenode": nn.status(),
        "dsm_rpc_calls": alloc.dsm.rpc.calls,
        "dsm_cas_attempts": alloc.dsm.cas_attempts,
        "node_rpc_calls": {n: c.calls for n, c in alloc.clients.items()},
        "telemetry_published": getattr(bus, "published", None),
        "telemetry_consumed": getattr(bus, "consumed", None),
    }
    with open(os.path.join(args.out, "live_summary.json"), "w") as f:
        json.dump(summary, f, indent=2, default=str)
    with open(os.path.join(args.out, "live_log.txt"), "w") as f:
        f.write("\n".join(LOG) + "\n")
    print(json.dumps(summary, indent=2, default=str))

    for a in agents:
        if a.alive:
            a.kill()
    for d in dns:
        try:
            d.kill()
        except Exception:
            pass
    nn.stop_monitor()
    nn_srv.stop()
    dsm_srv.stop()
    return 0 if node_mismatch == 0 and state_mismatch == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
