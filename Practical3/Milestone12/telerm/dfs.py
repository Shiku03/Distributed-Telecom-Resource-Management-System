"""S12 - distributed file system (HDFS-style) for TeleRM.

What it stores: the orchestrator leader's allocation snapshots (`/telerm/snapshots/...`) and run
reports. Every component is a TeleRM service: it speaks the same length-prefixed JSON RPC as the
rest of the system (telerm/protocol.py, with Lamport clocks) and is found by NAME in the registry.

  NameNode  (registered as "namenode")   file -> chunks -> replica DataNodes; DataNode heartbeats;
            dead-DataNode detection; re-replication of under-replicated chunks; an edit journal on
            disk, so a restarted NameNode recovers the namespace.
  DataNode  (registered as "dn-1", ...)   stores chunk bytes on its own disk directory; serves
            STORE / FETCH; copies a chunk to a peer when the NameNode asks (COPY_TO).
  DFSClient (library)                     write: split into chunks, ask the NameNode for R replicas
            per chunk, store each copy, commit the file. read: fetch each chunk, failing over to the
            next replica on error (replication + failure transparency for the reader).

Messages: NameNode  DN_REGISTER, DN_HEARTBEAT, ALLOCATE, COMMIT, ABORT, LOOKUP, LIST, STATUS, SHUTDOWN
          DataNode  STORE, FETCH, HAS, COPY_TO, STATUS, SHUTDOWN

Run:  python -m telerm.dfs namenode --port 8050 --registry 127.0.0.1:8010 --data-dir results/dfs/nn
      python -m telerm.dfs datanode --id dn-1 --port 8051 --registry 127.0.0.1:8010 --data-dir results/dfs/dn-1
"""
import argparse
import asyncio
import base64
import json
import logging
import os
import signal
import uuid

from .naming import RegistryClient, split_addr
from .protocol import STATS, call, make_server_callback, mono, now

log = logging.getLogger("dfs")


# ===================================================================== NameNode
class NameNode:
    def __init__(self, a):
        self.a = a
        self.R = a.replication
        self.dn: dict[str, dict] = {}          # dn id -> {addr, last, used, alive}
        self.files: dict[str, list] = {}       # path -> [{"id", "size"}]
        self.chunks: dict[str, dict] = {}      # chunk id -> {"replicas": set, "size"}
        self.events: list = []
        self.repairs = 0
        self.shutdown = asyncio.Event()
        os.makedirs(a.data_dir, exist_ok=True)
        self.journal_path = os.path.join(a.data_dir, "namenode.journal")
        self._recover()
        self.journal = open(self.journal_path, "a", buffering=1)

    def event(self, kind, **kw):
        self.events.append({"t": round(now(), 3), "event": kind, **kw})
        log.info("%s %s", kind, kw)

    # ---------------------------------------------------------- edit journal (namespace durability)
    def _recover(self):
        if not os.path.exists(self.journal_path):
            return
        n = 0
        with open(self.journal_path) as f:
            lines = f.readlines()
        for line in lines:
            try:
                rec = json.loads(line)
            except ValueError:
                continue                                  # torn last line after a crash
            n += 1
            if rec["op"] == "commit":
                self.files[rec["path"]] = rec["chunks"]
                for c in rec["chunks"]:
                    self.chunks[c["id"]] = {"replicas": set(c["replicas"]), "size": c["size"]}
            elif rec["op"] == "replica":
                if rec["chunk"] in self.chunks:
                    self.chunks[rec["chunk"]]["replicas"].add(rec["dn"])
        self.event("journal_replayed", records=n, files=len(self.files))

    def _log(self, rec):
        self.journal.write(json.dumps(rec, separators=(",", ":")) + "\n")

    # ---------------------------------------------------------- handlers
    def live(self):
        return [i for i, d in self.dn.items() if d["alive"]]

    async def handle(self, m):
        t = m.get("type")
        if t == "DN_REGISTER":
            back = m["id"] in self.dn
            self.dn[m["id"]] = {"addr": m["address"], "last": mono(), "used": m.get("used", 0), "alive": True}
            for cid in m.get("chunks", []):              # block report: what this DataNode really holds
                if cid in self.chunks:
                    self.chunks[cid]["replicas"].add(m["id"])
            self.event("datanode_rejoined" if back else "datanode_registered", dn=m["id"])
            return {"ok": True}
        if t == "DN_HEARTBEAT":
            d = self.dn.get(m["id"])
            if d is None:
                return {"ok": False, "error": "register first"}
            if not d["alive"]:
                self.event("datanode_back", dn=m["id"])
            d.update(last=mono(), used=m.get("used", 0), alive=True)
            return {"ok": True}
        if t == "ALLOCATE":
            live = sorted(self.live(), key=lambda i: (self.dn[i]["used"], i))
            if len(live) < self.R:
                return {"ok": False, "error": f"only {len(live)} live DataNodes, need {self.R}"}
            reps = live[:self.R]
            self.chunks[m["chunk"]] = {"replicas": set(reps), "size": m["size"]}
            for i in reps:
                self.dn[i]["used"] += m["size"]
            return {"ok": True, "replicas": [{"dn": i, "address": self.dn[i]["addr"]} for i in reps]}
        if t == "COMMIT":
            chunks = [{"id": c["id"], "size": c["size"], "replicas": sorted(self.chunks[c["id"]]["replicas"])}
                      for c in m["chunks"]]
            self._log({"op": "commit", "path": m["path"], "chunks": chunks})
            self.files[m["path"]] = [{"id": c["id"], "size": c["size"]} for c in m["chunks"]]
            return {"ok": True}
        if t == "ABORT":
            for cid in m.get("chunks", []):
                self.chunks.pop(cid, None)
            return {"ok": True}
        if t == "LOOKUP":
            if m["path"] not in self.files:
                return {"ok": False, "error": "FileNotFound"}
            out = []
            for c in self.files[m["path"]]:
                info = self.chunks[c["id"]]
                out.append({"id": c["id"], "size": c["size"],
                            "replicas": [{"dn": i, "address": self.dn[i]["addr"] if i in self.dn else None,
                                          "alive": self.dn.get(i, {}).get("alive", False)}
                                         for i in sorted(info["replicas"])]})
            return {"ok": True, "chunks": out}
        if t == "LIST":
            pre = m.get("prefix", "")
            return {"ok": True, "files": sorted(p for p in self.files if p.startswith(pre))}
        if t == "STATUS":
            return {"ok": True, "status": self.status(full=m.get("full", False))}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    def under_replicated(self):
        return [cid for cid, info in self.chunks.items()
                if sum(1 for r in info["replicas"] if self.dn.get(r, {}).get("alive")) < self.R]

    def status(self, full=False):
        out = {"pid": os.getpid(), "replication": self.R, "alive": sorted(self.live()),
               "dead": sorted(i for i, d in self.dn.items() if not d["alive"]), "files": len(self.files),
               "chunks": len(self.chunks), "under_replicated": len(self.under_replicated()),
               "repairs": self.repairs, "comm": dict(STATS)}
        if full:
            out["events"] = self.events
        return out

    # ---------------------------------------------------------- failure detection and repair
    async def monitor(self):
        while not self.shutdown.is_set():
            await asyncio.sleep(self.a.check_s)
            t = mono()
            for i, d in self.dn.items():
                if d["alive"] and t - d["last"] > self.a.dead_after_s:
                    d["alive"] = False
                    self.event("datanode_dead", dn=i, silent_s=round(t - d["last"], 2))
            for cid in self.under_replicated():
                await self.repair(cid)

    async def repair(self, cid):
        info = self.chunks[cid]
        alive = sorted(r for r in info["replicas"] if self.dn.get(r, {}).get("alive"))
        if not alive:
            if not info.get("lost_reported"):
                info["lost_reported"] = True
                self.event("chunk_unavailable", chunk=cid[:8])
            return
        targets = sorted((i for i in self.live() if i not in info["replicas"]),
                         key=lambda i: (self.dn[i]["used"], i))[:self.R - len(alive)]
        for tgt in targets:
            try:
                r = await call(*split_addr(self.dn[alive[0]]["addr"]),
                               {"type": "COPY_TO", "chunk": cid, "address": self.dn[tgt]["addr"]}, timeout=3.0)
                if not r.get("ok"):
                    raise RuntimeError(r.get("error"))
            except Exception as exc:
                self.event("repair_failed", chunk=cid[:8], src=alive[0], dst=tgt, error=repr(exc)[:60])
                continue
            info["replicas"].add(tgt)
            self.dn[tgt]["used"] += info["size"]
            self._log({"op": "replica", "chunk": cid, "dn": tgt})
            self.repairs += 1
            self.event("chunk_repaired", chunk=cid[:8], src=alive[0], dst=tgt)

    async def main(self):
        a = self.a
        server = await asyncio.start_server(make_server_callback(self.handle), a.bind, a.port)
        reg = RegistryClient(a.registry)
        await reg.register(name="namenode", kind="service", host=a.host, port=a.port, location=a.location)
        log.info("namenode pid %d on %s:%d, R=%d", os.getpid(), a.bind, a.port, self.R)

        async def beat():
            while not self.shutdown.is_set():
                await asyncio.sleep(1.0)
                await reg.heartbeat()
        tasks = [asyncio.create_task(beat()), asyncio.create_task(self.monitor())]
        await self.shutdown.wait()
        for t in tasks:
            t.cancel()
        server.close()


# ===================================================================== DataNode
class DataNode:
    def __init__(self, a):
        self.a = a
        self.dir = a.data_dir
        os.makedirs(self.dir, exist_ok=True)
        self.shutdown = asyncio.Event()
        self.counters = {"stored": 0, "fetched": 0, "copied": 0}

    def _path(self, cid):
        return os.path.join(self.dir, cid)

    def held(self):
        return [f for f in os.listdir(self.dir) if not f.endswith(".tmp")]

    def used(self):
        return sum(os.path.getsize(self._path(c)) for c in self.held())

    async def handle(self, m):
        t = m.get("type")
        if t == "STORE":
            data = base64.b64decode(m["data"])
            tmp = self._path(m["chunk"]) + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, self._path(m["chunk"]))     # atomic: a crash never leaves half a chunk
            self.counters["stored"] += 1
            return {"ok": True, "size": len(data)}
        if t == "FETCH":
            p = self._path(m["chunk"])
            if not os.path.exists(p):
                return {"ok": False, "error": "NoSuchChunk"}
            self.counters["fetched"] += 1
            return {"ok": True, "data": base64.b64encode(open(p, "rb").read()).decode()}
        if t == "HAS":
            return {"ok": True, "has": os.path.exists(self._path(m["chunk"]))}
        if t == "COPY_TO":
            p = self._path(m["chunk"])
            data = base64.b64encode(open(p, "rb").read()).decode()
            r = await call(*split_addr(m["address"]), {"type": "STORE", "chunk": m["chunk"], "data": data},
                           timeout=3.0)
            self.counters["copied"] += 1
            return {"ok": bool(r.get("ok"))}
        if t == "STATUS":
            return {"ok": True, "status": {"id": self.a.id, "pid": os.getpid(), "chunks": len(self.held()),
                                           "used": self.used(), **self.counters}}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    async def main(self):
        a = self.a
        server = await asyncio.start_server(make_server_callback(self.handle), a.bind, a.port)
        reg = RegistryClient(a.registry)
        await reg.register(name=a.id, kind="datanode", host=a.host, port=a.port, location=a.location)
        me = f"{a.host}:{a.port}"
        registered = False

        async def beat():
            nonlocal registered
            while not self.shutdown.is_set():
                try:
                    if not registered:
                        r = await reg.call_service("namenode", {"type": "DN_REGISTER", "id": a.id, "address": me,
                                                                "used": self.used(), "chunks": self.held()},
                                                   timeout=2.0)
                        registered = bool(r.get("ok"))
                    else:
                        r = await reg.call_service("namenode", {"type": "DN_HEARTBEAT", "id": a.id,
                                                                "used": self.used()}, timeout=2.0)
                        if not r.get("ok"):
                            registered = False             # the NameNode restarted: register again
                except Exception:
                    registered = False
                await reg.heartbeat()
                await asyncio.sleep(a.hb_s)
        task = asyncio.create_task(beat())
        log.info("datanode %s pid %d on %s:%d", a.id, os.getpid(), a.bind, a.port)
        await self.shutdown.wait()
        task.cancel()
        server.close()


# ===================================================================== client library
class DFSClient:
    """Write and read files; the NameNode is found by name, reads fail over between replicas."""

    def __init__(self, registry: RegistryClient, chunk_size=64 * 1024, timeout=2.0):
        self.reg = registry
        self.chunk_size = chunk_size
        self.timeout = timeout
        self.failovers = 0

    async def nn(self, msg):
        r = await self.reg.call_service("namenode", msg, timeout=self.timeout, retry_s=1.0)
        if not r.get("ok"):
            raise RuntimeError(r.get("error"))
        return r

    async def write(self, path, data: bytes):
        done, allocated = [], []
        try:
            for off in range(0, max(len(data), 1), self.chunk_size):
                piece = data[off:off + self.chunk_size]
                cid = uuid.uuid4().hex
                allocated.append(cid)
                reps = (await self.nn({"type": "ALLOCATE", "chunk": cid, "size": len(piece)}))["replicas"]
                b64 = base64.b64encode(piece).decode()
                for r in reps:
                    rep = await call(*split_addr(r["address"]), {"type": "STORE", "chunk": cid, "data": b64},
                                     timeout=self.timeout)
                    if not rep.get("ok"):
                        raise RuntimeError(f"store on {r['dn']} failed")
                done.append({"id": cid, "size": len(piece)})
            await self.nn({"type": "COMMIT", "path": path, "chunks": done})
        except Exception:
            try:
                await self.nn({"type": "ABORT", "chunks": allocated})
            except Exception:
                pass
            raise
        return len(done)

    async def read(self, path) -> bytes:
        meta = (await self.nn({"type": "LOOKUP", "path": path}))["chunks"]
        parts = []
        for c in meta:
            piece = None
            for r in sorted(c["replicas"], key=lambda r: not r["alive"]):     # live replicas first
                if not r["address"]:
                    continue
                try:
                    rep = await call(*split_addr(r["address"]), {"type": "FETCH", "chunk": c["id"]},
                                     timeout=self.timeout)
                    if rep.get("ok"):
                        piece = base64.b64decode(rep["data"])
                        break
                except Exception:
                    pass
                self.failovers += 1
            if piece is None:
                raise RuntimeError(f"chunk {c['id'][:8]} unavailable on all replicas")
            parts.append(piece)
        return b"".join(parts)

    async def list(self, prefix=""):
        return (await self.nn({"type": "LIST", "prefix": prefix}))["files"]


def main(argv=None):
    ap = argparse.ArgumentParser(description="TeleRM distributed file system")
    ap.add_argument("role", choices=["namenode", "datanode"])
    ap.add_argument("--id", default="namenode")
    ap.add_argument("--port", type=int, default=8050)
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--registry", default="127.0.0.1:8010")
    ap.add_argument("--location", default="cloud-1")
    ap.add_argument("--data-dir", default="results/dfs")
    ap.add_argument("--replication", type=int, default=2)
    ap.add_argument("--dead-after-s", type=float, default=3.0)
    ap.add_argument("--check-s", type=float, default=0.5)
    ap.add_argument("--hb-s", type=float, default=1.0)
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{a.id}] %(name)s: %(message)s")
    node = NameNode(a) if a.role == "namenode" else DataNode(a)
    try:
        signal.signal(signal.SIGTERM, lambda *_: node.shutdown.set())
    except (ValueError, AttributeError):
        pass
    asyncio.run(node.main())


if __name__ == "__main__":
    main()
