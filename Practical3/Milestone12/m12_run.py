"""Milestone 12 - the integrated TeleRM system (S12), exercised end to end in one run.

    python m12_run.py scenario                 # ~90 s: every milestone in one timeline, real processes
    python m12_run.py scenario --out results/m12/run2 --seed 7
    KAFKA_BOOTSTRAP=localhost:29092 python m12_run.py scenario      # telemetry on a real Kafka broker
    python m12_run.py dsm                      # M11 consistency: naive vs CAS updates on the state store
    python m12_run.py live --registry registry:8010   # against an ALREADY RUNNING deployment (Docker):
                                               # admits instances, runs traffic, prints one status line per
                                               # second; kill a container meanwhile and watch the failover

The scenario starts every TeleRM service as its own OS process (the same command lines as
`python -m telerm.deploy local`), then walks through the course, one milestone after the other:

  M10/M3  naming        every service registers by name; name-resolution latency is measured
  M4      coordination  3 orchestrator replicas elect a Raft leader (Lamport clocks on every message)
  M5/M6   transactions  a 2-site chain commits with 2PC; two crossing chains deadlock, the detector
                        finds the cycle and aborts a victim
  M1/M2   processing    service instances are admitted through the edge gateways and placed on
                        edge / core / cloud; seeded traffic runs for the rest of the run
  M11     state         gateways keep shared usage accounting in the state store with CAS
  M7/M9 + Kafka         a compute site is killed; its telemetry stops on the bus; the leader
                        declares it failed and moves its instances; gateways retry, so users see
                        a slower task instead of an error; the site is then restarted
  M4      leader crash  the Raft leader is killed; a new leader is elected and admissions continue
  M12     storage       allocation snapshots in the DFS; a DataNode holding a replica is killed,
                        the snapshot is still read (replica failover), the NameNode re-replicates

It ends with consistency checks and one table of the spec's metrics (latency, jitter, throughput,
loss, CPU, memory, bandwidth, availability, MTTR, coordination overhead).
Outputs in --out: scenario.json (everything), summary.md (tables), timeline.txt, logs/.
"""
import argparse
import asyncio
import json
import os
import platform
import random
import signal
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
from telerm.deploy import commands, node_names, replicas  # noqa: E402
from telerm.dfs import DFSClient  # noqa: E402
from telerm.naming import RegistryClient  # noqa: E402
from telerm.protocol import STATS, call, mono, now  # noqa: E402
from telerm.statestore import StateClient  # noqa: E402

PY = sys.executable
T0 = mono()
TIMELINE: list = []


def ts():
    return mono() - T0


def say(msg, tag="     "):
    line = f"[t={ts():6.1f}s] {tag} {msg}"
    TIMELINE.append(line)
    print(line, flush=True)


def pct(xs, p):
    if not xs:
        return None
    s = sorted(xs)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


def r3(x, d=3):
    return None if x is None else round(x, d)


# ============================================================================ the system
class System:
    def __init__(self, cfg, out, policy, kafka, baseline=False):
        self.cfg, self.out, self.policy, self.kafka = cfg, out, policy, kafka
        self.reg_addr = f"127.0.0.1:{cfg['s3']['registry']['port']}"
        self.cmds = commands(cfg, policy, out, host_of=lambda n: "127.0.0.1", bind="127.0.0.1",
                             registry_addr=self.reg_addr, delay_mode="emulate",
                             topology=os.path.join(ROOT, "config.json"), raft=True)
        self.names = node_names(cfg, raft=True, kafka=kafka)
        if baseline:                       # S6 behaviour: no telemetry failover, no gateway retry
            for n, c in self.cmds.items():
                for flag in ("--telemetry-ms", "--retry-s"):
                    if flag in c and (n.startswith("orch-") or n.startswith("gw-")):
                        i = c.index(flag)
                        del c[i:i + 2]
        self.procs: dict = {}
        self.ports = {}
        for n in self.names:
            c = self.cmds[n]
            self.ports[n] = int(c[c.index("--port") + 1])
        os.makedirs(os.path.join(out, "logs"), exist_ok=True)

    def spawn(self, name):
        env = {**os.environ, "TELERM_NODE": name}
        log = open(os.path.join(self.out, "logs", f"{name}.log"), "a")
        self.procs[name] = subprocess.Popen([PY] + self.cmds[name], cwd=ROOT, env=env, stdout=log,
                                            stderr=subprocess.STDOUT)

    def kill(self, name):
        p = self.procs[name]
        if p.poll() is None:
            p.send_signal(signal.SIGKILL)
            p.wait()
        # a killed site leaves its worker pool behind; reap it so the CPU numbers stay honest
        subprocess.run(["pkill", "-9", "-P", str(p.pid)], capture_output=True)

    async def wait_port(self, port, t=30):
        end = mono() + t
        while mono() < end:
            try:
                r, w = await asyncio.open_connection("127.0.0.1", port)
                w.close()
                return True
            except OSError:
                await asyncio.sleep(0.05)
        raise RuntimeError(f"port {port} did not open")

    async def start(self):
        self.spawn("registry")
        await self.wait_port(self.ports["registry"])
        for n in self.names[1:]:
            self.spawn(n)
        for n in self.names:
            await self.wait_port(self.ports[n])
        self.reg = RegistryClient(self.reg_addr)

    async def status(self, name, full=False, timeout=1.5):
        try:
            r = await call("127.0.0.1", self.ports[name], {"type": "STATUS", "full": full}, timeout=timeout)
            return r.get("status")
        except Exception:
            return None

    def orch(self):
        return [f"orch-{r['id']}" for r in replicas(self.cfg)]

    async def leader(self):
        for n in self.orch():
            if self.procs[n].poll() is None:
                st = await self.status(n, timeout=0.5)
                if st and st.get("raft", {}).get("ready"):
                    return n, st
        return None, None

    async def wait_leader(self, t=20, exclude=None):
        end = mono() + t
        while mono() < end:
            n, st = await self.leader()
            if n and n != exclude:
                return n, st
            await asyncio.sleep(0.02)
        raise RuntimeError("no leader")

    async def stop(self):
        for n in reversed(self.names):
            p = self.procs.get(n)
            if p and p.poll() is None:
                try:
                    await call("127.0.0.1", self.ports[n], {"type": "SHUTDOWN"}, timeout=1)
                except Exception:
                    pass
        await asyncio.sleep(0.5)
        for p in self.procs.values():
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


# ============================================================================ traffic
class Traffic:
    """One client per admitted instance, sending TASKs through its ingress gateway."""

    def __init__(self, sysm, rate, work_kb, seed):
        self.s, self.rate, self.work_kb = sysm, rate, work_kb
        self.rng = random.Random(seed)
        self.records: list = []          # (t, sid, ok, latency_ms, status, attempts, site)
        self.stop = asyncio.Event()
        self.tasks = []

    async def client(self, sess):
        port = self.s.ports[sess["gw"]]
        seq = 0
        while not self.stop.is_set():
            await asyncio.sleep(self.rng.expovariate(self.rate))
            seq += 1
            t = ts()
            t0 = mono()
            try:
                r = await call("127.0.0.1", port, {"type": "TASK", "sid": sess["sid"], "seq": seq,
                                                   "work_kb": self.work_kb, "deadline_ms": 0}, timeout=10)
            except Exception as exc:
                r = {"ok": False, "status": f"CLIENT_ERROR {exc!r}"[:40]}
            self.records.append((round(t, 4), sess["sid"], bool(r.get("ok")), round((mono() - t0) * 1000, 3),
                                 r.get("status"), r.get("attempts", 1), r.get("site")))

    def start(self, sessions):
        for s in sessions:
            self.tasks.append(asyncio.create_task(self.client(s)))

    async def finish(self):
        self.stop.set()
        await asyncio.gather(*self.tasks, return_exceptions=True)


# ============================================================================ helpers
async def request_via_gw(sysm, gw, req, timeout=15):
    t0 = mono()
    r = await call("127.0.0.1", sysm.ports[gw], {"type": "REQUEST", "request": req}, timeout=timeout)
    return r, (mono() - t0) * 1000


async def txn_via_registry(sysm, parts, cc="nowait", lock_wait_s=3.0, timeout=15):
    msg = {"type": "TXN_REQUEST", "request": {"parts": parts, "proto": "2pc", "cc": cc, "lock_wait_s": lock_wait_s}}
    t0 = mono()
    r = await sysm.reg.call_service("orchestrator", msg, timeout=timeout, retry_s=5.0)
    return r, (mono() - t0) * 1000


def jitter_ms(lat):
    """Mean absolute difference of consecutive latencies (RFC 3550 style, per flow)."""
    if len(lat) < 2:
        return None
    return statistics.mean(abs(lat[i] - lat[i - 1]) for i in range(1, len(lat)))


# ============================================================================ the scenario
async def scenario(a):
    cfg = json.load(open(os.path.join(ROOT, "config.json")))
    if a.telemetry_ms:
        cfg["s12"]["telemetry_ms"] = a.telemetry_ms
    out = a.out
    os.makedirs(out, exist_ok=True)
    kafka = bool(os.environ.get("KAFKA_BOOTSTRAP"))
    if kafka:
        from telerm.bus import KafkaBus
        KafkaBus.ensure_topic(os.environ["KAFKA_BOOTSTRAP"])
    rng = random.Random(a.seed)
    R: dict = {"meta": {"seed": a.seed, "policy": a.policy, "kafka": kafka,
                        "bus_backend": f"kafka ({os.environ.get('KAFKA_BROKER_LABEL', 'Kafka broker')} at {os.environ.get('KAFKA_BOOTSTRAP')})" if kafka else "logbus (Kafka semantics, telerm/bus.py)",
                        "python": sys.version.split()[0], "platform": platform.platform(),
                        "cpu_count": os.cpu_count(), "started": time.strftime("%Y-%m-%d %H:%M:%S"),
                        "s12": cfg["s12"], "rate_per_session": a.rate, "sessions": a.sessions}}
    sysm = System(cfg, out, a.policy, kafka, baseline=a.baseline)
    R["meta"]["mode"] = "baseline (S6 behaviour: no telemetry failover, no gateway retry)" if a.baseline else "proposed (S12)"
    say(f"mode: {R['meta']['mode']}")
    say(f"starting {len(sysm.names)} services as separate OS processes "
        f"(telemetry bus: {'Kafka broker at ' + os.environ['KAFKA_BOOTSTRAP'] if kafka else 'stand-in log broker'})")
    await sysm.start()
    traffic = None
    try:
        # ------------------------------------------------------------------ M10 naming, M4 election
        say("== M10 naming: every service registered by name in the registry", ">>>")
        reg = (await call("127.0.0.1", sysm.ports["registry"], {"type": "STATUS"}))["status"]
        kinds = {}
        for n, rec in reg["nodes"].items():
            kinds.setdefault(rec["kind"], []).append(n)
        for k, v in sorted(kinds.items()):
            say(f"   {k:9s}: {', '.join(sorted(v))}")
        lat = []
        for i in range(300):
            name = rng.choice(["statestore", "namenode", "telemetry", "edge-A", "cloud-1", "gw-A"])
            t0 = mono()
            await call("127.0.0.1", sysm.ports["registry"], {"type": "LOOKUP", "name": name})
            lat.append((mono() - t0) * 1000)
        R["naming"] = {"registered": {k: sorted(v) for k, v in kinds.items()}, "lookups": len(lat),
                       "lookup_ms_mean": r3(statistics.mean(lat)), "lookup_ms_p95": r3(pct(lat, 95))}
        say(f"   name resolution: {len(lat)} lookups, mean {statistics.mean(lat):.3f} ms, p95 {pct(lat, 95):.3f} ms")
        t_el = mono()
        leader, lst = await sysm.wait_leader()
        say(f"== M4 coordination: Raft leader {leader} (term {lst['raft']['term']}) of {', '.join(sysm.orch())}", ">>>")
        await sysm.reg.lookup("orchestrator", wait_s=20)
        R["election_initial"] = {"leader": leader, "term": lst["raft"]["term"],
                                 "lookup_after_s": r3(mono() - t_el)}
        # wait until every site's telemetry reached the leader
        end = mono() + (0 if a.baseline else 15)
        seen = {}
        while mono() < end:
            _, lst = await sysm.leader()
            seen = (lst or {}).get("telemetry", {}).get("last_seen_s", {})
            if len(seen) >= len(cfg["sites"]):
                break
            await asyncio.sleep(0.2)
        if not a.baseline:
            say(f"   leader receives telemetry from {sorted(seen)} via {lst['telemetry']['backend']}")

        # ------------------------------------------------------------------ M5 2PC, M6 deadlock
        say("== M5 distributed transaction: 2-site service chain with two-phase commit", ">>>")
        chain = [{"service": "UPF", "ingress": "edge-A", "demand": {"cpu": 500, "mem": 256, "bw": 50},
                  "max_latency_ms": 10, "holding_s": 2.0, "site": "edge-A"},
                 {"service": "IMS-CSCF", "ingress": "edge-A", "demand": {"cpu": 500, "mem": 256, "bw": 20},
                  "max_latency_ms": 50, "holding_s": 2.0, "site": "core-1"}]
        r, ms = await txn_via_registry(sysm, chain)
        say(f"   chain {r.get('txn')}: {r.get('status')} across edge-A + core-1 in {ms:.1f} ms")
        R["txn_commit"] = {"status": r.get("status"), "txn": r.get("txn"), "latency_ms": r3(ms),
                           **{k: r.get(k) for k in ("plan_ms", "begin_ms", "prepare_ms", "decide_ms", "phase2_ms")}}
        await asyncio.sleep(2.5)
        say("== M6 deadlock: two chains lock edge-A and edge-B in opposite order", ">>>")
        cap = 4000

        def part(i, site, delay):
            return {"service": f"chain-{i}", "ingress": "core-1", "demand": {"cpu": int(cap * 0.6), "mem": 1, "bw": 1},
                    "max_latency_ms": 100, "holding_s": 1.0, "site": site, "force": True, "debug_delay_ms": delay}
        t1 = [part(0, "edge-A", 0), part(1, "edge-B", 150)]
        t2 = [part(0, "edge-B", 0), part(1, "edge-A", 150)]
        t0 = mono()
        f1 = asyncio.create_task(txn_via_registry(sysm, t1, cc="detect", lock_wait_s=4.0))
        await asyncio.sleep(0.01)
        f2 = asyncio.create_task(txn_via_registry(sysm, t2, cc="detect", lock_wait_s=4.0))
        (r1, _), (r2, _) = await asyncio.gather(f1, f2)
        both = (mono() - t0) * 1000
        _, lst = await sysm.leader()
        det = lst.get("detector", {})
        say(f"   T1 {r1.get('status')} ({r1.get('reason') or '-'}), T2 {r2.get('status')} ({r2.get('reason') or '-'}); "
            f"deadlocks detected {det.get('deadlocks', 0)}, victims {det.get('victims', 0)}, "
            f"both answered after {both:.0f} ms")
        R["deadlock"] = {"T1": r1.get("status"), "T1_reason": r1.get("reason"), "T2": r2.get("status"),
                         "T2_reason": r2.get("reason"), "both_answered_ms": r3(both),
                         "deadlocks_detected": det.get("deadlocks"), "victims": det.get("victims"),
                         "detect_resolve_s": det.get("resolve_s")}
        await asyncio.sleep(1.5)

        # ------------------------------------------------------------------ M1-M3 admission + traffic
        say(f"== M1-M3 processing: admitting {a.sessions} service instances through the edge gateways", ">>>")
        svc = cfg["services"]
        names = [n for n in svc if n != "vRAN-DU"] * 4
        sessions, admit_ms, blocked = [], [], 0
        for i in range(a.sessions):
            gw = "gw-A" if i % 2 == 0 else "gw-B"
            ingress = "edge-A" if gw == "gw-A" else "edge-B"
            name = "vRAN-DU" if i in (0, 1) else names[i % len(names)]
            s = svc[name]
            req = {"service": name, "ingress": ingress, "demand": {"cpu": s["cpu"], "mem": s["mem"], "bw": s["bw"]},
                   "max_latency_ms": s["max_latency_ms"], "holding_s": 600, "work_kb": a.work_kb,
                   "backlogged": False, "queue_limit": 64, "req_id": f"m12-{a.seed}-{i}"}
            r, ms = await request_via_gw(sysm, gw, req)
            if r.get("ok"):
                admit_ms.append(ms)
                sessions.append({"sid": r["sid"], "gw": gw, "service": name, "site": r["site"],
                                 "tier": r.get("tier"), "ingress": ingress})
            else:
                blocked += 1
        by_site = {}
        for s in sessions:
            by_site.setdefault(s["site"], []).append(f"{s['sid']}:{s['service']}")
        for site, v in sorted(by_site.items()):
            say(f"   {site:8s} {', '.join(v)}")
        R["admission"] = {"admitted": len(sessions), "blocked": blocked, "admit_ms_mean": r3(statistics.mean(admit_ms)),
                          "admit_ms_p95": r3(pct(admit_ms, 95)), "placement": by_site, "sessions": sessions}
        traffic = Traffic(sysm, a.rate, a.work_kb, a.seed)
        traffic.start(sessions)
        t_traffic = ts()
        say(f"   traffic started: {len(sessions)} flows x {a.rate}/s (Poisson), {a.work_kb} KB per task")
        await asyncio.sleep(a.phase_s)

        # ------------------------------------------------------------------ M7/M9 + Kafka: site crash
        victim = max(by_site, key=lambda k: (len(by_site[k]), k != "edge-A"))
        on_victim = [s["sid"] for s in sessions if s["site"] == victim]
        say(f"== M7 fault tolerance + Kafka telemetry: crash site {victim} ({len(on_victim)} instances)", ">>>")
        t_crash = ts()
        sysm.kill(victim)
        say(f"   CRASH: {victim} killed (SIGKILL, no clean shutdown)", "!!!")
        detected = failover = None
        end = mono() + (a.phase_s / 2 if a.baseline else 20)
        while mono() < end:
            ln, lst = await sysm.leader()
            if lst and victim in lst.get("telemetry", {}).get("dead", []) and detected is None:
                detected = ts()
                say(f"   DETECTED by {ln}: no telemetry from {victim} for "
                    f"{cfg['s12']['miss_k']} x {cfg['s12']['telemetry_ms']:.0f} ms", ">>>")
            fo = [f for f in (lst or {}).get("failovers", []) if f["site"] == victim]
            if fo:
                failover = fo[-1]
                break
            await asyncio.sleep(0.05)
        if a.baseline:
            say("   baseline: nobody moves the instances; their users depend on the site coming back", "!!!")
        if failover:
            say(f"   FAILOVER: {failover['moved']} instances moved, {failover['lost']} lost "
                f"(no feasible site in their latency budget), {failover['failover_ms']:.0f} ms", ">>>")
        await asyncio.sleep(a.phase_s / 2)
        recs = [x for x in traffic.records if x[1] in on_victim and x[0] >= t_crash]
        restored = {}
        for t, sid, ok, latency, st, att, site in recs:
            if ok and sid not in restored:
                restored[sid] = t + latency / 1000 - t_crash
        mttr = [v for v in restored.values()]
        user_err = sum(1 for x in recs if not x[2])
        say(f"   service restored for {len(restored)}/{len(on_victim)} instances; "
            f"MTTR mean {statistics.mean(mttr):.2f} s; errors seen by users {user_err} of {len(recs)} tasks"
            if mttr else "   no instance restored", "+++")
        say(f"   REPAIR: restarting {victim}", "+++")
        t_rep = ts()
        sysm.spawn(victim)
        back = None
        end = mono() + 20
        while mono() < end and not a.baseline:
            _, lst = await sysm.leader()
            if lst and victim not in lst.get("telemetry", {}).get("dead", []):
                back = ts()
                break
            await asyncio.sleep(0.1)
        if a.baseline:
            await sysm.wait_port(sysm.ports[victim])
            back = ts()
        if back:
            say(f"   {victim} telemetry resumed {back - t_rep:.2f} s after restart; site usable again", "+++")
        R["site_crash"] = {"site": victim, "instances": on_victim, "t_crash": r3(t_crash),
                           "detect_s": r3(detected - t_crash) if detected else None,
                           "failover": failover, "restored": {k: r3(v) for k, v in restored.items()},
                           "mttr_s_mean": r3(statistics.mean(mttr)) if mttr else None,
                           "mttr_s_max": r3(max(mttr)) if mttr else None,
                           "tasks_after_crash": len(recs), "user_visible_errors": user_err,
                           "victim_task_success_pct_after_crash": r3(100 * (len(recs) - user_err) / len(recs), 2) if recs else None,
                           "repair_to_telemetry_s": r3(back - t_rep) if back else None}
        await asyncio.sleep(2)

        # ------------------------------------------------------------------ M4 leader crash
        ln, lst = await sysm.leader()
        say(f"== M4 leader crash: kill Raft leader {ln} (term {lst['raft']['term']})", ">>>")
        t_lk = ts()
        sysm.kill(ln)
        say(f"   CRASH: {ln} killed", "!!!")
        # an admission sent during the election: the gateway keeps retrying (failover transparency)
        s = svc["IoT-GW"]
        req = {"service": "IoT-GW", "ingress": "edge-B", "demand": {"cpu": s["cpu"], "mem": s["mem"], "bw": s["bw"]},
               "max_latency_ms": s["max_latency_ms"], "holding_s": 600, "work_kb": a.work_kb,
               "backlogged": False, "queue_limit": 64, "req_id": f"m12-{a.seed}-during-election"}
        adm = asyncio.create_task(request_via_gw(sysm, "gw-B", req, timeout=20))
        nl, nst = await sysm.wait_leader(exclude=ln)
        t_new = ts()
        r, ms = await adm
        say(f"   NEW LEADER {nl} (term {nst['raft']['term']}) after {t_new - t_lk:.2f} s; admission sent during "
            f"the election: {r.get('status')} after {ms:.0f} ms", ">>>")
        if r.get("ok"):
            sess = {"sid": r["sid"], "gw": "gw-B", "service": "IoT-GW", "site": r["site"], "tier": r.get("tier"),
                    "ingress": "edge-B"}
            sessions.append(sess)
            traffic.start([sess])
        sysm.spawn(ln)
        R["leader_crash"] = {"old": ln, "old_term": lst["raft"]["term"], "new": nl, "new_term": nst["raft"]["term"],
                             "election_s": r3(t_new - t_lk), "admission_during_election": r.get("status"),
                             "admission_latency_ms": r3(ms)}
        await asyncio.sleep(3)

        # ------------------------------------------------------------------ M12 DFS
        say("== M12 distributed storage: allocation snapshots in the DFS (R = 2)", ">>>")
        dfs = DFSClient(sysm.reg)
        files = await dfs.list("/telerm/snapshots/")
        latest = files[-1]
        nn = (await call("127.0.0.1", sysm.ports["namenode"], {"type": "LOOKUP", "path": latest}))
        reps = nn["chunks"][0]["replicas"]
        say(f"   {len(files)} snapshots written; latest {latest} on {', '.join(r['dn'] for r in reps)}")
        data0 = json.loads(await dfs.read(latest))
        dn_victim = reps[0]["dn"]
        t_dk = ts()
        sysm.kill(dn_victim)
        say(f"   CRASH: DataNode {dn_victim} killed", "!!!")
        f0 = dfs.failovers
        t0 = mono()
        data1 = json.loads(await dfs.read(latest))
        read_ms = (mono() - t0) * 1000
        say(f"   snapshot read back after the crash in {read_ms:.1f} ms ({dfs.failovers - f0} replica failover); "
            f"content identical: {data1 == data0}; state hash {data1['state_hash']}", ">>>")
        dead_at = repaired_at = None
        end = mono() + 20
        while mono() < end:
            st = (await call("127.0.0.1", sysm.ports["namenode"], {"type": "STATUS"}))["status"]
            if dn_victim in st["dead"] and dead_at is None:
                dead_at = ts()
            if dead_at and st["under_replicated"] == 0:
                repaired_at = ts()
                break
            await asyncio.sleep(0.1)
        if repaired_at:
            say(f"   NameNode declared {dn_victim} dead after {dead_at - t_dk:.2f} s; re-replication complete "
                f"after {repaired_at - t_dk:.2f} s ({st['repairs']} chunks copied)", "+++")
        sysm.spawn(dn_victim)
        R["dfs"] = {"snapshots": len(files), "latest": latest, "replicas": [r["dn"] for r in reps],
                    "killed": dn_victim, "read_after_crash_ok": data1 == data0, "read_ms": r3(read_ms),
                    "replica_failovers": dfs.failovers - f0, "detect_s": r3(dead_at - t_dk) if dead_at else None,
                    "rereplicated_s": r3(repaired_at - t_dk) if repaired_at else None, "repairs": st["repairs"],
                    "snapshot_state_hash": data1["state_hash"], "snapshot_term": data1["term"]}
        await asyncio.sleep(a.phase_s / 2)

        # ------------------------------------------------------------------ wind down
        await traffic.finish()
        t_end = ts()
        await asyncio.sleep(2.5)                     # last usage flush
        # ------------------------------------------------------------------ consistency checks
        say("== consistency checks", ">>>")
        ln, lst = await sysm.leader()
        hashes, commit = {}, {}
        end = mono() + 10
        while mono() < end:
            hashes = {}
            for n in sysm.orch():
                st = await sysm.status(n)
                if st:
                    hashes[n] = (st["state_hash"], st["raft"]["commit_index"], st["raft"]["applied"])
            if len({h[0] for h in hashes.values()}) == 1 and len(hashes) == len(sysm.orch()):
                break
            await asyncio.sleep(0.3)
        same = len({h[0] for h in hashes.values()}) == 1
        say(f"   Raft replicas: state hash {'IDENTICAL' if same else 'DIFFERENT'} on {len(hashes)} replicas "
            f"({', '.join(f'{k}:{v[0][:8]}@{v[1]}' for k, v in hashes.items())})")
        full = await sysm.status(ln, full=True)
        routes_bad = 0
        for s in sessions:
            rr = await call("127.0.0.1", sysm.ports["registry"], {"type": "RESOLVE", "sid": s["sid"]})
            a_ = full["allocations"].get(s["sid"], {})
            if a_.get("state") == "ACTIVE" and rr.get("site") != a_.get("site"):
                routes_bad += 1
        on_dead = sum(1 for a_ in full["allocations"].values()
                      if a_["state"] == "ACTIVE" and a_["site"] in full["telemetry"]["dead"])
        say(f"   routes in the registry that disagree with the replicated allocation table: {routes_bad}")
        sc = StateClient(sysm.reg)
        usage = await sc.dump("usage/")
        tot = (usage.get("usage/total") or {}).get("value") or 0
        per_gw = sum((v["value"] or 0) for k, v in usage.items() if k.startswith("usage/gw/"))
        per_sid = sum((v["value"] or 0) for k, v in usage.items()
                      if k.startswith("usage/") and not k.startswith("usage/gw/") and k != "usage/total")
        ok_tasks = sum(1 for x in traffic.records if x[2])
        say(f"   shared usage accounting (CAS): total {tot}, sum per gateway {per_gw}, sum per instance {per_sid}, "
            f"tasks the clients saw succeed {ok_tasks}")
        gws = {g: await sysm.status(g) for g in ("gw-A", "gw-B")}
        sst = await sysm.status("statestore")
        R["consistency"] = {"raft_hashes": {k: list(v) for k, v in hashes.items()}, "raft_identical": same,
                            "routes_disagreeing": routes_bad, "active_on_failed_site": on_dead,
                            "usage_total": tot, "usage_sum_gateways": per_gw, "usage_sum_instances": per_sid,
                            "client_ok_tasks": ok_tasks, "lost_updates": per_gw - tot,
                            "statestore": sst, "gateway_state_clients": {g: (v or {}).get("state_client") for g, v in gws.items()}}

        # ------------------------------------------------------------------ metrics
        recs = traffic.records
        dur = t_end - t_traffic
        okl = [x[3] for x in recs if x[2]]
        flows = {}
        for x in recs:
            if x[2]:
                flows.setdefault(x[1], []).append(x[3])
        jit = [j for j in (jitter_ms(v) for v in flows.values()) if j is not None]
        tiers = {}
        for x in recs:
            if x[2]:
                tiers.setdefault(next((s["tier"] for s in sessions if s["sid"] == x[1]), "?"), []).append(x[3])
        tel = (await call("127.0.0.1", sysm.ports["telemetry"], {"type": "QUERY", "since": 0}))
        cpu_mem = {}
        for node, series in tel["series"].items():
            c = [s["cpu_pct"] for s in series if s.get("cpu_pct") is not None]
            m = [s["rss_mb"] for s in series if s.get("rss_mb") is not None]
            if c:
                cpu_mem[node] = {"kind": tel["kinds"].get(node), "cpu_pct_mean": r3(statistics.mean(c), 1),
                                 "cpu_pct_max": r3(max(c), 1), "rss_mb_mean": r3(statistics.mean(m), 1)}
        st = full
        res_util = {sid: v["utilisation"] for sid, v in st["sites"].items()}
        link_util = {k: round(v["allocated_mbps"] / v["capacity_mbps"], 3) for k, v in st["links"].items()}
        orch_comm = {}
        for n in sysm.orch():
            s_ = await sysm.status(n)
            if s_:
                orch_comm[n] = {"msgs_sent": s_["comm"]["msgs_sent"], "bytes_sent": s_["comm"]["bytes_sent"],
                                "commits": s_["raft"]["commits"], "commit_ms_mean": s_["raft"]["commit_ms_mean"],
                                "role": s_["raft"]["role"]}
        n_req = len(recs)
        bus_st = await sysm.status("bus") if "bus" in sysm.names else None
        R["metrics"] = {
            "duration_s": r3(dur, 1), "tasks": n_req, "tasks_ok": len(okl),
            "throughput_tasks_per_s": r3(len(okl) / dur, 1),
            "latency_ms": {"mean": r3(statistics.mean(okl)), "p50": r3(pct(okl, 50)), "p95": r3(pct(okl, 95)),
                           "p99": r3(pct(okl, 99))},
            "latency_ms_by_tier": {k: {"mean": r3(statistics.mean(v)), "p95": r3(pct(v, 95)), "n": len(v)}
                                   for k, v in sorted(tiers.items())},
            "jitter_ms_mean": r3(statistics.mean(jit)) if jit else None,
            "loss_pct": r3(100 * (n_req - len(okl)) / n_req, 3) if n_req else None,
            "retried_tasks": sum(1 for x in recs if x[5] and x[5] > 1),
            "availability_user_pct": r3(100 * len(okl) / n_req, 3) if n_req else None,
            "cpu_mem_by_node": cpu_mem, "reservation_util_by_site": res_util, "link_bw_util": link_util,
            "telemetry_bus": st["telemetry"], "snapshots": st["snapshots"],
            "bus_broker": {k: bus_st[k] for k in ("produced", "fetched")} if bus_st else None,
            "bus_records_per_s": r3(bus_st["produced"] / ts(), 2) if bus_st else None,
            "raft": orch_comm, "admit_ms_mean": st.get("admit_ms_mean"),
            "txn_stats": st.get("txn_stats"), "registry_ms_mean": st.get("registry_ms_mean"),
        }
        # time-weighted availability of the victim's instances: share of the window with service
        say(f"   throughput {R['metrics']['throughput_tasks_per_s']} tasks/s, latency mean "
            f"{R['metrics']['latency_ms']['mean']} ms (p95 {R['metrics']['latency_ms']['p95']}), jitter "
            f"{R['metrics']['jitter_ms_mean']} ms, loss {R['metrics']['loss_pct']} %, telemetry delay "
            f"{st['telemetry']['delay_ms_mean']} ms ({st['telemetry']['backend']})")
        json.dump(traffic.records, open(os.path.join(out, "tasks.json"), "w"))
    finally:
        if traffic and not traffic.stop.is_set():
            await traffic.finish()
        await sysm.stop()
    R["timeline"] = TIMELINE
    json.dump(R, open(os.path.join(out, "scenario.json"), "w"), indent=1, default=str)
    open(os.path.join(out, "timeline.txt"), "w").write("\n".join(TIMELINE) + "\n")
    write_summary(R, os.path.join(out, "summary.md"))
    say(f"results in {out}/ (scenario.json, summary.md, timeline.txt, tasks.json, logs/)")


def write_summary(R, path):
    m = R["metrics"]
    L = ["# TeleRM S12 integrated scenario", "",
         f"Seed {R['meta']['seed']}, policy `{R['meta']['policy']}`, telemetry bus: {R['meta']['bus_backend']}, "
         f"{R['meta']['platform']}, Python {R['meta']['python']}, {R['meta']['cpu_count']} CPUs.", "",
         "| Milestone | What was exercised | Result |", "|---|---|---|"]
    n = R["naming"]
    L.append(f"| M10 Naming | {sum(len(v) for v in n['registered'].values())} services registered by name | "
             f"lookup {n['lookup_ms_mean']} ms mean, {n['lookup_ms_p95']} ms p95 |")
    e = R["election_initial"]
    L.append(f"| M4 Coordination | Raft, 3 replicas | leader {e['leader']} term {e['term']} |")
    t = R["txn_commit"]
    L.append(f"| M5 Transactions | 2-site chain, 2PC | {t['status']} in {t['latency_ms']} ms |")
    d = R["deadlock"]
    L.append(f"| M6 Deadlock | two crossing chains, detection | T1 {d['T1']}, T2 {d['T2']} ({d['T2_reason'] or d['T1_reason']}); "
             f"{d['deadlocks_detected']} deadlock detected, {d['victims']} victim |")
    ad = R["admission"]
    L.append(f"| M1-M3 Processing | {ad['admitted']} instances on edge/core/cloud | admission {ad['admit_ms_mean']} ms mean |")
    sc = R["site_crash"]
    fo = sc.get("failover") or {}
    L.append(f"| M7/M9 + Kafka | crash of {sc['site']} ({len(sc['instances'])} instances) | detected {sc['detect_s']} s, "
             f"{fo.get('moved')} moved / {fo.get('lost')} lost, MTTR {sc['mttr_s_mean']} s, "
             f"{sc['user_visible_errors']} errors seen by users |")
    lc = R["leader_crash"]
    L.append(f"| M4 Leader crash | kill {lc['old']} | new leader {lc['new']} in {lc['election_s']} s; admission during "
             f"election {lc['admission_during_election']} ({lc['admission_latency_ms']} ms) |")
    f = R["dfs"]
    L.append(f"| M12 Storage | {f['snapshots']} snapshots, kill {f['killed']} | read after crash "
             f"{'OK' if f['read_after_crash_ok'] else 'FAILED'} ({f['replica_failovers']} failover), re-replicated in "
             f"{f['rereplicated_s']} s |")
    c = R["consistency"]
    L.append(f"| M11 Shared state | usage accounting with CAS from 2 gateways | total {c['usage_total']} = sum of gateways "
             f"{c['usage_sum_gateways']}; lost updates {c['lost_updates']} |")
    L.append(f"| Consistency | Raft state hash, routes | identical: {c['raft_identical']}; routes disagreeing: "
             f"{c['routes_disagreeing']} |")
    L += ["", "## Metrics", "", "| Metric | Value |", "|---|---|"]
    lat = m["latency_ms"]
    rows = [("Duration of traffic (s)", m["duration_s"]), ("Tasks sent / succeeded", f"{m['tasks']} / {m['tasks_ok']}"),
            ("Throughput (tasks/s)", m["throughput_tasks_per_s"]),
            ("Latency mean / p50 / p95 / p99 (ms)", f"{lat['mean']} / {lat['p50']} / {lat['p95']} / {lat['p99']}"),
            ("Jitter, mean per flow (ms)", m["jitter_ms_mean"]), ("Loss (%)", m["loss_pct"]),
            ("Availability seen by users (% tasks ok)", m["availability_user_pct"]),
            ("Tasks that needed a gateway retry", m["retried_tasks"]),
            ("MTTR after site crash, mean / max (s)", f"{sc['mttr_s_mean']} / {sc['mttr_s_max']}"),
            ("Raft re-election (s)", lc["election_s"]),
            ("Telemetry delay on the bus, mean / p95 (ms)",
             f"{m['telemetry_bus']['delay_ms_mean']} / {m['telemetry_bus']['delay_ms_p95']}"),
            ("Telemetry records consumed by the leader", m["telemetry_bus"]["records"]),
            ("DFS snapshot write mean (ms)", m["snapshots"].get("write_ms_mean"))]
    L += [f"| {k} | {v} |" for k, v in rows]
    L += ["", "Latency by tier of the hosting site:", "", "| Tier | n | mean (ms) | p95 (ms) |", "|---|---|---|---|"]
    L += [f"| {k} | {v['n']} | {v['mean']} | {v['p95']} |" for k, v in m["latency_ms_by_tier"].items()]
    L += ["", "CPU and memory per node (psutil, sampled every second by the telemetry service):", "",
          "| Node | Kind | CPU % mean | CPU % max | RSS MB mean |", "|---|---|---|---|---|"]
    L += [f"| {k} | {v['kind']} | {v['cpu_pct_mean']} | {v['cpu_pct_max']} | {v['rss_mb_mean']} |"
          for k, v in sorted(m["cpu_mem_by_node"].items())]
    L += ["", "Reserved share of capacity at the end (leader's replicated view):", "",
          "| Site | CPU | Memory | Bandwidth |", "|---|---|---|---|"]
    L += [f"| {k} | {v['cpu']:.2f} | {v['mem']:.2f} | {v['bw']:.2f} |" for k, v in sorted(m["reservation_util_by_site"].items())]
    L += ["", "Link bandwidth reserved: " + ", ".join(f"{k} {v:.2f}" for k, v in m["link_bw_util"].items()), "",
          "Coordination overhead (Raft):", "", "| Replica | Role | Commits | Commit ms mean | Messages sent |",
          "|---|---|---|---|---|"]
    L += [f"| {k} | {v['role']} | {v['commits']} | {v['commit_ms_mean']} | {v['msgs_sent']} |" for k, v in m["raft"].items()]
    L += ["", "## Timeline", "", "```"] + R["timeline"] + ["```", ""]
    open(path, "w").write("\n".join(L))


# ============================================================================ M11 DSM experiment
async def dsm(a):
    """Naive read-modify-write vs CAS on the live state store, k concurrent clients."""
    cfg = json.load(open(os.path.join(ROOT, "config.json")))
    out = a.out
    os.makedirs(out, exist_ok=True)
    sysm = System(cfg, out, a.policy, False)
    sysm.names = ["registry", "statestore"]
    await sysm.start()
    rows = []
    try:
        for mode in ("naive", "cas"):
            for k in (2, 4, 8):
                for rep in range(a.reps):
                    key = f"bench/{mode}/{k}/{rep}"
                    clients = [StateClient(sysm.reg) for _ in range(k)]
                    n = 100
                    t0 = mono()

                    async def worker(c):
                        for _ in range(n):
                            await (c.cas_update if mode == "cas" else c.naive_update)(key, lambda v: (v or 0) + 1)
                    await asyncio.gather(*[worker(c) for c in clients])
                    el = mono() - t0
                    final, _ = await clients[0].get(key)
                    rpcs = sum(c.stats["rpcs"] for c in clients)
                    rows.append({"mode": mode, "clients": k, "rep": rep, "expected": n * k, "final": final,
                                 "lost": n * k - final, "rpcs_per_increment": round(rpcs / (n * k), 2),
                                 "ms_per_increment": round(1000 * el / (n * k), 3),
                                 "conflicts": sum(c.stats["cas_conflicts"] for c in clients)})
                    print(rows[-1], flush=True)
    finally:
        await sysm.stop()
    json.dump(rows, open(os.path.join(out, "dsm.json"), "w"), indent=1)
    L = ["| Mode | Clients | Expected | Lost updates (mean) | RPCs per increment | ms per increment | CAS conflicts |",
         "|---|---|---|---|---|---|---|"]
    for mode in ("naive", "cas"):
        for k in (2, 4, 8):
            rs = [r for r in rows if r["mode"] == mode and r["clients"] == k]
            L.append(f"| {mode} | {k} | {rs[0]['expected']} | {statistics.mean(r['lost'] for r in rs):.1f} | "
                     f"{statistics.mean(r['rpcs_per_increment'] for r in rs):.2f} | "
                     f"{statistics.mean(r['ms_per_increment'] for r in rs):.3f} | "
                     f"{statistics.mean(r['conflicts'] for r in rs):.1f} |")
    open(os.path.join(out, "dsm.md"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


# ============================================================================ live mode (Docker deployment)
async def live(a):
    """Drive an already running deployment (e.g. docker compose) and print what happens each second."""
    from telerm.naming import split_addr
    reg = RegistryClient(a.registry)
    cfg = json.load(open(os.path.join(ROOT, "config.json")))
    gws = {g: await reg.lookup(g) for g in ("gw-A", "gw-B")}
    print(f"gateways: {gws}", flush=True)
    svc = cfg["services"]
    sessions = []
    for i in range(a.sessions):
        gw = "gw-A" if i % 2 == 0 else "gw-B"
        name = [n for n in svc if n != "vRAN-DU"][i % 4]
        s = svc[name]
        req = {"service": name, "ingress": "edge-A" if gw == "gw-A" else "edge-B",
               "demand": {"cpu": s["cpu"], "mem": s["mem"], "bw": s["bw"]}, "max_latency_ms": s["max_latency_ms"],
               "holding_s": a.duration + 60, "work_kb": a.work_kb, "backlogged": False, "queue_limit": 64}
        r = await call(*gws[gw], {"type": "REQUEST", "request": req}, timeout=20)
        if r.get("ok"):
            sessions.append({"sid": r["sid"], "gw": gw, "site": r["site"]})
            print(f"admitted {r['sid']} {name:10s} on {r['site']}", flush=True)
        else:
            print(f"blocked  {name:10s} ({r.get('reason') or r.get('error')})", flush=True)
    stats = {"ok": 0, "fail": 0, "lat": [], "sites": {}}
    stop = asyncio.Event()

    async def client(sess):
        rng = random.Random(sess["sid"])
        seq = 0
        while not stop.is_set():
            await asyncio.sleep(rng.expovariate(a.rate))
            seq += 1
            t0 = mono()
            try:
                r = await call(*gws[sess["gw"]], {"type": "TASK", "sid": sess["sid"], "seq": seq,
                                                  "work_kb": a.work_kb, "deadline_ms": 0}, timeout=10)
            except Exception:
                r = {}
            if r.get("ok"):
                stats["ok"] += 1
                stats["lat"].append((mono() - t0) * 1000)
                stats["sites"][sess["sid"]] = r.get("site")
            else:
                stats["fail"] += 1
    tasks = [asyncio.create_task(client(s)) for s in sessions]
    t_end = mono() + a.duration
    while mono() < t_end:
        await asyncio.sleep(1.0)
        lat, stats["lat"] = stats["lat"], []
        try:
            st = (await reg.call_service("orchestrator", {"type": "STATUS"}, timeout=2.0))["status"]
            lead = f"leader {st['raft']['id']} term {st['raft']['term']}"
            tel = st.get("telemetry", {})
            dead = ",".join(tel.get("dead", [])) or "-"
            fo = st.get("failovers", [])
            last = f"{fo[-1]['site']}: {fo[-1]['moved']} moved/{fo[-1]['lost']} lost" if fo else "-"
            busl = f"bus {tel.get('backend')} delay {tel.get('delay_ms_mean')} ms"
        except Exception as exc:
            lead, dead, last, busl = f"orchestrator unreachable ({type(exc).__name__})", "?", "?", ""
        per_site = {}
        for v in stats["sites"].values():
            per_site[v] = per_site.get(v, 0) + 1
        print(f"[{time.strftime('%H:%M:%S')}] ok {stats['ok']:6d} fail {stats['fail']:4d} | "
              f"latency {statistics.mean(lat) if lat else float('nan'):7.1f} ms | {lead} | failed sites {dead} | "
              f"last failover {last} | {busl} | instances per site {per_site}", flush=True)
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)


def main():
    ap = argparse.ArgumentParser(description="TeleRM Milestone 12: integrated system")
    ap.add_argument("what", choices=["scenario", "dsm", "live"])
    ap.add_argument("--registry", default="127.0.0.1:8010", help="live: registry of the running deployment")
    ap.add_argument("--duration", type=float, default=120, help="live: seconds")
    ap.add_argument("--out", default=None)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--policy", default="tier_aware")
    ap.add_argument("--sessions", type=int, default=12)
    ap.add_argument("--rate", type=float, default=5.0, help="tasks per second per instance")
    ap.add_argument("--work-kb", type=int, default=256)
    ap.add_argument("--phase-s", type=float, default=8.0, help="steady traffic between phases")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--telemetry-ms", type=float, default=None, help="scenario: override s12.telemetry_ms")
    ap.add_argument("--baseline", action="store_true", help="scenario: S6 behaviour (no telemetry failover, no retry)")
    a = ap.parse_args()
    a.out = a.out or os.path.join(ROOT, "results", "m12", f"{a.what}-{'baseline-' if a.baseline else ''}{'kafka' if os.environ.get('KAFKA_BOOTSTRAP') else 'logbus'}-seed{a.seed}")
    if os.path.exists(a.out) and a.what == "scenario":
        import shutil
        shutil.rmtree(a.out)
    asyncio.run({"scenario": scenario, "dsm": dsm, "live": live}[a.what](a))


if __name__ == "__main__":
    main()
