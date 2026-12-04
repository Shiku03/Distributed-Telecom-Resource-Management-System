"""Site node (edge or core telecom site).

Responsibilities (local 'kernel'):
  * registers its resource capacity with the resource manager, sends heartbeats
  * creates service-instance processes on ALLOCATE, resizes them on RESIZE,
    terminates them when their holding time ends or on RELEASE
  * enforces CPU allocations with a stride scheduler over a pool of worker OS processes
  * S2: accepts traffic TASKs for its instances, queues them, runs them on the workers and
    replies with how long each task waited and how long it took to process
  * S2: measures its real CPU and memory use (ResourceMonitor) and reports it in heartbeats
  * S3 (--registry): registers with the registry instead of the manager, sends heartbeats to
    the registry, pushes measurements to the telemetry service, and finds the orchestrator
    by name. Only the registry's address is configured.

Run:  python -m telerm.site --id edge-A --port 8101 --manager 127.0.0.1:8000 --cpu 4000 --mem 4096 --bw 2000 --slots 2
"""
import argparse
import asyncio
import hashlib
import logging
import os
import signal
from concurrent.futures import ProcessPoolExecutor

from .monitor import ResourceMonitor
from .naming import RegistryClient
from .process import Instance, State, Task
from .protocol import STATS, call, make_server_callback, mono, now, log_event
from .resources import Resources
from .scheduler import StrideScheduler
from .txn import Participant
from .bus import TELEMETRY_TOPIC, connect_bus

log = logging.getLogger("site")

_BUF = None
_MAX_KB = 16 * 1024


def process_batch(work_kb: int) -> int:
    """One unit of 'traffic processing' executed in a worker OS process.
    Hashing work_kb kilobytes stands in for packet processing / encoding work."""
    global _BUF
    if _BUF is None:
        _BUF = os.urandom(_MAX_KB * 1024)
    n = max(1, min(int(work_kb), _MAX_KB)) * 1024
    hashlib.sha256(memoryview(_BUF)[:n]).digest()
    return os.getpid()


def jain(xs):
    xs = [x for x in xs if x is not None]
    if not xs or sum(xs) == 0:
        return None
    return (sum(xs) ** 2) / (len(xs) * sum(x * x for x in xs))


class Site:
    def __init__(self, a):
        self.a = a
        self.id, self.host, self.port, self.bind = a.id, a.host, a.port, a.bind
        mh, mp = a.manager.rsplit(":", 1)
        self.manager = (mh, int(mp))
        self.reg = RegistryClient(a.registry) if a.registry else None      # S3 mode
        self.location = a.location or a.id
        self.capacity = Resources(a.cpu, a.mem, a.bw)
        self.tier = a.tier
        self.work_kb = a.work_kb
        self.hb_interval = a.heartbeat
        self.pool = ProcessPoolExecutor(max_workers=a.slots)
        self.sched = StrideScheduler(a.slots, self.run_job, self.on_exit)
        self.worker_pids: set[int] = set()
        self.fairness_samples: list = []
        self.resource_samples: list = []
        self.monitor = None
        self.counters = {"tasks_received": 0, "tasks_done": 0, "tasks_dropped": 0, "tasks_no_instance": 0,
                         "tasks_expired": 0}
        self.shutdown = asyncio.Event()
        self.started = now()
        # S5: the site is a transaction participant (ledger + write-ahead log + in-doubt resolver)
        self.part = Participant(self.id, self.capacity, a.wal_dir, fsync=a.fsync, indoubt_s=a.indoubt_s,
                                coord_call=self._coord_call, start_instance=self._txn_start,
                                notify_exit=self._txn_notify)

    async def _coord_call(self, msg):
        return await self.reg.call_service("orchestrator", msg, timeout=1.0, retry_s=0.0)

    async def _txn_notify(self, sid):
        await self._to_manager({"type": "INSTANCE_EXIT", "site": self.id, "sid": sid})

    def _txn_start(self, sid, part, remaining):
        """COMMIT arrived: the instance becomes a running service instance under the stride scheduler."""
        inst = Instance(sid=sid, service=part["service"], ingress=part["ingress"],
                        demand=Resources.from_dict(part["demand"]), holding_s=float(remaining),
                        work_kb=self.work_kb, backlogged=True, queue_limit=64)
        self.sched.create(inst)

    async def run_job(self, inst: Instance, work_kb: int) -> int:
        pid = await asyncio.get_running_loop().run_in_executor(self.pool, process_batch, work_kb)
        self.worker_pids.add(pid)
        return pid

    async def on_exit(self, inst: Instance):
        if inst.sid in self.part.active:                     # S5: a transaction part ends: free the ledger
            await self.part.exit_instance(inst.sid)
            return
        await self._to_manager({"type": "INSTANCE_EXIT", "site": self.id, "sid": inst.sid,
                                "summary": inst.summary()})

    async def _to_manager(self, msg):
        try:
            if self.reg:                                         # S3: find the orchestrator by name
                log_event("exit_send", sid=msg.get("sid"))
                return await self.reg.call_service("orchestrator", msg, timeout=3.0, retry_s=10.0)
            return await call(*self.manager, msg, timeout=3.0)
        except Exception as exc:
            log.warning("manager unreachable (%s): %r", msg.get("type"), exc)

    # ---------------------------------------------------------------- S2 data plane
    async def handle_task(self, msg):
        """One traffic task: queue it for its instance, wait until a worker has run it."""
        self.counters["tasks_received"] += 1
        inst = self.sched.instances.get(msg.get("sid"))
        if inst is None or inst.state != State.RUNNING:
            self.counters["tasks_no_instance"] += 1
            return {"ok": False, "status": "NO_INSTANCE"}
        fut = asyncio.get_running_loop().create_future()
        task = Task(seq=int(msg.get("seq", 0)), work_kb=int(msg.get("work_kb", inst.work_kb)),
                    t_arrive=mono(), future=fut, deadline_s=float(msg.get("deadline_ms", 0)) / 1000)
        if not self.sched.enqueue(inst, task):
            self.counters["tasks_dropped"] += 1
            return {"ok": False, "status": "DROPPED"}         # queue full: packet loss
        reply = await fut
        if reply.get("ok"):
            self.counters["tasks_done"] += 1
        elif reply.get("status") == "EXPIRED":
            self.counters["tasks_expired"] += 1
        return reply

    # ---------------------------------------------------------------- control plane
    async def handle(self, msg):
        t = msg.get("type")
        if t in ("PREPARE", "PRECOMMIT", "COMMIT", "ABORT", "TXN_STATE", "DIRECT", "DIRECT_UNDO", "FAULT", "LOCKSTATE"):
            return await self.part.handle(msg)                # S5 transaction messages
        if t == "TASK":
            return await self.handle_task(msg)
        if t == "ALLOCATE":
            s = msg["instance"]
            log_event("allocate_recv", sid=s["sid"])
            if s["sid"] in self.sched.instances:            # S4: a retried ALLOCATE is harmless
                return {"ok": True, "duplicate": True}
            inst = Instance(sid=s["sid"], service=s["service"], ingress=s["ingress"],
                            demand=Resources.from_dict(s["demand"]), holding_s=float(s["holding_s"]),
                            work_kb=int(s.get("work_kb", self.work_kb)),
                            backlogged=bool(s.get("backlogged", True)),
                            queue_limit=int(s.get("queue_limit", 64)))
            self.sched.create(inst)
            log.info("instance %s (%s) running, cpu=%.0f, %s", inst.sid, inst.service, inst.demand.cpu,
                     "backlogged" if inst.backlogged else "traffic-driven")
            return {"ok": True}
        if t == "RESIZE":
            ok = self.sched.resize(msg["sid"], float(msg["cpu"]))
            if ok:
                inst = self.sched.instances[msg["sid"]]
                inst.demand = Resources(float(msg["cpu"]), inst.demand.mem, inst.demand.bw)
            return {"ok": ok}
        if t == "RELEASE":
            return {"ok": self.sched.terminate(msg["sid"])}
        if t == "STATUS":
            return {"ok": True, "status": self.status()}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    def status(self):
        fs = [f for f in self.fairness_samples if f is not None]
        part = self.part.status()                           # S5: transaction states, ledger, WAL statistics
        return {**{k: v for k, v in part.items() if k not in ("site", "stats")}, "txn_stats": part["stats"],
                "stats": part["stats"], "site": self.id, "pid": os.getpid(), "uptime_s": round(now() - self.started, 2),
                "scheduler": self.sched.snapshot(), "worker_pids": sorted(self.worker_pids),
                "fairness_mean": round(sum(fs) / len(fs), 4) if fs else None, "fairness_samples": len(fs),
                "counters": dict(self.counters), "resources": self.resource_samples[-600:],
                "comm": dict(STATS), "instances": [i.summary() for i in self.sched.instances.values()]}

    async def heartbeat_loop(self):
        last_busy, last_t = 0.0, now()
        while not self.shutdown.is_set():
            try:
                await asyncio.wait_for(self.shutdown.wait(), timeout=self.hb_interval)
                break
            except asyncio.TimeoutError:
                pass
            t = now()
            dt = max(1e-6, t - last_t)
            util = (self.sched.busy_s - last_busy) / (self.sched.slots * dt)
            last_busy, last_t = self.sched.busy_s, t
            per_inst, norm = [], []
            for inst in self.sched.instances.values():
                if inst.state != State.RUNNING:
                    continue
                d = inst.jobs_done - inst.last_jobs
                inst.last_jobs = inst.jobs_done
                per_inst.append({"sid": inst.sid, "cpu": inst.tickets, "jobs": d, "jobs_per_s": round(d / dt, 2),
                                 "queue": len(inst.queue)})
                if now() - inst.created_at > dt and inst.backlogged:
                    norm.append(d / inst.tickets)
            fair = jain(norm) if len(norm) >= 2 else None
            if fair is not None and util > 0.9:
                self.fairness_samples.append(fair)
            res = self.monitor.sample()
            res.update({"t": round(t, 3), "slot_util": round(min(1.0, util), 3),
                        "queued": sum(len(i.queue) for i in self.sched.instances.values()),
                        **self.counters})
            self.resource_samples.append(res)
            if self.reg:                     # S3: liveness -> registry, measurements -> telemetry
                await self.reg.heartbeat()
                try:
                    await self.reg.call_service("telemetry", {
                        "type": "REPORT", "node": self.id, "kind": "site", "ts": t,
                        "sample": {**res, "fairness": fair, "msgs_sent": STATS["msgs_sent"],
                                   "msgs_recv": STATS["msgs_recv"]}}, timeout=2.0)
                except Exception:
                    pass
                continue
            await self._to_manager({"type": "HEARTBEAT", "site": self.id, "ts": t,
                                    "slot_utilisation": round(min(1.0, util), 3),
                                    "instances": per_inst, "fairness": fair, "resources": res})

    async def telemetry_loop(self):
        """S12: publish this site's load to the telemetry topic (Kafka, or the stand-in log broker).
        The orchestrator leader consumes it for its load view and to detect a failed site."""
        if not self.reg or self.a.telemetry_ms <= 0:
            return
        bus = await connect_bus(self.reg, self.shutdown)
        if bus is None:
            return
        self.bus_backend = bus.backend
        seq, last_busy, last_t = 0, 0.0, mono()
        while not self.shutdown.is_set():
            await asyncio.sleep(self.a.telemetry_ms / 1000.0)
            alloc = Resources(0, 0, 0)
            for inst in self.sched.instances.values():
                if inst.state == State.RUNNING:
                    alloc = alloc + inst.demand
            t = mono()
            util = (self.sched.busy_s - last_busy) / (self.sched.slots * max(1e-6, t - last_t))
            last_busy, last_t = self.sched.busy_s, t
            seq += 1
            value = {"site": self.id, "tier": self.tier, "seq": seq, "ts": now(),
                     "cpu_alloc": alloc.cpu, "cpu_cap": self.capacity.cpu, "mem_alloc": alloc.mem,
                     "mem_cap": self.capacity.mem, "bw_alloc": alloc.bw, "bw_cap": self.capacity.bw,
                     "slot_util": round(min(1.0, util), 3), "instances": len(self.sched.instances),
                     "queued": sum(len(i.queue) for i in self.sched.instances.values())}
            try:
                await bus.publish(TELEMETRY_TOPIC, self.id, value)
                self.counters["telemetry_sent"] = self.counters.get("telemetry_sent", 0) + 1
            except Exception as exc:
                self.counters["telemetry_errors"] = self.counters.get("telemetry_errors", 0) + 1
                log.debug("telemetry publish failed: %r", exc)

    async def register(self):
        if self.reg:
            await self.reg.register(name=self.id, kind="site", host=self.host, port=self.port,
                                    location=self.location, tier=self.tier, capacity=self.capacity.to_dict())
            return
        msg = {"type": "REGISTER", "site": self.id, "host": self.host, "port": self.port, "tier": self.tier,
               "capacity": self.capacity.to_dict(), "pid": os.getpid()}
        for _ in range(50):
            try:
                if (await call(*self.manager, msg, timeout=2.0)).get("ok"):
                    return
            except Exception:
                pass
            await asyncio.sleep(0.2)
        raise RuntimeError("manager unreachable")

    async def main(self):
        loop = asyncio.get_running_loop()
        pids = await asyncio.gather(*[loop.run_in_executor(self.pool, process_batch, 1)
                                      for _ in range(self.sched.slots * 2)])
        log.info("site pid %d, worker pids %s", os.getpid(), sorted(set(pids)))
        self.monitor = ResourceMonitor()                 # after the workers exist
        server = await asyncio.start_server(make_server_callback(self.handle), self.bind, self.port)
        await self.register()
        await self.part.restart_instances()
        tasks = [asyncio.create_task(self.sched.run()), asyncio.create_task(self.heartbeat_loop()),
                 asyncio.create_task(self.part.resolver_loop()), asyncio.create_task(self.telemetry_loop())]
        await self.shutdown.wait()
        self.sched.stop()
        server.close()
        for t in tasks:
            t.cancel()
        self.pool.shutdown(cancel_futures=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Telecom site node")
    ap.add_argument("--id", required=True)
    ap.add_argument("--tier", default="edge", choices=["edge", "core", "cloud"])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--manager", default="127.0.0.1:8000")
    ap.add_argument("--cpu", type=float, default=4000)
    ap.add_argument("--mem", type=float, default=4096)
    ap.add_argument("--bw", type=float, default=2000)
    ap.add_argument("--slots", type=int, default=2, help="worker OS processes")
    ap.add_argument("--work-kb", type=int, default=8192, help="size of one backlogged (S1) job")
    ap.add_argument("--heartbeat", type=float, default=1.0)
    ap.add_argument("--registry", default=None, help="S3: registry address (replaces --manager)")
    ap.add_argument("--location", default=None, help="S3: topology node of this site (default: --id)")
    ap.add_argument("--telemetry-ms", type=float, default=500,
                    help="S12: publish load to the telemetry topic every this many ms (0 = off)")
    ap.add_argument("--wal-dir", default="results/wal", help="S5: write-ahead log directory")
    ap.add_argument("--fsync", action="store_true", help="S5: fsync every WAL record")
    ap.add_argument("--indoubt-s", type=float, default=2.0, help="S5: ask about a PREPARED txn after this long")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{a.id}] %(name)s: %(message)s")
    site = Site(a)
    try:
        signal.signal(signal.SIGTERM, lambda *_: site.shutdown.set())
    except (ValueError, AttributeError):
        pass
    asyncio.run(site.main())


if __name__ == "__main__":
    main()
