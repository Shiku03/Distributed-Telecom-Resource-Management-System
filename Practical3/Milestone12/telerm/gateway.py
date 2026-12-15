"""Edge API gateway (S3): the front door of TeleRM at each edge site.

Users (here: the traffic generator) only ever talk to the gateway of the edge they are
attached to. They never need to know where anything runs.

  REQUEST -> forwarded to the orchestrator (found through the registry)
  TASK    -> the gateway finds which site hosts the instance (route cache, else ask the
             registry), forwards the task over a persistent channel, returns the reply

Link delay: when --delay-mode emulate, the gateway waits the one-way delay of the path
edge -> hosting site before forwarding the task, and again before returning the reply.
So a task for an instance in the cloud really takes 2 x (edge->core + core->cloud) longer.
This emulates the network in software (the test machine's kernel has no netem).

S12 additions
  * failure transparency (--retry-s): if the hosting site does not answer, the gateway drops the
    cached route, asks the registry again and retries until --retry-s has passed. When the
    orchestrator fails an instance over to another site it republishes the route, so the user
    sees a slower task instead of an error.
  * shared usage accounting (--usage-flush-s): tasks served per instance are added to the shared
    state store (telerm/statestore.py) with compare-and-set: keys usage/<sid> and usage/total are
    updated concurrently by both gateways. --usage-mode naive uses unconditional writes instead
    (to show lost updates).

Run:  python -m telerm.gateway --name gw-A --location edge-A --port 8201 --registry 127.0.0.1:8010
"""
import argparse
import asyncio
import logging
import os
import signal

from .monitor import ResourceMonitor
from .naming import RegistryClient, split_addr
from .protocol import STATS, Channel, make_server_callback, mono, now
from .statestore import StateClient

log = logging.getLogger("gateway")


class Gateway:
    def __init__(self, a):
        self.a = a
        self.reg = RegistryClient(a.registry)
        self.routes: dict[str, dict] = {}            # instance id -> route (cache)
        self.channels: dict[str, Channel] = {}       # site address -> persistent channel
        self.chan_lock = asyncio.Lock()
        self.counters = {"requests": 0, "tasks": 0, "tasks_ok": 0, "tasks_failed": 0,
                         "cache_hits": 0, "cache_misses": 0, "retried_tasks": 0, "retries": 0,
                         "usage_flushed": 0, "usage_flush_errors": 0}
        self.pending_usage: dict[str, int] = {}                 # sid -> tasks not yet added to the state store
        self.state = StateClient(self.reg)
        self.shutdown = asyncio.Event()

    async def channel(self, address):
        ch = self.channels.get(address)
        if ch is None or ch.reader_task is None or ch.reader_task.done():
            async with self.chan_lock:
                ch = self.channels.get(address)
                if ch is None or ch.reader_task is None or ch.reader_task.done():
                    ch = Channel(*split_addr(address))
                    await ch.connect()
                    self.channels[address] = ch
        return ch

    async def route(self, sid):
        r = self.routes.get(sid)
        if r is not None:
            self.counters["cache_hits"] += 1
            return r
        self.counters["cache_misses"] += 1
        r = await self.reg.rpc({"type": "RESOLVE", "sid": sid}, timeout=3.0)
        if not r.get("ok"):
            return None
        self.routes[sid] = r
        return r

    async def handle_task(self, msg):
        self.counters["tasks"] += 1
        deadline = mono() + self.a.retry_s
        attempt = 0
        while True:
            reply = await self._task_once(msg)
            retryable = reply.get("status") in ("UPSTREAM_ERROR", "NO_INSTANCE", "NO_ROUTE")
            if not retryable or mono() >= deadline:
                break
            attempt += 1
            self.counters["retries"] += 1
            await asyncio.sleep(min(0.2, 0.05 * attempt))
        if attempt:
            self.counters["retried_tasks"] += 1
            reply["attempts"] = attempt + 1
        if reply.get("ok"):
            self.counters["tasks_ok"] += 1
            if self.a.usage_flush_s > 0:
                self.pending_usage[msg["sid"]] = self.pending_usage.get(msg["sid"], 0) + 1
        else:
            self.counters["tasks_failed"] += 1
        return reply

    async def usage_loop(self):
        """Add the tasks served since the last flush to the shared usage keys (CAS or naive)."""
        add = lambda n: (lambda v: (v or 0) + n)
        while not self.shutdown.is_set():
            await asyncio.sleep(self.a.usage_flush_s)
            batch, self.pending_usage = self.pending_usage, {}
            total = sum(batch.values())
            if not total:
                continue
            upd = self.state.cas_update if self.a.usage_mode == "cas" else self.state.naive_update
            try:
                for sid, n in batch.items():
                    await upd(f"usage/{sid}", add(n))
                await upd("usage/total", add(total))
                await upd(f"usage/gw/{self.a.name}", add(total))
                self.counters["usage_flushed"] += total
            except Exception:
                self.counters["usage_flush_errors"] += 1

    async def _task_once(self, msg):
        r = await self.route(msg["sid"])
        if r is None:
            return {"ok": False, "status": "NO_ROUTE"}
        one_way = r.get("link_ms", 0.0) / 1000 if self.a.delay_mode == "emulate" else 0.0
        if one_way:
            await asyncio.sleep(one_way)                      # edge -> hosting site
        t0 = mono()
        try:
            ch = await self.channel(r["address"])
            reply = await ch.request({k: v for k, v in msg.items() if k != "rid"}, timeout=self.a.timeout)
        except Exception as exc:
            self.routes.pop(msg["sid"], None)
            self.channels.pop(r["address"], None)
            return {"ok": False, "status": "UPSTREAM_ERROR", "error": repr(exc)[:80]}
        upstream_ms = (mono() - t0) * 1000
        if reply.get("status") == "NO_INSTANCE":
            self.routes.pop(msg["sid"], None)                 # stale route
        if one_way:
            await asyncio.sleep(one_way)                      # hosting site -> edge
        reply = {k: v for k, v in reply.items() if k != "rid"}
        return {**reply, "site": r["site"], "upstream_ms": round(upstream_ms, 3),
                "link_emulated_ms": round(2000 * one_way, 3)}

    async def handle(self, msg):
        t = msg.get("type")
        if t == "TASK":
            return await self.handle_task(msg)
        if t == "REQUEST":
            self.counters["requests"] += 1
            return await self.reg.call_service("orchestrator", {"type": "REQUEST", "request": msg["request"]},
                                               timeout=10.0, retry_s=5.0)
        if t == "STATUS":
            return {"ok": True, "status": {"name": self.a.name, "pid": os.getpid(), "counters": dict(self.counters),
                                           "routes_cached": len(self.routes), "comm": dict(STATS),
                                           "state_client": dict(self.state.stats)}}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    async def main(self):
        a = self.a
        server = await asyncio.start_server(make_server_callback(self.handle), a.bind, a.port)
        await self.reg.register(name=a.name, kind="gateway", host=a.host, port=a.port, location=a.location,
                                tier="edge")
        log.info("gateway %s pid %d on %s:%d (location %s, delay %s)", a.name, os.getpid(), a.bind, a.port,
                 a.location, a.delay_mode)
        mon = ResourceMonitor()

        async def beat():
            while not self.shutdown.is_set():
                await asyncio.sleep(1.0)
                sample = {**mon.sample(), **self.counters, "msgs_sent": STATS["msgs_sent"],
                          "msgs_recv": STATS["msgs_recv"]}
                await self.reg.heartbeat()
                try:
                    await self.reg.call_service("telemetry", {"type": "REPORT", "node": a.name, "kind": "gateway",
                                                              "ts": now(), "sample": sample}, timeout=2.0)
                except Exception:
                    pass
        task = asyncio.create_task(beat())
        usage = asyncio.create_task(self.usage_loop()) if a.usage_flush_s > 0 else None
        await self.shutdown.wait()
        task.cancel()
        if usage:
            usage.cancel()
        server.close()


def main(argv=None):
    ap = argparse.ArgumentParser(description="TeleRM edge API gateway")
    ap.add_argument("--name", required=True)
    ap.add_argument("--location", required=True, help="the edge site this gateway serves, e.g. edge-A")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--registry", default="127.0.0.1:8010")
    ap.add_argument("--delay-mode", default="emulate", choices=["emulate", "none"])
    ap.add_argument("--timeout", type=float, default=2.0)
    ap.add_argument("--retry-s", type=float, default=0.0, help="S12: keep retrying a failed task this long")
    ap.add_argument("--usage-flush-s", type=float, default=0.0, help="S12: usage accounting flush interval")
    ap.add_argument("--usage-mode", default="cas", choices=["cas", "naive"])
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{a.name}] %(name)s: %(message)s")
    g = Gateway(a)
    try:
        signal.signal(signal.SIGTERM, lambda *_: g.shutdown.set())
    except (ValueError, AttributeError):
        pass
    asyncio.run(g.main())


if __name__ == "__main__":
    main()
