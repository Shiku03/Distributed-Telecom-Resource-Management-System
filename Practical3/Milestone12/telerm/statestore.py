"""S11/S12 - distributed shared state (DSM-style abstraction) as a TeleRM service.

A shared, versioned key-value space hosted by the "statestore" service and reached only through
RPC (telerm/protocol.py). In S12 the two edge gateways use it to keep shared per-session usage
accounting (tasks and bytes served per service instance, plus a system-wide total). Both
gateways update the same keys concurrently, which is exactly where lost updates appear.

  GET key             -> {value, version}
  VERSION key         -> version only (cheap; used to validate a cached copy)
  CAS key value expect_version req_id
                      -> writes only if the version is still `expect_version`.
                         The result is remembered per (key, req_id): a retried request whose first
                         reply was lost gets the original answer instead of being applied twice
                         (RPC retries are at-least-once; this makes the write exactly-once).
  PUT key value       -> unconditional write (the naive mode, kept for the comparison)

Client (StateClient):
  cas_update(key, fn) read, apply fn, CAS; retry on conflict   (no lost updates)
  naive_update(key, fn) read, apply fn, PUT                    (lost updates under concurrency)
  cached_get(key)     read-through cache validated by VERSION  (a hit costs one small RPC)

Run:  python -m telerm.statestore --port 8030 --registry 127.0.0.1:8010
"""
import argparse
import asyncio
import json
import logging
import os
import signal
import uuid

from .naming import RegistryClient
from .protocol import STATS, make_server_callback

log = logging.getLogger("statestore")


class StateStore:
    def __init__(self, a):
        self.a = a
        self.d: dict[str, list] = {}            # key -> [value, version]
        self.applied: dict[tuple, dict] = {}    # (key, req_id) -> first result
        self.counters = {"get": 0, "version": 0, "cas_ok": 0, "cas_conflict": 0, "put": 0, "duplicates": 0}
        self.shutdown = asyncio.Event()

    async def handle(self, m):
        t = m.get("type")
        if t == "GET":
            self.counters["get"] += 1
            v, ver = self.d.get(m["key"], [None, 0])
            return {"ok": True, "value": v, "version": ver}
        if t == "VERSION":
            self.counters["version"] += 1
            return {"ok": True, "version": self.d.get(m["key"], [None, 0])[1]}
        if t == "CAS":
            k, rid = m["key"], m.get("req_id")
            if rid is not None and (k, rid) in self.applied:
                self.counters["duplicates"] += 1
                return self.applied[(k, rid)]
            cur = self.d.get(k, [None, 0])[1]
            if m.get("expect_version") is not None and m["expect_version"] != cur:
                self.counters["cas_conflict"] += 1
                res = {"ok": True, "applied": False, "version": cur}
            else:
                self.d[k] = [m["value"], cur + 1]
                self.counters["cas_ok"] += 1
                res = {"ok": True, "applied": True, "version": cur + 1}
            if rid is not None:
                self.applied[(k, rid)] = res
                if len(self.applied) > 200_000:            # bounded duplicate table
                    for key in list(self.applied)[:50_000]:
                        del self.applied[key]
            return res
        if t == "PUT":
            cur = self.d.get(m["key"], [None, 0])[1]
            self.d[m["key"]] = [m["value"], cur + 1]
            self.counters["put"] += 1
            return {"ok": True, "version": cur + 1}
        if t == "KEYS":
            pre = m.get("prefix", "")
            return {"ok": True, "keys": sorted(k for k in self.d if k.startswith(pre))}
        if t == "DUMP":
            pre = m.get("prefix", "")
            return {"ok": True, "items": {k: {"value": v[0], "version": v[1]} for k, v in self.d.items()
                                          if k.startswith(pre)}}
        if t == "STATUS":
            return {"ok": True, "status": {"pid": os.getpid(), "keys": len(self.d), **self.counters,
                                           "comm": dict(STATS)}}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    async def main(self):
        a = self.a
        server = await asyncio.start_server(make_server_callback(self.handle), a.bind, a.port)
        reg = RegistryClient(a.registry)
        await reg.register(name="statestore", kind="service", host=a.host, port=a.port, location=a.location)
        log.info("statestore pid %d on %s:%d", os.getpid(), a.bind, a.port)

        async def beat():
            while not self.shutdown.is_set():
                await asyncio.sleep(1.0)
                await reg.heartbeat()
        task = asyncio.create_task(beat())
        await self.shutdown.wait()
        task.cancel()
        server.close()
        if a.dump:
            json.dump({k: v for k, v in self.d.items()}, open(a.dump, "w"), indent=1)


class StateClient:
    def __init__(self, registry: RegistryClient, timeout=2.0):
        self.reg = registry
        self.timeout = timeout
        self.cache: dict[str, tuple] = {}
        self.stats = {"rpcs": 0, "cas_attempts": 0, "cas_conflicts": 0, "cache_hits": 0, "cache_misses": 0}

    async def _rpc(self, msg):
        self.stats["rpcs"] += 1
        return await self.reg.call_service("statestore", msg, timeout=self.timeout, retry_s=1.0)

    async def get(self, key):
        r = await self._rpc({"type": "GET", "key": key})
        return r["value"], r["version"]

    async def cas_update(self, key, fn, max_tries=1000):
        for _ in range(max_tries):
            value, ver = await self.get(key)
            new = fn(value)
            self.stats["cas_attempts"] += 1
            r = await self._rpc({"type": "CAS", "key": key, "value": new, "expect_version": ver,
                                 "req_id": uuid.uuid4().hex})
            if r.get("applied"):
                return new
            self.stats["cas_conflicts"] += 1
        raise RuntimeError(f"CAS on {key} gave up")

    async def naive_update(self, key, fn):
        value, _ = await self.get(key)
        new = fn(value)
        await self._rpc({"type": "PUT", "key": key, "value": new})
        return new

    async def cached_get(self, key):
        ver = (await self._rpc({"type": "VERSION", "key": key}))["version"]
        hit = self.cache.get(key)
        if hit is not None and hit[1] == ver:
            self.stats["cache_hits"] += 1
            return hit[0]
        self.stats["cache_misses"] += 1
        value, ver = await self.get(key)
        self.cache[key] = (value, ver)
        return value

    async def dump(self, prefix=""):
        return (await self._rpc({"type": "DUMP", "prefix": prefix}))["items"]


def main(argv=None):
    ap = argparse.ArgumentParser(description="TeleRM shared state store")
    ap.add_argument("--port", type=int, default=8030)
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--registry", default="127.0.0.1:8010")
    ap.add_argument("--location", default="core-1")
    ap.add_argument("--dump", default=None, help="write the final key space to this JSON file on shutdown")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [statestore] %(name)s: %(message)s")
    s = StateStore(a)
    try:
        signal.signal(signal.SIGTERM, lambda *_: s.shutdown.set())
    except (ValueError, AttributeError):
        pass
    asyncio.run(s.main())


if __name__ == "__main__":
    main()
