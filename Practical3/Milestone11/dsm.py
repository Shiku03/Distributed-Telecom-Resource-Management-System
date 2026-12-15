"""Milestone 11 - distributed shared state (DSM-style abstraction).

A shared, versioned key-value space hosted on a state server and reached only
through RPC. Every entry carries a version number. Writes can be:

  naive_update  read, modify, write unconditionally (lost updates under concurrency)
  cas_update    read, modify, write only if the version is unchanged (retry on conflict)

Each write carries a request id. The server remembers the result for each
(key, request id), so a retried request whose first reply was lost returns the
original result instead of being applied twice. This closes the at-least-once
hazard described in rpc.py for the state operations.

cached_get is a read-through cache validated by version: a hit costs one small
RPC (the version check), a miss costs a full read.
"""
import threading
import uuid

from rpc import RPCClient


class StateStore:
    def __init__(self):
        self._d = {}                 # key -> (value, version)
        self._applied = {}           # (key, req_id) -> result of the first application
        self._lock = threading.Lock()

    def handlers(self):
        return {"get": self.get, "version": self.version, "put_cas": self.put_cas,
                "keys": self.keys}

    def get(self, key):
        with self._lock:
            value, ver = self._d.get(key, (None, 0))
            return {"value": value, "version": ver}

    def version(self, key):
        with self._lock:
            return self._d.get(key, (None, 0))[1]

    def put_cas(self, key, value, expect_version=None, req_id=None):
        with self._lock:
            if req_id is not None and (key, req_id) in self._applied:
                return self._applied[(key, req_id)]          # duplicate delivery
            cur = self._d.get(key, (None, 0))[1]
            if expect_version is not None and expect_version != cur:
                result = {"ok": False, "version": cur}
            else:
                self._d[key] = (value, cur + 1)
                result = {"ok": True, "version": cur + 1}
            if req_id is not None:
                self._applied[(key, req_id)] = result
            return result

    def keys(self, prefix=""):
        with self._lock:
            return sorted(k for k in self._d if k.startswith(prefix))


class DSMClient:
    def __init__(self, address, timeout=2.0):
        self.rpc = RPCClient(address, timeout)
        self._cache = {}
        self.cache_hits = 0
        self.cache_misses = 0
        self.cas_attempts = 0

    def get(self, key):
        return self.rpc.call("get", key=key)

    def naive_update(self, key, fn):
        cur = self.get(key)
        new_value = fn(cur["value"])
        self.rpc.call("put_cas", key=key, value=new_value, expect_version=None)
        return new_value

    def cas_update(self, key, fn, max_retries=10_000):
        for _ in range(max_retries):
            cur = self.get(key)
            new_value = fn(cur["value"])
            self.cas_attempts += 1
            r = self.rpc.call("put_cas", key=key, value=new_value,
                              expect_version=cur["version"], req_id=uuid.uuid4().hex)
            if r["ok"]:
                return new_value
        raise RuntimeError(f"CAS on {key!r} gave up after {max_retries} attempts")

    def cached_get(self, key):
        ver = self.rpc.call("version", key=key)
        hit = self._cache.get(key)
        if hit is not None and hit[1] == ver:
            self.cache_hits += 1
            return hit[0]
        self.cache_misses += 1
        cur = self.get(key)
        self._cache[key] = (cur["value"], cur["version"])
        return cur["value"]

    def close(self):
        self.rpc.close()
