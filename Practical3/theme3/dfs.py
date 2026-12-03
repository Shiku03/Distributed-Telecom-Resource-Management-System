"""Milestone 12 - distributed file system.

NameNode   metadata (file -> chunks -> replica DataNodes), DataNode heartbeats,
           dead-node detection, and re-replication of under-replicated chunks.
DataNode   stores chunk bytes; serves store / fetch; copies chunks to peers.
DFSClient  write: chunk the file, place R replicas per chunk, write to each.
           read : fetch each chunk from its replicas, failing over on error.

Replication factor R (default 2). Chunks are kept in memory on DataNodes; this
keeps the experiments about distribution and recovery, not about disks.
"""
import base64
import threading
import time
import uuid

from rpc import RPCClient, RPCError, RemoteError, RPCServer


class NameNode:
    def __init__(self, replication=2, dead_after_s=3.0, check_every_s=0.5):
        self.R = replication
        self.dead_after = dead_after_s
        self.check_every = check_every_s
        self._dn = {}          # dn_id -> {"addr", "last", "used", "alive"}
        self._files = {}       # path -> [{"id", "size"}]
        self._chunks = {}      # chunk_id -> {"replicas": set(dn_id), "size": int}
        self._lock = threading.RLock()
        self._clients = {}
        self._stop = threading.Event()
        self.events = []       # (monotonic time, kind, detail)
        self.repairs = 0

    def handlers(self):
        return {"register": self.register, "heartbeat": self.heartbeat,
                "allocate": self.allocate, "commit": self.commit, "abort": self.abort,
                "lookup": self.lookup, "status": self.status}

    def _event(self, kind, detail):
        self.events.append((time.monotonic(), kind, detail))

    def register(self, dn_id, host, port):
        with self._lock:
            self._dn[dn_id] = {"addr": [host, port], "last": time.monotonic(),
                               "used": 0, "alive": True}
        self._event("datanode_registered", dn_id)
        return True

    def heartbeat(self, dn_id, used):
        with self._lock:
            d = self._dn.get(dn_id)
            if d is None:
                return False
            if not d["alive"]:
                self._event("datanode_back", dn_id)
            d.update(last=time.monotonic(), used=used, alive=True)
            return True

    def _live(self):
        return [i for i, d in self._dn.items() if d["alive"]]

    def allocate(self, chunk_id, size):
        with self._lock:
            live = sorted(self._live(), key=lambda i: (self._dn[i]["used"], i))
            if len(live) < self.R:
                raise RuntimeError(f"only {len(live)} live DataNodes, need {self.R}")
            reps = live[:self.R]
            self._chunks[chunk_id] = {"replicas": set(reps), "size": size}
            for i in reps:
                self._dn[i]["used"] += size
            return [{"dn": i, "addr": self._dn[i]["addr"]} for i in reps]

    def commit(self, path, chunks):
        with self._lock:
            self._files[path] = chunks
        return True

    def abort(self, chunk_ids):
        """Forget chunks allocated by a write that failed before commit."""
        with self._lock:
            for cid in chunk_ids:
                self._chunks.pop(cid, None)
        return True

    def lookup(self, path):
        with self._lock:
            if path not in self._files:
                raise FileNotFoundError(path)
            out = []
            for c in self._files[path]:
                info = self._chunks[c["id"]]
                reps = [{"dn": i, "addr": self._dn[i]["addr"], "alive": self._dn[i]["alive"]}
                        for i in sorted(info["replicas"])]
                out.append({"id": c["id"], "size": c["size"], "replicas": reps})
            return out

    def status(self):
        with self._lock:
            under = sum(1 for info in self._chunks.values()
                        if sum(self._dn[r]["alive"] for r in info["replicas"]) < self.R)
            return {"alive": sorted(self._live()),
                    "dead": sorted(i for i, d in self._dn.items() if not d["alive"]),
                    "chunks": len(self._chunks), "under_replicated": under,
                    "repairs": self.repairs}

    def _rpc(self, dn_id):
        if dn_id not in self._clients:
            self._clients[dn_id] = RPCClient(self._dn[dn_id]["addr"], timeout=2.0)
        return self._clients[dn_id]

    def monitor_once(self):
        now = time.monotonic()
        with self._lock:
            for i, d in self._dn.items():
                if d["alive"] and now - d["last"] > self.dead_after:
                    d["alive"] = False
                    self._event("datanode_dead", i)
            under = [cid for cid, info in self._chunks.items()
                     if sum(self._dn[r]["alive"] for r in info["replicas"]) < self.R]
        for cid in under:
            self._repair_chunk(cid)

    def _repair_chunk(self, cid):
        with self._lock:
            info = self._chunks[cid]
            alive = sorted(r for r in info["replicas"] if self._dn[r]["alive"])
            if not alive:
                self._event("chunk_lost", cid)
                return
            need = self.R - len(alive)
            targets = sorted((i for i in self._live() if i not in info["replicas"]),
                             key=lambda i: (self._dn[i]["used"], i))[:need]
            src = alive[0]
            tgt_addrs = [(t, self._dn[t]["addr"]) for t in targets]
        for tgt, addr in tgt_addrs:
            try:
                self._rpc(src).call("copy_to", chunk_id=cid, host=addr[0], port=addr[1])
            except (RPCError, RemoteError) as exc:
                self._event("repair_failed", f"{cid} {src}->{tgt}: {exc}")
                continue
            with self._lock:
                info["replicas"].add(tgt)
                self.repairs += 1
            self._event("chunk_repaired", f"{cid[:8]} {src}->{tgt}")

    def start_monitor(self):
        def loop():
            while not self._stop.is_set():
                self.monitor_once()
                self._stop.wait(self.check_every)
        threading.Thread(target=loop, daemon=True).start()

    def stop_monitor(self):
        self._stop.set()


class DataNode:
    def __init__(self, dn_id, namenode_addr, hb_every_s=1.0):
        self.dn_id = dn_id
        self._chunks = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.hb_every = hb_every_s
        self.server = RPCServer({"store": self.store, "fetch": self.fetch,
                                 "copy_to": self.copy_to, "has": self.has})
        self._nn = RPCClient(namenode_addr, timeout=2.0)

    def store(self, chunk_id, data_b64):
        data = base64.b64decode(data_b64)
        with self._lock:
            self._chunks[chunk_id] = data
        return len(data)

    def fetch(self, chunk_id):
        with self._lock:
            if chunk_id not in self._chunks:
                raise KeyError(f"chunk {chunk_id} not on {self.dn_id}")
            return base64.b64encode(self._chunks[chunk_id]).decode()

    def has(self, chunk_id):
        with self._lock:
            return chunk_id in self._chunks

    def copy_to(self, chunk_id, host, port):
        data_b64 = self.fetch(chunk_id)
        RPCClient((host, port)).call("store", chunk_id=chunk_id, data_b64=data_b64)
        return True

    def used(self):
        with self._lock:
            return sum(len(v) for v in self._chunks.values())

    def start(self):
        self.server.start()
        self._nn.call("register", dn_id=self.dn_id,
                      host=self.server.address[0], port=self.server.address[1])
        threading.Thread(target=self._hb_loop, daemon=True).start()
        return self

    def _hb_loop(self):
        while not self._stop.is_set():
            try:
                self._nn.call("heartbeat", dn_id=self.dn_id, used=self.used())
            except RPCError:
                pass
            self._stop.wait(self.hb_every)

    def kill(self):
        """Simulated crash: stop heartbeats and stop answering RPCs."""
        self._stop.set()
        self.server.stop()


class DFSClient:
    def __init__(self, namenode_addr, chunk_size=64 * 1024, timeout=2.0):
        self.nn = RPCClient(namenode_addr, timeout=timeout)
        self.chunk_size = chunk_size
        self.timeout = timeout
        self._dn = {}
        self.failovers = 0

    def _dn_client(self, addr):
        key = tuple(addr)
        if key not in self._dn:
            self._dn[key] = RPCClient(key, timeout=self.timeout)
        return self._dn[key]

    def write(self, path, data: bytes):
        chunks, allocated = [], []
        try:
            for off in range(0, max(len(data), 1), self.chunk_size):
                piece = data[off: off + self.chunk_size]
                cid = uuid.uuid4().hex
                allocated.append(cid)
                reps = self.nn.call("allocate", chunk_id=cid, size=len(piece))
                b64 = base64.b64encode(piece).decode()
                for r in reps:
                    self._dn_client(r["addr"]).call("store", chunk_id=cid, data_b64=b64)
                chunks.append({"id": cid, "size": len(piece)})
            self.nn.call("commit", path=path, chunks=chunks)
        except Exception:
            try:
                self.nn.call("abort", chunk_ids=allocated)   # no orphan chunk records
            except (RPCError, RemoteError):
                pass
            raise
        return len(chunks)

    def read(self, path) -> bytes:
        meta = self.nn.call("lookup", path=path)
        parts = []
        for c in meta:
            # live replicas first; a replica the NameNode has marked dead is tried last
            reps = sorted(c["replicas"], key=lambda r: not r["alive"])
            piece = None
            for r in reps:
                try:
                    piece = base64.b64decode(self._dn_client(r["addr"]).call("fetch", chunk_id=c["id"]))
                    break
                except (RPCError, RemoteError):
                    self.failovers += 1
            if piece is None:
                raise RPCError(f"chunk {c['id'][:8]} unavailable on all replicas")
            parts.append(piece)
        return b"".join(parts)

    def close(self):
        self.nn.close()
        for c in self._dn.values():
            c.close()
