"""Unit tests for the Theme 3 components. Run: python3 -m unittest discover -s tests -v"""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bus import InMemoryBus, TELEMETRY_TOPIC  # noqa: E402
from rpc import RPCClient, RPCServer, RemoteError, RESTClient, RESTServer, RPCError  # noqa: E402
from dsm import DSMClient, StateStore  # noqa: E402
from dfs import DataNode, DFSClient, NameNode  # noqa: E402


class TestBus(unittest.TestCase):
    def test_partitioned_ordering_and_offsets(self):
        b = InMemoryBus()
        b.create_topic("t", partitions=3)
        for i in range(30):
            b.publish("t", i % 5, {"i": i}, ts=float(i))
        recs = b.poll("g", "t")
        self.assertEqual(len(recs), 30)
        # ordering is preserved within each key (same key -> same partition)
        for key in range(5):
            vals = [r["value"]["i"] for r in recs if r["key"] == key]
            self.assertEqual(vals, sorted(vals))
        self.assertEqual(b.poll("g", "t"), [])          # committed: nothing left
        self.assertEqual(b.lag("g", "t"), 0)

    def test_consumer_groups_are_independent(self):
        b = InMemoryBus()
        b.create_topic("t", 2)
        for i in range(10):
            b.publish("t", "k", i)
        self.assertEqual(len(b.poll("a", "t")), 10)
        self.assertEqual(len(b.poll("b", "t")), 10)     # other group still sees all

    def test_replay_by_seek(self):
        b = InMemoryBus()
        b.create_topic("t", 1)
        for i in range(5):
            b.publish("t", "k", i)
        b.poll("g", "t")
        b.seek("g", "t", 0, 2)
        self.assertEqual([r["value"] for r in b.poll("g", "t")], [2, 3, 4])


class TestRPC(unittest.TestCase):
    def test_roundtrip_and_remote_error(self):
        srv = RPCServer({"add": lambda a, b: a + b,
                         "boom": lambda: 1 / 0}).start()
        cli = RPCClient(srv.address)
        try:
            self.assertEqual(cli.call("add", a=2, b=3), 5)
            with self.assertRaises(RemoteError):
                cli.call("boom")
            with self.assertRaises(RemoteError):
                cli.call("missing")
        finally:
            cli.close()
            srv.stop()

    def test_killed_server_raises_rpc_error(self):
        srv = RPCServer({"ping": lambda: "pong"}).start()
        addr = srv.address
        cli = RPCClient(addr, timeout=0.5)
        self.assertEqual(cli.call("ping"), "pong")
        srv.stop()
        with self.assertRaises(RPCError):
            cli.call("ping")
        cli.close()

    def test_rest_roundtrip(self):
        srv = RESTServer({"add": lambda a, b: a + b}).start()
        cli = RESTClient(srv.address)
        try:
            self.assertEqual(cli.call("add", a=4, b=5), 9)
            self.assertEqual(cli.call("add", a=1, b=1), 2)   # keep-alive reuse
        finally:
            srv.stop()


class TestDSM(unittest.TestCase):
    def test_cas_prevents_lost_updates_under_concurrency(self):
        import threading
        store = StateStore()
        srv = RPCServer(store.handlers()).start()
        clients = [DSMClient(srv.address) for _ in range(6)]
        store.put_cas("ctr", 0)

        def worker(c, n):
            for _ in range(40):
                c.cas_update("ctr", lambda v: (v or 0) + 1)

        ts = [threading.Thread(target=worker, args=(c, 40)) for c in clients]
        [t.start() for t in ts]
        [t.join() for t in ts]
        try:
            self.assertEqual(store.get("ctr")["value"], 240)
        finally:
            for c in clients:
                c.close()
            srv.stop()

    def test_duplicate_request_applied_once(self):
        store = StateStore()
        r1 = store.put_cas("k", "v", None, req_id="abc")
        r2 = store.put_cas("k", "v", None, req_id="abc")    # retry of the same request
        self.assertEqual(r1, r2)
        self.assertEqual(store.get("k")["version"], 1)

    def test_cached_get_hits_when_version_unchanged(self):
        store = StateStore()
        srv = RPCServer(store.handlers()).start()
        c = DSMClient(srv.address)
        try:
            store.put_cas("k", "a")
            self.assertEqual(c.cached_get("k"), "a")
            self.assertEqual(c.cached_get("k"), "a")
            self.assertEqual((c.cache_misses, c.cache_hits), (1, 1))
            store.put_cas("k", "b")
            self.assertEqual(c.cached_get("k"), "b")       # version changed -> refetch
        finally:
            c.close()
            srv.stop()


class TestDFS(unittest.TestCase):
    def _cluster(self, n_dn=3, R=2):
        nn = NameNode(replication=R, dead_after_s=1.0, check_every_s=0.2)
        nn_srv = RPCServer(nn.handlers()).start()
        dns = [DataNode(f"dn{i}", nn_srv.address, hb_every_s=0.2).start() for i in range(n_dn)]
        nn.start_monitor()
        time.sleep(0.3)
        return nn, nn_srv, dns

    def test_write_read_roundtrip(self):
        nn, srv, dns = self._cluster()
        cli = DFSClient(srv.address, chunk_size=1000)
        try:
            data = os.urandom(5500)
            cli.write("/f", data)
            self.assertEqual(cli.read("/f"), data)
        finally:
            cli.close()
            nn.stop_monitor()
            for d in dns:
                d.kill()
            srv.stop()

    def test_read_survives_one_datanode_failure_and_is_repaired(self):
        nn, srv, dns = self._cluster(n_dn=3, R=2)
        cli = DFSClient(srv.address, chunk_size=1000)
        try:
            data = os.urandom(8000)
            cli.write("/g", data)
            dns[0].kill()
            self.assertEqual(cli.read("/g"), data)          # failover to the other replica
            deadline = time.time() + 8
            while time.time() < deadline and "dn0" not in nn.status()["dead"]:
                time.sleep(0.1)                              # wait for dead-node detection
            self.assertIn("dn0", nn.status()["dead"])
            while time.time() < deadline and nn.status()["under_replicated"] > 0:
                time.sleep(0.1)
            self.assertEqual(nn.status()["under_replicated"], 0)
            self.assertGreater(nn.repairs, 0)
            self.assertEqual(cli.read("/g"), data)          # still readable after repair
        finally:
            cli.close()
            nn.stop_monitor()
            for d in dns[1:]:
                d.kill()
            srv.stop()


class TestReconcile(unittest.TestCase):
    def test_stale_reservation_released_and_ledger_kept(self):
        from live_demo import Allocator, NodeAgent
        bus = InMemoryBus()
        bus.create_topic(TELEMETRY_TOPIC, 3)
        store = StateStore()
        dsm = RPCServer(store.handlers()).start()
        agent = NodeAgent("n1", 8, bus, hb_s=0.2).start()
        alloc = Allocator([agent], dsm.address, bus)
        try:
            self.assertEqual(alloc.place("s1", 1.0), "n1")
            agent.sess["ghost"] = 2.0          # reservation the ledger does not know about
            alloc.reconcile()
            self.assertNotIn("ghost", agent.sess)
            self.assertIn("s1", agent.sess)
            self.assertEqual(alloc.stale_released, 1)
        finally:
            agent.kill()
            alloc.dsm.close()
            dsm.stop()


if __name__ == "__main__":
    unittest.main()
