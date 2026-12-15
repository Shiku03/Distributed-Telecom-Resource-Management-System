"""Unit tests for the S12 additions (no sockets except where stated).

    python -m unittest discover -s tests -v
"""
import argparse
import asyncio
import json
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from telerm.bus import PARTITIONS, LogBroker, partition_of  # noqa: E402
from telerm.dfs import NameNode  # noqa: E402
from telerm.manager import Manager  # noqa: E402
from telerm.resources import Resources  # noqa: E402
from telerm.statestore import StateStore  # noqa: E402


def run(coro):
    return asyncio.run(coro)


class TestLogBroker(unittest.TestCase):
    """The stand-in broker must behave like Kafka for what TeleRM relies on."""

    def setUp(self):
        self.b = LogBroker(argparse.Namespace())

    def produce(self, key, v):
        return run(self.b.handle({"type": "PRODUCE", "topic": "t", "key": key, "value": v}))

    def fetch(self, group, latest=False):
        return run(self.b.handle({"type": "FETCH", "topic": "t", "group": group, "latest": latest}))["records"]

    def test_same_key_same_partition_in_order(self):
        for i in range(20):
            r = self.produce("edge-A", i)
            self.assertEqual(r["partition"], partition_of("edge-A"))
        vals = [x["value"] for x in self.fetch("g") if x["key"] == "edge-A"]
        self.assertEqual(vals, list(range(20)))

    def test_groups_are_independent_and_offsets_commit(self):
        for i in range(5):
            self.produce(f"s{i}", i)
        self.assertEqual(len(self.fetch("orch-o1")), 5)
        self.assertEqual(len(self.fetch("orch-o2")), 5)          # every replica sees every record
        self.assertEqual(self.fetch("orch-o1"), [])               # committed: nothing new
        self.produce("s0", 99)
        self.assertEqual([x["value"] for x in self.fetch("orch-o1")], [99])

    def test_latest_skips_history_and_seek_replays(self):
        for i in range(4):
            self.produce("k", i)
        self.assertEqual(self.fetch("late", latest=True), [])
        run(self.b.handle({"type": "SEEK", "topic": "t", "group": "late", "offset": 0}))
        self.assertEqual(len(self.fetch("late")), 4)

    def test_partitions(self):
        self.assertTrue(0 <= partition_of("anything") < PARTITIONS)


class TestStateStore(unittest.TestCase):
    def setUp(self):
        self.s = StateStore(argparse.Namespace())

    def h(self, **m):
        return run(self.s.handle(m))

    def test_cas_conflict(self):
        self.assertTrue(self.h(type="CAS", key="k", value=1, expect_version=0, req_id="a")["applied"])
        r = self.h(type="CAS", key="k", value=2, expect_version=0, req_id="b")
        self.assertFalse(r["applied"])
        self.assertEqual(r["version"], 1)
        self.assertEqual(self.h(type="GET", key="k")["value"], 1)

    def test_duplicate_request_applied_once(self):
        first = self.h(type="CAS", key="k", value=1, expect_version=0, req_id="x")
        again = self.h(type="CAS", key="k", value=1, expect_version=0, req_id="x")   # retry after a lost reply
        self.assertEqual(first, again)
        self.assertEqual(self.h(type="VERSION", key="k")["version"], 1)
        self.assertEqual(self.s.counters["duplicates"], 1)


class TestNameNode(unittest.TestCase):
    def ns(self, d):
        return argparse.Namespace(replication=2, data_dir=d, check_s=0.5, dead_after_s=3.0)

    def test_allocate_needs_r_live_datanodes_and_journal_recovers(self):
        d = tempfile.mkdtemp()

        async def go():
            nn = NameNode(self.ns(d))
            for i in (1, 2, 3):
                await nn.handle({"type": "DN_REGISTER", "id": f"dn-{i}", "address": f"h:{i}"})
            r = await nn.handle({"type": "ALLOCATE", "chunk": "c1", "size": 10})
            self.assertEqual(len(r["replicas"]), 2)
            await nn.handle({"type": "COMMIT", "path": "/f", "chunks": [{"id": "c1", "size": 10}]})
            nn.journal.close()
            nn2 = NameNode(self.ns(d))                       # restart: namespace comes back from the journal
            self.assertIn("/f", nn2.files)
            self.assertEqual(nn2.chunks["c1"]["replicas"], set(x["dn"] for x in r["replicas"]))
            nn3 = NameNode(self.ns(tempfile.mkdtemp()))
            await nn3.handle({"type": "DN_REGISTER", "id": "dn-1", "address": "h:1"})
            r = await nn3.handle({"type": "ALLOCATE", "chunk": "c", "size": 1})
            self.assertFalse(r["ok"])                        # R = 2 cannot be met with one DataNode
        run(go())

    def test_dead_datanode_makes_chunk_under_replicated(self):
        async def go():
            nn = NameNode(self.ns(tempfile.mkdtemp()))
            for i in (1, 2):
                await nn.handle({"type": "DN_REGISTER", "id": f"dn-{i}", "address": f"h:{i}"})
            await nn.handle({"type": "ALLOCATE", "chunk": "c1", "size": 10})
            self.assertEqual(nn.under_replicated(), [])
            nn.dn["dn-1"]["alive"] = False
            self.assertEqual(nn.under_replicated(), ["c1"])
        run(go())


class TestMoveCommand(unittest.TestCase):
    """The failover MOVE is a replicated command: it must move the reservation, not duplicate it."""

    def manager(self):
        d = tempfile.mkdtemp()
        topo = os.path.join(d, "t.json")
        json.dump({"links": [{"a": "edge-A", "b": "core-1", "capacity_mbps": 1000, "latency_ms": 5},
                             {"a": "core-1", "b": "cloud-1", "capacity_mbps": 1000, "latency_ms": 20}]}, open(topo, "w"))
        a = argparse.Namespace(port=0, bind="127.0.0.1", policy="tier_aware", hb_timeout=3, out=d, topology=topo,
                               registry=None, raft_id=None, telemetry_ms=0, miss_k=3, snapshot_s=0)
        return Manager(a)

    def test_move_transfers_reservation(self):
        m = self.manager()
        cap = {"cpu": 1000, "mem": 1000, "bw": 1000}
        common = {"capacity": cap, "host": "h", "port": 1}
        r = m.apply({"op": "ADMIT", "service": "x", "ingress": "edge-A", "site": "cloud-1",
                     "path": m.topo.path("edge-A", "cloud-1")[0], "latency_ms": 25,
                     "demand": {"cpu": 400, "mem": 1, "bw": 10}, "tier": "cloud", **common}, 1)
        sid = r["sid"]
        mv = m.apply({"op": "MOVE", "sid": sid, "site": "core-1", "path": m.topo.path("edge-A", "core-1")[0],
                      "latency_ms": 5, "tier": "core", **common}, 2)
        self.assertTrue(mv["ok"])
        self.assertEqual(m.alloc[sid]["site"], "core-1")
        self.assertAlmostEqual(m.sites["cloud-1"]["res"].allocated.cpu, 0)
        self.assertAlmostEqual(m.sites["core-1"]["res"].allocated.cpu, 400)
        self.assertAlmostEqual(sum(l.allocated for l in m.topo.links.values()), 10)   # edge-A<->core-1 only
        big = m.apply({"op": "ADMIT", "service": "y", "ingress": "edge-A", "site": "cloud-1",
                       "path": m.topo.path("edge-A", "cloud-1")[0], "latency_ms": 25,
                       "demand": {"cpu": 900, "mem": 1, "bw": 1}, "tier": "cloud", **common}, 3)
        no = m.apply({"op": "MOVE", "sid": big["sid"], "site": "core-1", "path": m.topo.path("edge-A", "core-1")[0],
                      "latency_ms": 5, "tier": "core", **common}, 4)
        self.assertFalse(no["ok"])                           # does not fit: the instance stays where it was
        self.assertEqual(m.alloc[big["sid"]]["site"], "cloud-1")

    def test_dead_site_excluded_from_placement(self):
        m = self.manager()
        m.sites["core-1"] = {"res": __import__("telerm.resources", fromlist=["NodeResources"]).NodeResources(
            Resources(1000, 1000, 1000)), "status": "ALIVE"}
        self.assertIn("core-1", m.alive())
        m.dead.add("core-1")
        self.assertNotIn("core-1", m.alive())


if __name__ == "__main__":
    unittest.main()
