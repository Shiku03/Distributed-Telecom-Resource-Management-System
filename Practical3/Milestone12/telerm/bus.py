"""S12 - event bus for node telemetry (the Kafka aspect of TeleRM).

Kafka carries ONE aspect of the system: node resource telemetry. Every site publishes a record
every --telemetry-ms to topic `telecom.node.telemetry`, keyed by its site id (same key -> same
partition -> per-site order is kept). Each orchestrator replica consumes the topic with its own
consumer group (`orch-o1`, `orch-o2`, ...) so every replica sees every record; only the Raft
leader acts on it:

  * placement view  - the leader knows each site's measured load between admissions
  * failure detection - a site whose telemetry stops for `miss_k` intervals is declared failed,
                        and its service instances are re-placed (failover, telerm/manager.py)

Everything else stays where it was: control messages on RPC, the allocation table in Raft,
session state in the state store, snapshots in the DFS.

Two interchangeable back ends, chosen by the environment:

  KAFKA_BOOTSTRAP=host:9092   KafkaBus   - a real Apache Kafka broker through kafka-python
  (unset)                     LogBus     - client of `python -m telerm.bus`, a small broker with
                                           Kafka's log semantics (partitions, keys, offsets,
                                           consumer groups with committed offsets, replay by seek).
                                           Lets the whole system run with no external software.

Both expose:  await publish(topic, key, value)    await poll(topic, group, max_records) -> [records]
A record is {"topic", "partition", "offset", "key", "value", "ts"}.

Run the stand-in broker:  python -m telerm.bus --port 8040 --registry 127.0.0.1:8010
"""
import argparse
import asyncio
import json
import logging
import os
import signal
import zlib

from .naming import RegistryClient
from .protocol import STATS, call, make_server_callback, now

log = logging.getLogger("bus")

TELEMETRY_TOPIC = "telecom.node.telemetry"
PARTITIONS = 3


def partition_of(key: str, n: int = PARTITIONS) -> int:
    return zlib.crc32(key.encode()) % n


# ===================================================================== stand-in broker
class LogBroker:
    """Append-only partitioned logs with consumer-group offsets (Kafka's semantics, in memory)."""

    def __init__(self, a):
        self.a = a
        self.logs: dict[str, list[list]] = {}             # topic -> [partition -> [records]]
        self.offsets: dict[tuple, int] = {}               # (group, topic, partition) -> next offset
        self.counters = {"produced": 0, "fetched": 0}
        self.shutdown = asyncio.Event()

    def _topic(self, topic, partitions=PARTITIONS):
        if topic not in self.logs:
            self.logs[topic] = [[] for _ in range(partitions)]
        return self.logs[topic]

    async def handle(self, msg):
        t = msg.get("type")
        if t == "CREATE_TOPIC":
            self._topic(msg["topic"], int(msg.get("partitions", PARTITIONS)))
            return {"ok": True}
        if t == "PRODUCE":
            parts = self._topic(msg["topic"])
            p = partition_of(msg["key"], len(parts))
            rec = {"topic": msg["topic"], "partition": p, "offset": len(parts[p]), "key": msg["key"],
                   "value": msg["value"], "ts": now()}
            parts[p].append(rec)
            self.counters["produced"] += 1
            return {"ok": True, "partition": p, "offset": rec["offset"]}
        if t == "FETCH":                                   # fetch + auto-commit, per group
            parts = self._topic(msg["topic"])
            out, limit = [], int(msg.get("max", 500))
            for p, plog in enumerate(parts):
                k = (msg["group"], msg["topic"], p)
                start = self.offsets.get(k, len(plog) if msg.get("latest") else 0)
                batch = plog[start:start + max(0, limit - len(out))]
                out.extend(batch)
                self.offsets[k] = start + len(batch)
            self.counters["fetched"] += len(out)
            return {"ok": True, "records": out}
        if t == "SEEK":                                    # replay: move a group's offset
            for p in range(len(self._topic(msg["topic"]))):
                self.offsets[(msg["group"], msg["topic"], p)] = int(msg.get("offset", 0))
            return {"ok": True}
        if t == "STATUS":
            lag = {}
            for (g, tp, p), off in self.offsets.items():
                lag[f"{g}/{tp}/{p}"] = len(self.logs[tp][p]) - off
            return {"ok": True, "status": {"pid": os.getpid(), **self.counters, "comm": dict(STATS),
                                           "topics": {tp: [len(x) for x in parts] for tp, parts in self.logs.items()},
                                           "lag": lag}}
        if t == "SHUTDOWN":
            self.shutdown.set()
            return {"ok": True}
        return {"ok": False, "error": f"unknown message type {t}"}

    async def main(self):
        a = self.a
        server = await asyncio.start_server(make_server_callback(self.handle), a.bind, a.port)
        self._topic(TELEMETRY_TOPIC)
        reg = RegistryClient(a.registry)
        await reg.register(name="bus", kind="service", host=a.host, port=a.port, location=a.location)
        log.info("log broker pid %d on %s:%d", os.getpid(), a.bind, a.port)

        async def beat():
            while not self.shutdown.is_set():
                await asyncio.sleep(1.0)
                await reg.heartbeat()
        task = asyncio.create_task(beat())
        await self.shutdown.wait()
        task.cancel()
        server.close()


# ===================================================================== clients
class LogBus:
    """Client of the stand-in broker, found by name in the registry."""
    backend = "logbus"

    def __init__(self, registry: RegistryClient):
        self.reg = registry

    async def publish(self, topic, key, value):
        return await self.reg.call_service("bus", {"type": "PRODUCE", "topic": topic, "key": key, "value": value},
                                           timeout=1.0)

    async def poll(self, topic, group, max_records=500, latest=True):
        r = await self.reg.call_service("bus", {"type": "FETCH", "topic": topic, "group": group,
                                                "max": max_records, "latest": latest}, timeout=1.0)
        return r.get("records", [])

    async def close(self):
        pass


class KafkaBus:
    """A real Kafka broker through kafka-python (blocking client, run in a thread)."""
    backend = "kafka"

    def __init__(self, bootstrap: str):
        from kafka import KafkaConsumer, KafkaProducer   # imported only when Kafka is used
        self.bootstrap = bootstrap
        self._Consumer = KafkaConsumer
        from kafka.serializer import Deserializer, Serializer

        class _Key(Serializer, Deserializer):
            def serialize(self, topic, k):
                return k.encode()

            def deserialize(self, topic, b):
                return b.decode() if b else None

        class _Json(Serializer, Deserializer):
            def serialize(self, topic, v):
                return json.dumps(v).encode()

            def deserialize(self, topic, b):
                return json.loads(b.decode())
        self._key, self._json = _Key(), _Json()
        self.producer = KafkaProducer(bootstrap_servers=bootstrap, acks=1, linger_ms=0,
                                      key_serializer=self._key, value_serializer=self._json)
        self.consumers: dict = {}

    @staticmethod
    def ensure_topic(bootstrap, topic=TELEMETRY_TOPIC, partitions=PARTITIONS):
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        adm = KafkaAdminClient(bootstrap_servers=bootstrap)
        try:
            adm.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
        finally:
            adm.close()

    async def publish(self, topic, key, value):
        fut = self.producer.send(topic, key=key, value=value)
        md = await asyncio.to_thread(fut.get, 5)
        return {"ok": True, "partition": md.partition, "offset": md.offset}

    def _consumer(self, topic, group, latest):
        c = self.consumers.get((topic, group))
        if c is None:
            c = self._Consumer(topic, bootstrap_servers=self.bootstrap, group_id=group,
                               auto_offset_reset="latest" if latest else "earliest", enable_auto_commit=True,
                               value_deserializer=self._json, key_deserializer=self._key,
                               fetch_max_wait_ms=50)       # telemetry is a control loop: deliver at once
            self.consumers[(topic, group)] = c
        return c

    async def poll(self, topic, group, max_records=500, latest=True):
        c = self._consumer(topic, group, latest)
        batches = await asyncio.to_thread(c.poll, 100, max_records)
        out = []
        for tp, recs in batches.items():
            for r in recs:
                out.append({"topic": r.topic, "partition": r.partition, "offset": r.offset, "key": r.key,
                            "value": r.value, "ts": r.timestamp / 1000.0})
        return out

    async def close(self):
        await asyncio.to_thread(self.producer.flush, 2)
        for c in self.consumers.values():
            c.close()


def make_bus(registry: RegistryClient):
    """KafkaBus if KAFKA_BOOTSTRAP is set, otherwise the stand-in LogBus."""
    boot = os.environ.get("KAFKA_BOOTSTRAP")
    if boot:
        return KafkaBus(boot)
    return LogBus(registry)


async def connect_bus(registry: RegistryClient, stop: asyncio.Event, retry_s: float = 1.0):
    """make_bus, retried until the broker answers (Kafka may still be starting)."""
    while not stop.is_set():
        try:
            return await asyncio.to_thread(make_bus, registry)
        except Exception as exc:
            log.warning("event bus not reachable yet (%r), retrying", exc)
            await asyncio.sleep(retry_s)
    return None


def main(argv=None):
    ap = argparse.ArgumentParser(description="TeleRM stand-in event broker (Kafka log semantics)")
    ap.add_argument("--port", type=int, default=8040)
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--registry", default="127.0.0.1:8010")
    ap.add_argument("--location", default="core-1")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [bus] %(name)s: %(message)s")
    b = LogBroker(a)
    try:
        signal.signal(signal.SIGTERM, lambda *_: b.shutdown.set())
    except (ValueError, AttributeError):
        pass
    asyncio.run(b.main())


if __name__ == "__main__":
    main()
