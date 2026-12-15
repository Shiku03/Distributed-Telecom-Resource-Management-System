"""Kafka integration for the Theme 3 telemetry pipeline.

Interface used by the system: create_topic / publish / poll / lag.

  InMemoryBus    Stand-in with Kafka's log semantics: partitioned append-only logs,
                 keyed partitioning, committed offsets per (group, topic, partition),
                 replay via seek. Used by the simulation and by the tests, because no
                 Kafka broker can be started in the environment this was built in.

  KafkaPythonBus Same interface on top of kafka-python against a real broker. Enabled
                 by setting KAFKA_BOOTSTRAP=host:port. Not exercised here (no broker was
                 reachable). docker-compose.yml starts a single-node broker.

Only one aspect of the system uses Kafka: node resource telemetry (topic
TELEMETRY_TOPIC). The allocator consumes it to keep its view of background load.
"""
import json
import os
import threading
import time
import zlib

TELEMETRY_TOPIC = "telecom.node.telemetry"


class InMemoryBus:
    backend = "in-memory (Kafka-semantics stand-in)"

    def __init__(self):
        self._topics = {}
        self._offsets = {}
        self._lock = threading.Lock()
        self.published = 0
        self.consumed = 0

    def create_topic(self, name, partitions=3):
        with self._lock:
            self._topics.setdefault(name, [[] for _ in range(partitions)])

    def publish(self, topic, key, value, ts=None):
        with self._lock:
            parts = self._topics[topic]
            p = zlib.crc32(str(key).encode()) % len(parts)   # same key -> same partition
            log = parts[p]
            log.append((key, value, time.monotonic() if ts is None else ts))
            self.published += 1
            return p, len(log) - 1

    def poll(self, group, topic, max_records=1000):
        out = []
        with self._lock:
            for p, log in enumerate(self._topics[topic]):
                room = max_records - len(out)
                if room <= 0:
                    break
                k = (group, topic, p)
                off = self._offsets.get(k, 0)
                take = log[off: off + room]
                for i, (key, value, ts) in enumerate(take):
                    out.append({"partition": p, "offset": off + i,
                                "key": key, "value": value, "ts": ts})
                self._offsets[k] = off + len(take)          # auto-commit on poll
            self.consumed += len(out)
        return out

    def seek(self, group, topic, partition, offset):
        with self._lock:
            self._offsets[(group, topic, partition)] = offset

    def lag(self, group, topic):
        with self._lock:
            return sum(len(log) - self._offsets.get((group, topic, p), 0)
                       for p, log in enumerate(self._topics[topic]))

    def flush(self):
        pass

    def close(self):
        pass


class KafkaPythonBus:
    backend = "kafka-python -> Kafka broker"

    def __init__(self, bootstrap):
        from kafka import KafkaProducer  # imported lazily: only needed for a real broker
        self._bootstrap = bootstrap
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            linger_ms=5,
            retries=3,
            key_serializer=lambda k: str(k).encode(),
            value_serializer=lambda v: json.dumps(v).encode(),
        )
        self._consumers = {}

    def create_topic(self, name, partitions=3):
        from kafka.admin import KafkaAdminClient, NewTopic
        admin = KafkaAdminClient(bootstrap_servers=self._bootstrap)
        try:
            admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
        except Exception as exc:  # topic may already exist
            print(f"create_topic({name}): {exc}")
        finally:
            admin.close()

    def publish(self, topic, key, value, ts=None):
        return self._producer.send(topic, key=key, value=value)

    def flush(self):
        self._producer.flush()

    def poll(self, group, topic, max_records=1000):
        from kafka import KafkaConsumer
        c = self._consumers.get((group, topic))
        if c is None:
            c = KafkaConsumer(
                topic,
                bootstrap_servers=self._bootstrap,
                group_id=group,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                key_deserializer=lambda b: b.decode() if b else None,
                value_deserializer=lambda b: json.loads(b.decode()),
            )
            self._consumers[(group, topic)] = c
        batches = c.poll(timeout_ms=100, max_records=max_records)
        out = []
        for _tp, msgs in batches.items():
            for m in msgs:
                out.append({"partition": m.partition, "offset": m.offset, "key": m.key,
                            "value": m.value, "ts": time.monotonic()})
        return out

    def lag(self, group, topic):
        raise NotImplementedError("use kafka-consumer-groups.sh for lag on a real broker")

    def close(self):
        self._producer.close()
        for c in self._consumers.values():
            c.close()


def make_bus():
    """KafkaPythonBus when KAFKA_BOOTSTRAP is set, otherwise the in-memory stand-in."""
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    return KafkaPythonBus(bootstrap) if bootstrap else InMemoryBus()
