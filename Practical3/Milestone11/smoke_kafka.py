"""Smoke test for the real Kafka path (KafkaPythonBus). Needs a broker:

    KAFKA_BOOTSTRAP=localhost:9092 python3 smoke_kafka.py

Publishes 30 telemetry records for 3 nodes and reads them back through a consumer group.
Prints PASS/FAIL. Kept separate from the unit tests because it needs a live broker.
"""
import os
import sys
import time

from bus import TELEMETRY_TOPIC, KafkaPythonBus


def main():
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP")
    if not bootstrap:
        print("set KAFKA_BOOTSTRAP=host:port")
        return 2
    bus = KafkaPythonBus(bootstrap)
    group = f"smoke-{int(time.time())}"
    bus.create_topic(TELEMETRY_TOPIC, partitions=3)
    time.sleep(1.0)
    # the consumer must join the group before records are produced, or it will read from
    # the earliest offset anyway (auto_offset_reset=earliest), so this order is safe either way
    sent = 0
    for i in range(10):
        for n in ("edge-1", "edge-2", "core-1"):
            bus.publish(TELEMETRY_TOPIC, n, {"node": n, "cpu_bg": 0.1 * i, "cpu_used": i})
            sent += 1
    bus.flush()
    got = []
    deadline = time.time() + 30
    while len(got) < sent and time.time() < deadline:
        got.extend(bus.poll(group, TELEMETRY_TOPIC))
    bus.close()
    ok = len(got) >= sent
    print(f"sent={sent} received={len(got)} -> {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
