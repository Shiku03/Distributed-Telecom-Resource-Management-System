# Theme 3 – Distributed Telecom Resource Management System
### ICS 2403 · Milestones 11 (RPC and distributed shared memory) and 12 (distributed file system and telecom capstone)

A resource manager that allocates CPU, memory, bandwidth and network resources to
telecom sessions across edge, core and cloud nodes. Node telemetry flows through Kafka.

## Requirements

- Python 3.11+ (developed on 3.13). Standard library only for everything except the Kafka path.
- Optional, for a real broker: `pip install kafka-python` and Docker for `docker-compose.yml`.

## Reproduce everything

```bash
cd theme3
python3 -m unittest discover -s tests -v                 # 17 tests, ~10 s
python3 rm_experiments.py --seeds 10 --out results       # capstone sweeps, ~10 min
python3 bench_m11.py --out results --reps 5              # M11: RPC vs REST, cache, consistency
python3 bench_m12.py --out results --reps 3              # M12: DFS throughput and availability
python3 live_demo.py --out results --duration 30         # integrated run with injected failures
```

Each command writes its tables to `results/` (`*.md`) and raw data to `results/*.json`.

## Layout

| File | Milestone | What it is |
|---|---|---|
| `rpc.py` | M11 | RPC over length-prefixed JSON on TCP, with timeouts and retry; REST over HTTP/1.1 for comparison |
| `dsm.py` | M11 | Distributed shared state: versioned store, compare-and-set with request ids, version-validated cache |
| `dfs.py` | M12 | Distributed file system: NameNode (metadata, heartbeats, re-replication), DataNodes, client with read failover |
| `bus.py` | Kafka | Telemetry bus: `InMemoryBus` (Kafka semantics, used for tests and simulation) and `KafkaPythonBus` (real broker) |
| `rm_sim.py` | Capstone | Discrete-event model of the resource manager: three policies on common random numbers |
| `rm_experiments.py` | Capstone | One-factor-at-a-time sweeps over the spec's factors, paired differences, staleness ablation |
| `live_demo.py` | M11+M12 | Integrated run on real sockets: node agents, state store, DFS, telemetry, two injected failures |
| `bench_m11.py` / `bench_m12.py` | M11 / M12 | Micro-benchmarks on localhost |
| `tests/` | – | Unit tests for every component and sanity tests for the model |
| `smoke_kafka.py` | Kafka | Smoke test for a real broker (needs `KAFKA_BOOTSTRAP`) |
| `docker-compose.yml` | Kafka | Single-node Kafka 3.9 in KRaft mode |

## Kafka: what it does and how it was verified

Kafka carries **one aspect** of the system: node resource telemetry. Each node publishes
`{cpu_bg, bw_bg}` every 0.5 s to topic `telecom.node.telemetry`, keyed by node id. The allocator
consumes the topic (group `allocator`) and uses the values to see background load it
cannot observe directly. A node whose telemetry stops for 3 intervals is treated as failed.

| Check | Status |
|---|---|
| Producer/consumer semantics (partitions, keys, offsets, groups, replay) | Tested against `InMemoryBus` (`tests/test_components.py`) |
| Telemetry path inside the simulation and the live demo | Exercised (`rm_sim.py`, `live_demo.py`) |
| `KafkaPythonBus` against a real broker | **Not run.** No broker could be installed in the environment this was built in (Maven Central, Apache downloads and Docker were unreachable). Run `docker compose up -d` then `KAFKA_BOOTSTRAP=localhost:9092 python3 smoke_kafka.py` and `KAFKA_BOOTSTRAP=localhost:9092 python3 live_demo.py`. |

Simulated Kafka latency is the allocator's poll cadence only (0.1 s); broker and network latency
are not modelled. Replace that assumption with measured broker latency once the smoke test has run.

## Scope and honesty notes

- The capstone sweeps use a **model**: accelerated fault rates, a generic workload, and assumed
  node capacities. They compare policies; they do not predict production numbers.
- The M11/M12 micro-benchmarks and the live demo run on **localhost** on one machine. Latencies
  and throughputs describe that host, not a telecom network.
- Chunks in the DFS are kept in memory on the DataNodes.
- RPC retries are at-least-once. The state store makes state writes idempotent with request ids;
  the telemetry and file operations do not need that.
