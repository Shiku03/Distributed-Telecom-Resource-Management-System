# ICS 2403 – Distributed Computing & Applications
## Theme 3 – Distributed Telecom Resource Management System
### Milestone 11 (RPC and Distributed Shared Memory) and Milestone 12 (Distributed File System and Telecom Capstone)

**Kafka integration:** one aspect (node resource telemetry) runs on Kafka. The real broker path is written but was **not executed** (see §8).

**Code and data:** `theme3/` (see `README.md` for the file map and the reproduction commands).

---

## 1. Introduction and scope

Theme 3 asks for a system that dynamically allocates CPU, memory, bandwidth and network resources across telecom nodes. This report covers the Milestone 11 and Milestone 12 work and the telecom capstone built on it.

What this build contains:

| Part | Content |
|---|---|
| Node tiers | Edge (4 × 8 cores), core (2 × 32), cloud (1 × 64), scaled by a node-count multiplier |
| Allocation | Latency-aware placement, best fit within the lowest tier that fits, failover, rebalancing with migration cost |
| M11 | RPC over TCP; REST for comparison; distributed shared state with compare-and-set; version-validated cache |
| M12 | Distributed file system: NameNode, DataNodes, replication, read failover, re-replication |
| Kafka | Telemetry topic that feeds the allocator's view of background load and drives failure detection |
| Evaluation | Unit tests, a discrete-event capstone model, an integrated live run with two injected failures, and micro-benchmarks |

**Important scope note.** The earlier weeks (Milestones 1–10 for Theme 3) are not in this environment, so this system is built from scratch to the extent the milestones require. Required components the spec lists that this build does **not** integrate are listed in §9.4 as gaps. The Week 7–8 work in `ics2403_w7_w8/` is a different, unthemed session-routing model and is not part of Theme 3.

---

## 2. System design

### 2.1 Architecture

```
 Users → Edge nodes (rtt 1 ms) → Core nodes (rtt 5 ms) → Cloud node (rtt 20 ms)
              │                          │
              │   telemetry (Kafka topic: telecom.node.telemetry, key = node id)
              ▼                          ▼
        Allocator ──reserve/release (RPC)──► Node agents
              │
              ├── session ledger  ─► Distributed state store (DSM, compare-and-set)
              └── allocation snapshots ─► DFS (NameNode + 3 DataNodes, R = 2)
```

Critical sessions need 10 ms access latency (edge or core); normal sessions need 50 ms.

### 2.2 Components and milestone mapping

| Spec requirement | Where it lives |
|---|---|
| RPC, client/server messaging, gRPC/REST where appropriate | `rpc.py` (RPC; REST for comparison). gRPC was not used. |
| Distributed shared memory or equivalent state abstraction | `dsm.py` (versioned store, compare-and-set, request ids, cache) |
| Distributed file system | `dfs.py` |
| Replication, failover, recovery | `dfs.py` (replication, read failover, re-replication); `rm_sim.py` and `live_demo.py` (session failover) |
| Kafka (chosen aspect) | `bus.py`: telemetry topic; consumer group `allocator` |

---

## 3. Milestone 11 – RPC and distributed shared memory

### 3.1 Hypothesis
1. A custom length-prefixed RPC has lower per-call latency and higher throughput than HTTP/REST for small messages.
2. Naive read-modify-write on shared state loses updates under concurrency; compare-and-set with request ids loses none, at a measurable RPC cost.
3. A version-validated cache reduces the cost of reading large, rarely changing values.

### 3.2 Experimental design
- **Transport:** 256-byte echo; 2,000 sequential calls for latency; 8 concurrent clients × 1,500 calls for throughput; 5 repetitions; 95% t-intervals.
- **Cache:** 64 KB value; 500 reads per repetition; 5 repetitions.
- **Consistency:** 8 clients × 200 increments on one counter (expected 1,600); 5 repetitions. Modes: naive and compare-and-set.

### 3.3 Implementation
- `RPCServer` / `RPCClient`: 4-byte length prefix, JSON body, `TCP_NODELAY`, per-call timeout, one reconnect-and-retry (at-least-once).
- `StateStore.put_cas(key, value, expect_version, req_id)`: writes only if the version matches. The server remembers the result for each `(key, req_id)`, so a retried request whose reply was lost returns the first result rather than applying twice.
- `DSMClient.cached_get`: one version RPC per read; full read only on a version change.

### 3.4 Measurements

| Transport | Mean latency (ms) | p50 | p95 | p99 | Throughput, 8 clients (calls/s) |
|---|---|---|---|---|---|
| Custom RPC | 0.091 ± 0.016 | 0.083 | 0.130 | 0.180 | 5,858 ± 377 |
| REST (HTTP/1.1 keep-alive) | 0.294 ± 0.043 | 0.275 | 0.405 | 0.570 | 2,651 ± 189 |

| Read path (64 KB value) | Mean latency (ms) | Cache hit rate |
|---|---|---|
| Plain get | 0.376 ± 0.074 | – |
| Version-validated cache | 0.082 ± 0.014 | 99.8% |

| Write mode | Expected | Final value | Lost updates | RPC calls per increment |
|---|---|---|---|---|
| Naive read-modify-write | 1,600 | 340 | **1,260 ± 16 (79%)** | 2.00 |
| Compare-and-set with request ids | 1,600 | 1,600 | **0** | 7.25 ± 0.17 |

### 3.5 Analysis
- **Hypothesis 1 – supported.** RPC latency is about 3× lower than REST and throughput about 2.2× higher on this host. Part of the gap is HTTP header parsing. The comparison is for small messages on localhost; it does not show how the two behave over a real network.
- **Hypothesis 2 – supported, strongly.** Naive updates lost 79% of increments. Compare-and-set lost none, at 3.6× the RPC calls per increment because of retries under contention. This is the consistency-versus-overhead trade-off that Milestone 11 asks students to evaluate.
- **Hypothesis 3 – supported.** The cache answers a read in 0.082 ms against 0.376 ms for a full read. The version check is much smaller than the value.

### 3.6 Conclusion (M11)
The custom RPC is the right transport for the internal control traffic (reserve, release, held). REST is kept for external and management interfaces where tooling matters more than latency. The state store needs compare-and-set with request ids; a naive write path would silently corrupt quota and ledger counts under concurrency.

---

## 4. Milestone 12 – Distributed file system and telecom capstone

### 4.1 Distributed file system: availability experiment

**Hypothesis.** Availability of stored data under DataNode crashes depends on the replication factor R. Replication can be restored after a single crash only if enough live DataNodes remain.

**Design.** Three DataNodes, 2 MB file (32 chunks of 64 KB), R ∈ {1, 2, 3}. Crash one DataNode, or two simultaneously. Measure readable fraction immediately after the crash (before the NameNode notices), time to dead-node detection, and whether replication is restored. 3 repetitions.

**Implementation.** `NameNode` tracks heartbeats (dead after 3 s without one), places replicas on the least-used live DataNodes, and runs a repair loop that copies under-replicated chunks from a surviving replica. `DFSClient.read` tries live replicas first and fails over on error. A failed write aborts its allocated chunks, so no orphan records remain.

| R | DataNodes crashed | Readable immediately | Detection (s) | Replication restored | Readable after repair |
|---|---|---|---|---|---|
| 1 | 1 of 3 | 65.6% | 2.42 | 0/3 | 65.6% |
| 1 | 2 of 3 | 31.2% | 2.92 | 0/3 | 31.2% |
| 2 | 1 of 3 | **100%** | 2.43 | **3/3** | **100%** |
| 2 | 2 of 3 | 65.6% | 2.93 | 0/3 | 65.6% |
| 3 | 1 of 3 | 100% | 2.43 | 0/3 | 100% |
| 3 | 2 of 3 | 100% | 2.94 | 0/3 | 100% |

**Throughput** (3 DataNodes, R = 2, localhost, 3 repetitions): write 40.9 ± 2.9 MB/s and read 77.9 ± 31.7 MB/s at 1 MB; write 40.0 ± 6.8 and read 73.5 ± 29.0 MB/s at 4 MB. Throughput is limited by the JSON/base64 transport and the in-memory DataNodes, not by disks.

**Analysis.** The hypothesis holds. R = 2 survives one crash with full availability and full repair, which is the expected minimum. Two simultaneous crashes with R = 2 lose a third of the data permanently, because there is no third live DataNode to repair onto. R = 3 with one crash keeps every chunk readable but cannot restore full replication with only two survivors. This is the expected behaviour, and it means the replication factor must be chosen against the number of DataNodes expected to fail together.

### 4.2 Capstone: baseline versus proposed (simulation)

**Hypothesis.** Compared with a static baseline, an allocator that (a) uses a Kafka-fed view, (b) places edge-first with best fit, (c) fails sessions over from silent nodes, and (d) rebalances overloaded nodes, reduces QoS violations and session loss while raising acceptance. Its benefit does not hold at all loads and not for every factor.

**Independent variables.** Policy (baseline, Kafka view only, proposed), and one factor at a time: users (request rate), node count k, CPU, memory, bandwidth, network load, failure rate (MTBF), data volume. Default: 180 users, k = 1.

**Dependent variables.** Acceptance; QoS violation (overloaded session-seconds + outage session-seconds + migration session-seconds, as a share of active session-seconds); sessions lost; mean recovery time; migrations; load imbalance (std of CPU utilisation across up nodes); control messages per second.

**Controlled variables.** Tier capacities, session demand (CPU 0.5–2, memory 0.5–2 GB, bandwidth 20–150 Mbps, hold ~120 s, 40% latency-critical), background load bursts every 1–5 s, heartbeat and poll intervals, 3,600 s horizon, 300 s warm-up for arrivals, 10 seeds with common random numbers across policies.

**Implementation.** `rm_sim.py` is a discrete-event model. Telemetry is published to and consumed from `bus.InMemoryBus`. Node failures are exponential with a 60 s mean repair. The allocator places from its view; the true capacity check happens at commit, and a stale view that causes an overload is counted as a conflict and rejected.

#### Default configuration (10 seeds, 95% CI)

| Metric | Baseline | Kafka view only | Proposed |
|---|---|---|---|
| Acceptance | 84.5 ± 1.4% | 91.8 ± 1.1% | **95.3 ± 0.8%** |
| QoS violation (% of session-s) | 35.7 ± 2.2% | 38.5 ± 2.7% | **13.3 ± 2.5%** |
| Overloaded session-s | 28.8 ± 0.7% | 31.5 ± 1.0% | 10.8 ± 1.7% |
| Sessions lost | 119.6 ± 24.9 | 131.5 ± 29.2 | **37.7 ± 21.1** |
| Mean recovery time (s) | n/a | n/a | 1.40 ± 0.20 |
| Migrations per run | 0 | 0 | 1,001 ± 52 |
| Load imbalance | 0.286 ± 0.006 | 0.275 ± 0.008 | **0.177 ± 0.003** |
| Control messages per second | 7.0 | 27.1 | 27.1 |

Paired difference, proposed − baseline (same seeds): QoS **−22.4 ± 1.4 pp**, acceptance **+10.8 ± 1.1 pp**, sessions lost **−81.9 ± 17.4**.

#### Factor sweeps (paired difference, proposed − baseline)

| Factor | Level | Δ QoS (pp) | Δ acceptance (pp) | Δ sessions lost |
|---|---|---|---|---|
| Users (request rate) | 90 | −24.8 ± 2.0 | +7.1 | −52.8 |
| | 180 (default) | −22.4 ± 1.4 | +10.8 | −81.9 |
| | 360 | +0.1 ± 1.2 | +3.8 | −55.2 |
| | 720 | **+3.0 ± 0.5** | +1.2 | −22.2 |
| CPU | 0.75× | −12.8 ± 1.0 | +10.2 | −47.0 |
| | 1.5× | −26.2 ± 1.5 | +8.9 | −112.3 |
| Memory | 0.25× | −4.2 ± 0.7 | +3.0 | −52.2 |
| | 0.5× | −18.1 ± 1.4 | +9.8 | −77.6 |
| Bandwidth | 0.25× | −15.6 ± 1.2 | +11.2 | −57.9 |
| | 0.5× | −20.8 ± 1.5 | +10.8 | −74.5 |
| Network load (bg bandwidth, max) | 0.1 / 0.3 / 0.5 | −22.1 / −22.4 / −22.7 | +10.5 / +10.8 / +10.9 | −85 / −82 / −83 |
| Failure rate (MTBF) | 7,200 s | −19.7 ± 1.4 | +11.0 | −22.0 |
| | 600 s | **−28.8 ± 1.9** | +9.2 | **−203.0 ± 24.2** |
| Data volume (session state) | 1,000 MB | −18.6 ± 1.4 | +10.8 | −81.9 |
| Node count k | 2 / 3 / 4 | −26.8 / −27.1 / −28.4 | +10.5 / +11.3 / +11.4 | −103 / −103 / −100 |

Full tables for all three policies at every level are in `results/rm_tables.md`.

#### Staleness ablation (feed interval)

| Policy | Interval (s) | QoS violation | Control msgs/s | Acceptance |
|---|---|---|---|---|
| Baseline (RPC poll) | 0.5 | 38.6 ± 2.3% | 28.0 | 92.0 ± 0.9% |
| Baseline (RPC poll) | 2 | 35.7 ± 2.2% | 7.0 | 84.5 ± 1.4% |
| Baseline (RPC poll) | 10 | 27.1 ± 1.6% | 1.4 | 66.7 ± 1.2% |
| Kafka view only | 0.5 | 38.5 ± 2.7% | 27.1 | 91.8 ± 1.1% |
| Kafka view only | 5 | 31.0 ± 2.0% | 2.7 | 74.1 ± 1.4% |
| Proposed (Kafka) | 0.25 | 13.9 ± 2.5% | 54.3 | 96.4 ± 0.9% |
| Proposed (Kafka) | 0.5 | 13.3 ± 2.5% | 27.1 | 95.3 ± 0.8% |
| Proposed (Kafka) | 2 | 10.8 ± 2.1% | 6.8 | 88.3 ± 1.0% |
| Proposed (Kafka) | 5 | 8.8 ± 1.9% | 2.7 | 78.7 ± 1.0% |

**Caution on this table.** The interval changes the failure-detection window as well as the freshness of the view (window = 3 × interval). The falling QoS at longer intervals comes partly from admitting fewer sessions: acceptance drops from 95% to 79%, and QoS is a share of active session-seconds. Read it as a trade-off, not as "longer is better".

### 4.3 Analysis (capstone)

- **The proposed design wins at the default load, mostly through failover and placement.** QoS violation falls from 36% to 13%, and sessions lost fall by about two thirds. Failover accounts for most of the loss reduction. Recovery takes 1.4 s, which is set by the detection window.
- **The Kafka view alone does not help.** The Kafka-view-only policy is slightly worse than the baseline on QoS (38.5% vs 35.7%) and admits more sessions (91.8% vs 84.5%). A fresher view removes the stale-capacity conflicts, so the allocator accepts sessions it previously rejected by accident, and the extra load overloads nodes. The benefit appears only when the view is combined with placement, failover and rebalancing. This is a result about the design, not a defect.
- **The benefit is largest where the system is loaded but not saturated.** At 720 users every policy is saturated, and the proposed policy is 3 pp worse on QoS than the baseline. With every node full there is little room to rebalance, so the advantage disappears. I did not isolate the cause further. Gains are smallest at low memory and bandwidth, where capacity limits admission before overload can occur.
- **Data volume shifts the trade-off.** At 1,000 MB of state per session, each migration takes 10 s. The proposed policy's QoS advantage shrinks from −22 pp to −19 pp. Rebalancing should be gated by data volume in a production system.
- **Network load barely matters here.** Background bandwidth never binds, because the bandwidth demand range leaves headroom on 1 Gbps edge links. A real access network with contention would show a stronger effect. This is a limitation of the model, not a finding.
- **Node count adds little.** Adding nodes improves the proposed policy slightly (QoS −22 → −28 pp) but leaves the baseline almost unchanged (~36–39%), because the baseline's problem is stale information, not capacity.

### 4.4 Conclusion (capstone)
Under this model the full proposed design is the best of the three policies across most of the factor range. Its advantage comes from failover and edge-aware placement working on a fresh view, not from Kafka alone. Its costs are migration overhead when data volume is large and no benefit once the system saturates.

---

## 5. Integrated live run (real sockets, injected failures)

**Experiment.** Node agents (RPC), the state store, the DFS (NameNode + 3 DataNodes, R = 2), and telemetry on the Kafka-semantics bus, all running on 127.0.0.1 for 30 s. Injected: crash of node `edge-1` at 8 s; restart at 14 s; crash of DataNode `dn1` at 16 s. Read-back of all snapshots at 18 s; reconciliation at 30 s.

| Result | Value |
|---|---|
| Sessions placed / rejected / ended | 50 / 0 / 39 (11 active at end) |
| Node crash detected after | 1.05 s (telemetry missing for > 1.5 s window) |
| Sessions on crashed node | 7 re-placed, **0 lost** |
| Node ledger vs held reservations | **0 mismatches** |
| State store vs allocator ledger | **0 mismatches** |
| DFS snapshots written | 8 ok, 1 failed (during the 3 s window before the NameNode noticed the dead DataNode) |
| Snapshot read-back after DataNode crash | **5 / 5 read and verified**, 2 replica failovers |
| Under-replicated chunks after repair | 0 (6 repairs) |
| Telemetry published / consumed | 177 / 168 (remaining records unread at shutdown) |

**Analysis.** The live run exercises every mechanism the capstone model assumes: detection from missing telemetry, failover, reconciliation of ledger and node state, and storage failover with repair. The failed snapshot write is the expected cost of the detection window and is reported rather than hidden.

---

## 6. Failure-driven engineering log (mandatory)

### Milestone 11

| Question | Response |
|---|---|
| What changed? | RPC layer (framing, timeouts, retry), REST comparison, distributed state store with compare-and-set and request ids, version-validated cache. |
| What failed? | (1) REST took ~44 ms per call, so the first benchmark run appeared hung; at that rate the full benchmark would have taken about half an hour, and it was stopped. (2) Naive updates lost 79% of increments (expected, but needed to be shown). (3) Retries are at-least-once: a retried compare-and-set whose reply was lost could apply twice. |
| Why did it fail? | (1) The REST handler wrote headers and body as separate small TCP segments. Nagle's algorithm waited for an acknowledgement that delayed-ACK held back. (2) Read and write are separate RPCs with no version check. (3) RPC retries resend a request whose first attempt may have been applied. |
| How was it fixed? | (1) `disable_nagle_algorithm = True` on the REST handler; REST latency fell from 44 ms to 0.29 ms, and the RPC number is unchanged. (2) Compare-and-set on the version, with retry. (3) Each write carries a request id; the server returns the first result for a repeated id. Unit-tested. Not triggered under load in these runs. |
| What alternative was considered? | gRPC for the transport. PyPI was reachable, but gRPC was not added, so the spec's "gRPC/REST where appropriate" is met with a custom RPC plus REST. Pessimistic locking was considered for the store and rejected in favour of compare-and-set, which avoids holding a lock across an RPC. |
| What was learned? | Benchmark the transports on the same payload and check for protocol-level artefacts (Nagle, delayed ACK) before trusting a comparison. Consistency mechanisms cost RPCs, and the cost must be measured against the lost-update rate. |

### Milestone 12 and capstone (includes Kafka)

| Question | Response |
|---|---|
| What changed? | DFS (NameNode, DataNodes, replication, failover, re-replication, abort); Kafka telemetry feeding the allocator's view; the reconcile loop; the capstone simulation and sweeps; the integrated live run. |
| What failed? | (1) **Startup false failure:** the telemetry topic was created after the agents started publishing, so all three nodes were declared dead at startup. Four sessions were moved and two lost for no real reason. (2) **Leaked reservations:** after a false failover, the original node kept its reservations, and nothing released them. (3) **Permanent under-replication:** a failed snapshot write left a chunk record whose replicas could never be repaired. The `abort` cleanup then failed silently because I had not registered the method in the handler table. (4) **Weak read-back:** the first read check covered one small file, so it exercised no failover. (5) **Dead factors:** memory and bandwidth never bound under the first demand model, so their sweep rows were identical. (6) **Baseline bug:** the baseline published telemetry, which inflated its control-message count. (7) **Test bug:** a determinism test failed on NaN ≠ NaN. (8) **Kafka-view regression:** the Kafka view alone was slightly worse on QoS than the baseline. |
| Why did it fail? | (1) Ordering: publishers started before the topic existed. (2) Missing anti-entropy: nothing compared what a node holds with what the ledger says. (3) Cleanup on the error path was not tested. (4) I designed the check around what was convenient. (5) The demand distribution left CPU as the only binding resource. (6) The telemetry branch ran for every policy. (7) NaN is not equal to itself. (8) A fresher view admits more sessions, and nothing downstream reacts to the extra load. |
| How was it fixed? | (1) Topic created before any agent starts. (2) `reconcile()` every 2 s releases any reservation the ledger does not know about (unit-tested directly, since the live run did not trigger it). (3) `abort` registered and exercised; the snapshot run ended with 0 under-replicated chunks. (4) Read-back covers every committed snapshot; 5/5 verified with 2 failovers. (5) Bandwidth demand widened to 20–150 Mbps and memory and bandwidth levels set to 0.25–1.0×; memory and bandwidth now change acceptance and QoS, and the sweeps were re-run. (6) Telemetry runs only for the Kafka-based policies. (7) The test compares NaN explicitly. (8) Not fixed: this is a finding. Rebalancing and placement are needed alongside the view, and the report says so. |
| What alternative was considered? | A real Kafka broker for the simulation. Not possible here (Maven Central, Apache downloads and Docker unreachable), so the simulation uses an in-memory stand-in with Kafka's log semantics and the real client is kept behind the same interface. Also considered: a long-interval telemetry feed to cut message traffic. It cut traffic but also cut admission, which made its QoS look better for the wrong reason (§4.2 caution). |
| What was learned? | (1) Startup ordering is a correctness issue in distributed systems, not a detail. (2) Any system with failover needs reconciliation, or it leaks capacity. (3) An error-path cleanup you have not exercised is a bug you have not found yet. (4) QoS as a share of active session-seconds rewards rejecting load, so it must always be shown with acceptance. (5) Check which resource binds before trusting a sweep. (6) A fresher view is necessary but not sufficient: the gain comes from acting on it. |

---

## 7. Kafka integration

| Aspect | Decision |
|---|---|
| Aspect chosen | Node resource telemetry |
| Topic | `telecom.node.telemetry`, 3 partitions, keyed by node id (same node → same partition, so per-node order is kept) |
| Producer | Each node agent, every 0.5 s, value `{node, cpu_bg, cpu_used}` (`live_demo.py`) or `{node, cpu_bg, bw_bg}` (`rm_sim.py`) |
| Consumer | Allocator, consumer group `allocator`, polled every 0.1 s |
| Use | Background-load view for placement; liveness for failure detection (no telemetry for 3 intervals → failover) |
| Not used for | Session state (in the DSM), snapshots (in the DFS), control RPCs (in RPC) |
| Client | `kafka-python` 3.0.13 (`KafkaPythonBus`), selected with `KAFKA_BOOTSTRAP=host:port` |
| Broker | `docker-compose.yml`: `apache/kafka:3.9.0` single node, KRaft |
| Stand-in | `InMemoryBus`: same partitioning, offsets, groups and seek semantics. Used in the simulation, the live run and the tests |

**Verification status.**
- Tested: partitioning, per-key order, group independence, replay by seek, lag (`tests/test_components.py`).
- Exercised: the telemetry path in the simulation (49k messages per run) and the live run (177 published).
- Compiled but **not executed** against a broker: `KafkaPythonBus`, `smoke_kafka.py`, `docker-compose.yml`.

**Measured cost.** 27 control messages per second per run for 7 nodes at 0.5 s (about 14 published and 14 consumed). The baseline's RPC polling at 2 s costs 7 per second.

**Not modelled.** Broker and network latency beyond the 0.1 s consumer cadence. Replace that assumption once the smoke test has been run against a real broker.

---

## 8. Reproducibility record

| Item | Value |
|---|---|
| Hardware | 2 vCPU, Intel Xeon @ 2.10 GHz, 7.8 GiB RAM |
| OS | Linux 6.18 (exact string in `results/*.json`, `meta.platform`) |
| Language | Python 3.13.18; standard library only, plus `kafka-python` 3.0.13 for the Kafka path |
| Seeds | Simulation: 1–10 (common random numbers across policies). Benchmarks: 5 repetitions (M11), 3 (M12). Live run: fixed workload seed 42, node agents seeded by name. |
| Commands | `python3 -m unittest discover -s tests`; `python3 rm_experiments.py --seeds 10`; `python3 bench_m11.py --reps 5`; `python3 bench_m12.py --reps 3`; `python3 live_demo.py --duration 30` |
| Runtime | Unit tests ~10 s; sweeps ~10 min; M11 bench ~1 min; M12 bench ~5 min; live run ~35 s |
| Parameters | `rm_sim.Cfg` (default) and `results/rm_sweeps.json` (`meta.default_cfg`); tier table `rm_sim.TIERS` |
| Known non-determinism | The benchmarks and the live run use wall-clock time and threads, so their numbers vary between runs; the CIs in §3–§5 reflect that. The simulation is deterministic per seed (tested). |

**Kafka reproduction.** On a machine with Docker:
```
docker compose up -d
pip install kafka-python
KAFKA_BOOTSTRAP=localhost:9092 python3 smoke_kafka.py
KAFKA_BOOTSTRAP=localhost:9092 python3 live_demo.py --out results_kafka
```

---

## 9. Limitations

### 9.1 Model
1. The capstone is a model. Its demand distributions, capacities, background-load bursts and fault rates are assumptions, and the results compare policies rather than predict production numbers.
2. QoS violation is a share of active session-seconds. Lower admission can therefore improve QoS (§4.2). Always read it alongside acceptance.
3. "Users" and "request rate" are the same knob in this model (arrivals = users × per-user rate). They are reported as one factor.
4. Latency in the capstone is access-tier round-trip against a budget, not a measured end-to-end latency distribution. Measured latency is reported only for the M11 transport benchmarks.
5. Resource utilisation in the sweeps is CPU only. Memory and bandwidth are reported through acceptance and QoS, not as separate utilisation figures.
6. Network load barely affects results (§4.3). A realistic access network with contention would be needed to test it.

### 9.2 Kafka
7. The broker path was not executed (§7).
8. Broker and network latency are not modelled.
9. The telemetry interval changes two things at once: the view's freshness and the failure-detection window. The staleness ablation cannot separate them (§4.2).

### 9.3 Live run and benchmarks
10. Everything runs on one 2-vCPU host over localhost. Absolute numbers describe that host.
11. DataNode chunks are kept in memory, so disk and network costs are absent.
12. RPC retries are at-least-once. The state store is idempotent by request id; file and telemetry operations are not made idempotent.
13. The 3 s dead-node window means writes during that window can fail (observed: 1 of 9 snapshots). A production system would retry them against a fresh allocation.

### 9.4 Spec requirements not integrated in this build

The spec requires the final system to integrate all twelve topics. This build covers the components below directly. The rest need the Week 1–10 work for Theme 3, which is not in this environment.

| Spec topic | Status in this build |
|---|---|
| Distributed processing | Covered (session placement and load distribution) |
| Distributed architecture | Covered (edge, core and cloud tiers) |
| Distributed algorithms | Partial: best-fit placement and failover; no leader election or consensus |
| Transactions | **Not covered.** Compare-and-set is a single-key operation; no two-phase commit |
| Concurrency | Covered (locks in the allocator, compare-and-set in the state store, concurrent tests) |
| Fault tolerance | Covered (failover, DFS repair, reconcile) |
| Naming | **Not covered.** Nodes are named by string id; no name service |
| Process management | Partial: session create, locate, release and migrate; no process scheduling beyond placement |
| RPC | Covered |
| Distributed memory/state | Covered (versioned store with compare-and-set and cache) |
| Distributed storage | Covered (DFS) |

---

## 10. Summary for oral defence

**Part A – Theory.** A session is admitted only if the allocator's view says its node has room. Background load is invisible without telemetry, so the view can be stale. Kafka carries that telemetry. Failover uses telemetry absence as the failure signal, which is why detection time is about 1.5 s.

**Part B – Architecture.** Edge, core and cloud sit at different distances from users. Latency-critical sessions must stay on edge or core, so placement is tiered first and best-fit second.

**Part C – Algorithms.** Best-fit within the lowest tier that fits. Failover re-places sessions from a silent node, critical ones first. Rebalancing moves sessions off nodes above 85% utilisation to nodes below 60%, at a cost of data volume divided by migration bandwidth.

**Part D – Implementation.** Live run: 50 sessions placed, 7 failed over with none lost, 5 of 5 snapshots read back after a DataNode crash.

**Part E – Failure.** Node crash: failure → detection (1.05 s) → failover (7 sessions moved) → restoration (edge-1 back at 14 s, telemetry resumes). DataNode crash: failure → detection (about 2.4 s after the crash in the availability benchmark) → read failover (2 replicas in the live run) → re-replication (6 repairs, 0 under-replicated).

**Part F – Quantitative evaluation.**
- Latency: RPC 0.09 ms, REST 0.29 ms (localhost).
- Throughput: 5,858 RPC calls/s; DFS 41 MB/s write and 78 MB/s read (localhost).
- Availability: R = 2 survives one crash with full availability; R = 1 and R = 2 with two crashes do not.
- Recovery time: 1.4 s (capstone model); 1.05 s (live run).
- Scalability: adding nodes helps the proposed policy more than the baseline (QoS −22 → −28 pp across k = 1–4).

**Part G – Research contribution.** The contribution beyond the baseline is the combination, not any single part: a telemetry feed that is fresh enough to drive both admission and failure detection, used together with edge-aware best fit, failover and rebalancing. Kafka alone was shown not to help (§4.3), which is the central finding for the research paper. The second finding is the quantified consistency-versus-overhead trade-off in the state store (79% lost updates without compare-and-set, against 7 RPCs per increment with it).
