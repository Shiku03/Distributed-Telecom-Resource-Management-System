---
title: "TeleRM – Distributed Telecom Resource Management System"
subtitle: "ICS 2403 Distributed Computing & Applications · Theme 3 · Final technical report · Milestone 12 (System version S12, evolved from S1–S11)"
---

# 0. The short version

TeleRM decides where telecom network functions run (vRAN-DU, UPF, IMS-CSCF, transcoders, IoT gateways) across **edge, core and cloud** sites, and how much CPU, memory and link bandwidth each one gets. It has evolved for twelve weeks as one system, S1 → S12. S12 is the integrated version: every service of every earlier milestone runs together as **17 separate OS processes** (in Docker: 16 TeleRM containers plus Apache Kafka and a load-generator container), and one scripted run (`m12_run.py scenario`) walks through all of them, injects four failures and measures the system.

What Milestone 12 added on top of the S6 code base:

* **Distributed storage (HDFS-style DFS).** NameNode + 3 DataNodes as TeleRM services, replication factor 2, re-replication, an edit journal. The orchestrator leader stores a snapshot of the replicated allocation table in it every 3 s.
* **Distributed shared state (M11).** A versioned state store with compare-and-set and request ids. The two edge gateways keep shared usage accounting in it.
* **Kafka for one aspect: node telemetry.** Every site publishes its load to topic `telecom.node.telemetry` every 500 ms. The Raft leader consumes it and declares a site failed when its telemetry stops for 3 intervals.
* **Telemetry-driven failover with failure transparency (the research contribution).** The leader re-places the failed site's instances, commits each move through Raft (new replicated command `MOVE`), restarts them on the new site and republishes the route. The gateways retry across the move, so users see one slower task instead of an error.
* **One integrated scenario** with consistency checks and the brief's metrics, a **baseline mode** (the S6 behaviour) on the same seeds, a **telemetry-interval experiment**, and a **live mode** for the Docker deployment.

**Results (3 seeds, one 2-vCPU machine, real processes on localhost with emulated link delays):**

| Question | Answer |
|---|---|
| Does everything work together? | Yes. In every run: name resolution 0.32 ms; Raft leader elected; a 2-site chain commits with 2PC in 5.0 ms; a forced deadlock is detected and one victim aborted; 12 instances admitted on edge, core and cloud; Raft replicas identical at the end; 0 routes disagree with the replicated table; 0 lost usage updates. |
| Site crash (8 instances on cloud-1) | Detected after **1.39 ± 0.06 s**; all **8 of 8** instances moved in 20 ms of orchestrator work; service restored after **1.59 ± 0.07 s** (MTTR); **0 errors seen by users**. The S6 baseline restored **0 of 8**: their users saw **281** failed tasks and availability fell to **54.7 %** for the rest of the run. |
| Leader crash | New Raft leader in **0.48 ± 0.10 s**; an admission sent during the election succeeded after 558 ms. |
| Storage crash | A DataNode holding a snapshot replica was killed: the snapshot was read back identical in **1.6 ms** (one replica failover); the NameNode re-replicated after **3.0 s**. |
| What does Kafka telemetry buy, and at what cost? | MTTR grows linearly with the telemetry interval: **0.73 s at 250 ms, 1.57 s at 500 ms, 2.5 s at 1 s, 5.5 s at 2 s**, while bus traffic falls from 14.7 to 1.8 records/s. No user-visible errors up to 1 s; at 2 s, detection (5.4 s) outlasted the gateways' 5 s retry budget and 6 tasks failed. |
| Consistency of shared state | Naive read-modify-write lost **(k−1)/k** of the updates with k concurrent clients; compare-and-set lost **none**, at 3 to 9 RPCs per increment instead of 2. |

**Kafka status.** Apache Kafka's Docker image could not be pulled in the build environment, so the Kafka path was tested against **Tansu**, an open-source broker that speaks the Kafka wire protocol, using the standard Kafka client. The integrated system passed on it (3 seeds: 8 of 8 instances moved, MTTR 1.58 s, telemetry delay 35 ms, 0 user errors), and so did a separate, self-contained **Kafka demo** of the telemetry-and-failover aspect (`kafka_demo/`, §10.5). The headline numbers above come from the stand-in broker (`telerm/bus.py`); §10.4 compares the two and gives the commands for a run on Apache Kafka itself.

---

# 1. Introduction

A telecom operator runs network functions on compute spread over **edge sites** (close to users, small), **core data centres** and a **cloud** region (large, far away). Each function needs CPU, memory and interface bandwidth; if it runs away from where its traffic enters, it also uses transport bandwidth on every link in between and adds latency, which some functions cannot tolerate (a vRAN-DU needs about 2 ms). Requests arrive and leave all the time, sites fail, and the decisions must survive the failure of the machine that makes them.

The course asked for one system that grows through twelve topics. The repository records the stages:

| Version | Week | Added | Where |
|---|---|---|---|
| S1 | 1 | Nodes, processes, resources, admission, stride scheduling | `Assignment3/Milestone6` lineage (`DESIGN.md`) |
| S2 | 2 | Traffic tasks, latency/jitter/loss/CPU/memory measurement | `DESIGN_M2.md` |
| S3 | 3 | Edge ↔ core ↔ cloud microservices: registry, orchestrator, telemetry, gateways; Docker | `DESIGN_M3.md` |
| S4 | 4 | Raft-replicated orchestrator, Lamport clocks | `DESIGN_M4.md` |
| S5 | 5 | 2PC / 3PC with the Raft log as decision log, WALs, recovery | `DESIGN_M5.md` |
| S6 | 6 | Lock manager, deadlock detection and prevention, starvation | `DESIGN_M6.md` |
| (M7, M8) | 7–8 | Fault-tolerance and system-model analysis (simulation) | `Practical1/` |
| (M9, M10) | 9–10 | Transparency, naming, process lifecycle, migration, replication (separate code base) | `Practical2/Milestones 9&10/` |
| (M11) | 11 | RPC vs REST, distributed shared state, cache | `Practical3/theme3/` |
| **S12** | 12 | **Integration**: DFS, state store, Kafka telemetry, telemetry-driven failover, failure-transparent gateways, integrated scenario | **`Milestone12/`** |

**An honest note on the evolution.** Weeks 7–11 were partly built outside the main code base: M7/M8 as a simulation, M9/M10 in a second TeleRM implementation (threads + SQLite), M11 in a from-scratch prototype. Milestone 12 brings these ideas back into the one code base that has evolved since S1 (the S6 lineage): naming and location transparency come from the S3 registry, migration becomes the replicated `MOVE` command, failure detection comes from the telemetry stream, the M11 state store and the DFS become TeleRM services. What was not re-implemented in S12 is listed in §28.

# 2. Problem statement

Allocate CPU, memory, bandwidth and network paths to telecom service instances across edge, core and cloud so that

1. every admitted instance gets the resources it was promised and its latency budget is met (**correctness of allocation**);
2. the allocation decisions survive the failure of any one orchestrator replica (**coordination**);
3. multi-site service chains are installed atomically (**transactions**) and concurrent chains cannot block each other forever (**concurrency**);
4. a failed compute site does not take its users' services down with it (**fault tolerance and transparency**);
5. users and services find each other by name only (**naming**); state shared between components stays consistent (**distributed state**); the system's record of what it decided is stored durably and redundantly (**distributed storage**);

and measure what each of these properties costs.

# 3. Research questions

* **RQ1 (integration).** Can all twelve course topics run as one system with a single consistent state, and does it stay consistent under crashes of a site, of the coordinator leader and of a storage node?
* **RQ2 (contribution).** Does a telemetry stream on a Kafka topic, used by the Raft leader both as its load view and as its failure detector, together with failure-transparent gateways, restore service for the instances of a crashed site faster and with fewer user-visible errors than the S6 system (registry heartbeats only, no failover)?
* **RQ3 (trade-off).** How do recovery time and telemetry overhead depend on the telemetry interval?
* **RQ4 (state).** What does consistency of shared state cost (lost updates vs RPCs)?

# 4. System requirements

| Id | Requirement | Met by |
|---|---|---|
| F1 | Admit, place, resize, release service instances with node capacity, path bandwidth and latency checks | S1 admission, `telerm/resources.py` |
| F2 | Users and services know only names; the registry resolves them | S3 registry, `telerm/naming.py` |
| F3 | No single point of failure in decision making | S4 Raft cluster of 3 |
| F4 | Multi-site chains atomic; recovery after coordinator or participant crash | S5 2PC/3PC + WAL |
| F5 | Concurrent chains: no unbounded blocking | S6 detection / wait-die / ordered |
| F6 | A failed site's instances are recovered without user action | **S12 failover** |
| F7 | Shared state updated by several components without lost updates | **S12 state store (CAS)** |
| F8 | Decisions stored durably with replication | Raft log on disk + **S12 DFS snapshots** |
| F9 | One telemetry aspect on Kafka | **S12 telemetry topic** |
| N1 | Latency-critical functions (DU ≤ 2 ms, UPF ≤ 10 ms) placed within budget | tier-aware placement |
| N2 | Recovery from a site crash within a few seconds | measured: 1.59 s |
| N3 | Reproducible: seeds, versions, commands | §21, `results/m12/*/scenario.json` meta |

# 5. Literature review

* **RPC and messaging.** Birrell and Nelson (1984) defined the stub-based RPC model used here (client stub → network → server stub). TeleRM uses length-prefixed JSON over TCP; the M11 benchmark compared it with REST over HTTP/1.1.
* **Logical time.** Lamport (1978): a counter on every message gives an order consistent with causality. In use since S4 (`lc` field).
* **Consensus.** Raft (Ongaro and Ousterhout, 2014) separates leader election, log replication and safety; a committed entry is on a majority. S4 replicates the allocation table with it; S12 adds the `MOVE` command to the same log.
* **Atomic commit.** Two-phase commit (Gray, 1978) blocks when the coordinator fails after the votes; three-phase commit (Skeen, 1981) reduces that. S5 removes the blocking by storing the coordinator's decisions in the Raft log, so another replica can finish the protocol (the idea behind Paxos Commit, Gray and Lamport, 2006).
* **Deadlock.** Coffman et al. (1971) give the four conditions; detection on a resource-allocation graph, wait-die (Rosenkrantz et al., 1978) and ordered acquisition remove one of them. S6 implements all three.
* **Failure detection.** Chandra and Toueg (1996): unreliable failure detectors trade completeness against accuracy through the timeout. S12 detects from missing telemetry after k intervals, and §22.3 measures that trade-off.
* **Distributed shared memory.** Li and Hudak (1989) introduced page-based DSM. Modern systems prefer an explicit shared-state service with versioned writes (compare-and-set), which is what S12 uses.
* **Distributed file systems.** GFS (Ghemawat et al., 2003) and HDFS (Shvachko et al., 2010): a metadata server, chunk servers, replication factor R, heartbeats and re-replication. The S12 DFS follows that design at small scale.
* **Log-based messaging.** Kafka (Kreps et al., 2011): partitioned, replicated, append-only logs with consumer groups and offset-based replay. S12 uses it for telemetry, where many producers and several independent consumers need ordered, replayable streams.
* **Telecom context.** ETSI NFV and MEC describe virtualised network functions placed across edge and central clouds under latency constraints; TeleRM's service catalogue and tier-aware placement follow that model.

# 6. Distributed system model

* **Nodes.** 4 compute sites (edge-A, edge-B: 4 000 mc, 4 GB, 2 Gb/s; core-1: 12 000 mc, 16 GB; cloud-1: 24 000 mc, 32 GB), 3 orchestrator replicas, registry, telemetry collector, event bus, state store, NameNode, 3 DataNodes, 2 edge gateways.
* **Links.** edge-A–core-1 1 Gb/s 5 ms; edge-B–core-1 1 Gb/s 6 ms; edge-A–edge-B 400 Mb/s 3 ms; core-1–cloud-1 10 Gb/s 20 ms (one-way). Gateways emulate these delays on the data path; Raft replicas emulate them between replicas.
* **Communication.** Asynchronous message passing over TCP; messages may be lost when a process crashes; no bound on delay is assumed for safety (Raft, 2PC), timeouts are used only for liveness.
* **Failure model.** Crash-stop of any process (SIGKILL), with restart (crash-recovery) for sites, replicas and DataNodes. Omission and partition were analysed in M7 (simulation). Byzantine faults are out of scope.
* **Processes.** A service instance is a process with the lifecycle `CREATED → RUNNING → (RESIZING | MOVED) → TERMINATED` (`telerm/process.py`); each site schedules its instances with a stride scheduler over a worker pool.
* **Architecture model (M8).** The integrated model: latency-critical functions are pinned to the edge (host-based), everything else is pooled in core and cloud (processor pool), reached through gateways (server-based). M8 found that the integrated model is only as good as its capacity split; S12 uses tier-aware placement so the split follows each service's latency budget.

# 7. System architecture

```
 Users / devices ──► gw-A (edge-A)   gw-B (edge-B)      edge API gateways: REQUEST, TASK, retry across failover,
                        │                │               usage accounting (state store, CAS)
                        ▼                ▼
   ┌──────────────── registry (core) ──────────────────┐  names → addresses, liveness, routes (instance → site)
   │                                                    │
   │  orch-o1 (core)  orch-o2 (core)  orch-o3 (cloud)    │  Raft cluster: admission, placement, 2PC coordinator,
   │        leader ◄── telemetry topic ──┐               │  deadlock detector, failover (MOVE), DFS snapshots
   │                                     │               │
   │  edge-A  edge-B  core-1  cloud-1 ───┘ publish load  │  compute sites: stride scheduler, worker processes,
   │                                       every 500 ms  │  2PC participant + WAL, lock manager
   │                                                    │
   │  bus / Kafka (core)   statestore (core)            │  telemetry topic; shared versioned key-value state
   │  telemetry (cloud)    namenode + dn-1..3 (core/cloud) │  measurements; distributed file system (R = 2)
   └────────────────────────────────────────────────────┘
```

The brief's layer diagram maps onto it as follows: users/devices → gateways (distributed edge layer) → sites (distributed processing layer) → Raft (coordination and consensus) → 2PC, state store (transaction and state management) → core services → cloud and DFS (distributed storage) → telemetry collector and the scenario's measurements (monitoring and evaluation).

**Deployment.** `python -m telerm.deploy local` starts every service as a local process; `python -m telerm.deploy compose --kafka > docker-compose.yml` generates the 18-container Compose file (one image, CPU quotas per site, Apache Kafka 3.9 in KRaft mode). Only the registry address is configured; everything else is found by name.

# 8. Mathematical model

**Admission.** For a request with demand d = (c, m, b), ingress u and latency bound L, a site s with path P(u, s) is feasible iff

  A_s + d ≤ C_s (component-wise),  b ≤ min_{ℓ ∈ P} (B_ℓ − R_ℓ),  Σ_{ℓ ∈ P} δ_ℓ ≤ L,

with A_s the allocated and C_s the capacity of site s, B_ℓ, R_ℓ, δ_ℓ the capacity, reserved bandwidth and one-way delay of link ℓ.

**Tier-aware placement.** Among feasible sites choose  argmin ( −tier(s), DS_s(d), Σδ ), with DS_s(d) = max_k (A_s,k + d_k) / C_s,k the dominant share after admission. A service goes to the farthest tier its budget allows, so scarce edge capacity stays free for the DU.

**Raft.** With n replicas an entry commits when ⌊n/2⌋ + 1 have it; any two majorities intersect, so at most one leader per term and no committed entry is lost. Commit latency ≈ 2 × the one-way delay to the closest majority.

**2PC.** For k participants: 2 Raft commits (BEGIN, DECIDE) + 2 rounds of k messages; latency ≈ 2 × commit + 2 × RTT_max.

**Failure detection and recovery.** Telemetry period Δ, detection after k missed periods, consumer poll period p. A crash at a uniformly random phase is detected after

  D ∈ [(k−1)Δ, kΔ] + p,  E[D] ≈ (k − ½)Δ + p/2,

and an instance is restored after MTTR ≈ D + T_move + T_retry, where T_move is the Raft commit plus ALLOCATE plus ROUTE_SET (≈ 3 ms per instance measured) and T_retry ≤ the gateway back-off (≤ 0.2 s). With k = 3, p = 0.1 s: Δ = 0.5 s gives E[D] ≈ 1.30 s (measured 1.39 ± 0.06 s). Telemetry load is N_sites / Δ records/s.

**Availability.** A = T_up / T_total; per user, A_user = successful tasks / tasks sent. For an instance on a crashed site, A over a window W after the crash is (W − MTTR)/W with failover and (W − T_repair − T_restart)/W without it (and 0 if the instance is not restarted at all, which is the S6 case).

**Shared state.** With k clients updating one key concurrently by read-modify-write, the expected number of lost updates for perfectly interleaved rounds is (k−1)/k of all updates; CAS turns each lost update into a retry, so RPCs per successful increment ≈ 2 + 2 × conflicts per increment.

# 9. Distributed algorithms

| Algorithm | Purpose | Implementation | Since |
|---|---|---|---|
| Raft (election, log replication, check-quorum, NOOP on election) | replicated allocation table, coordinator failover | `telerm/raft.py` | S4 |
| Lamport clocks | causal ordering of events across nodes | `telerm/protocol.py` (`lc` on every message) | S4 |
| Name resolution with fencing by term | the leader registers the alias `orchestrator` with its term; older terms refused | `telerm/registry.py` | S3/S4 |
| 2PC / 3PC with Raft decision log, cooperative termination | atomic multi-site chains | `telerm/txn.py` | S5 |
| Multi-instance deadlock detection on the resource-allocation graph; wait-die; ordered acquisition | concurrency control | `telerm/deadlock.py`, `telerm/txn.py` | S6 |
| Stride scheduling | proportional CPU share per instance at a site | `telerm/scheduler.py` | S1 |
| Telemetry failure detector (k missed periods), leader-only action | site failure detection | `telerm/manager.py::telemetry_watch` | **S12** |
| Failover re-placement + `MOVE` in the Raft log | migrate instances of a failed site | `telerm/manager.py::failover/move/apply` | **S12** |
| Compare-and-set with request-id deduplication | exactly-once shared-state writes over at-least-once RPC | `telerm/statestore.py` | **S12** |
| Chunk placement by least usage, heartbeat-based dead-node detection, re-replication | DFS | `telerm/dfs.py` | **S12** |

**Why the failover is safe.** Only the Raft leader acts on telemetry. A move is applied only after it is committed, and `MOVE` is applied deterministically on every replica (release on the old site and path, allocate on the new one; refused with "conflict" if it no longer fits). A deposed leader cannot commit, so two leaders can never move the same instance to two places. Every replica consumes the topic with its own consumer group, so a newly elected leader already has a current view and needs no warm-up.

# 10. Communication architecture

## 10.1 Planes

| Plane | Mechanism | Used for |
|---|---|---|
| Control | one request per connection, length-prefixed JSON (`call`) | REGISTER, LOOKUP, REQUEST, PREPARE/COMMIT, ROUTE_SET, ALLOCATE, MOVE side effects |
| Data | persistent multiplexed channel with request ids (`Channel`) | TASK traffic gateway → site, Raft AppendEntries |
| Telemetry | publish/subscribe on a log (Kafka or stand-in) | site load every 500 ms, keyed by site id |
| Storage | RPC to NameNode (metadata) and DataNodes (chunks) | snapshots |

## 10.2 Message overhead (measured)

Raft costs about 7 messages per admission with 3 replicas plus 92 heartbeat messages/s when idle (M4). The telemetry topic adds N_sites / Δ = 8 records/s at Δ = 500 ms (measured 7.3/s, §22.3). Name lookups cost 0.32 ms and are cached.

## 10.3 Why Kafka for telemetry (and not for the rest)

Telemetry has many producers, several consumers that must each see everything (every Raft replica), needs per-producer order but no global order, and benefits from replay (a new leader or an analytics job can read the stream from an offset). That is what a partitioned log offers. Control messages need a reply and admission decisions need consensus, so they stay on RPC and Raft; session state needs read-modify-write, so it goes to the state store.

| Aspect | Decision |
|---|---|
| Topic | `telecom.node.telemetry`, 3 partitions, key = site id (per-site order kept) |
| Producers | each site, every `telemetry_ms` = 500 ms: `{site, tier, seq, ts, cpu/mem/bw allocated and capacity, slot_util, instances, queued}` |
| Consumers | each orchestrator replica, consumer group `orch-<id>`; only the leader acts |
| Use | load view of the leader; failure detection (3 missed periods → failover) |
| Client | `KafkaBus` (kafka-python) when `KAFKA_BOOTSTRAP` is set; otherwise `LogBus` (stand-in) |
| Broker | Apache Kafka 3.9.0, KRaft, in `docker-compose.yml` (full system) and `docker-compose.kafka.yml` (broker only) |

## 10.4 Kafka verification

The official `apache/kafka` image could not be pulled in the build environment (Docker Hub and the
Apache mirrors are blocked there). To test the Kafka path anyway, we built **Tansu 0.6.0**, an
open-source broker that implements the Apache Kafka wire protocol, from source (`cargo install tansu
--features dynostore`, in-memory storage), and ran both the integrated system and the Kafka demo
against it. The clients are the standard Kafka client (kafka-python 3.0.13); nothing in TeleRM is
specific to Tansu.

| Check | Status |
|---|---|
| Log semantics TeleRM relies on (key → partition, per-key order, independent groups, committed offsets, latest/replay) | unit-tested against the stand-in broker (`tests/test_s12.py`) |
| Integrated system with `KafkaBus` (`KAFKA_BOOTSTRAP` set): 3 seeds, back to back on one broker | **passed**: 8 of 8 instances moved, MTTR 1.58 s, 0 user errors, replicas identical (table below) |
| Kafka demo (`kafka_demo/`): telemetry, failover, replay, audit | **passed** (§10.5) |
| Apache Kafka itself | **still to run** on a machine with Docker: the commands below; expected to behave the same, since only the wire protocol is used |

Integrated scenario, same seeds (42, 7, 2026), stand-in broker vs Kafka wire protocol (`results/m12/m12_tables.md`):

| Metric | Stand-in broker | Kafka protocol |
|---|---|---|
| Telemetry delay, site → bus → leader, mean (ms) | 53.72 ± 1.45 | 35.12 ± 0.22 |
| Telemetry delay p95 (ms) | 97.64 ± 0.56 | 71.57 ± 17.37 |
| Detection after crash (s) | 1.39 ± 0.06 | 1.44 ± 0.08 |
| Instances moved | 8 ± 0 | 8 ± 0 |
| MTTR per instance, mean (s) | 1.59 ± 0.07 | 1.58 ± 0.02 |
| Tasks to crashed-site instances that failed | 0.0 ± 0.0 | 0.0 ± 0.0 |
| Availability seen by all users (%) | 100.00 ± 0.00 | 100.00 ± 0.00 |
| Raft re-election (s) | 0.48 ± 0.10 | 0.41 ± 0.08 |
| Throughput (tasks/s) | 53.8 ± 1.2 | 53.8 ± 1.0 |
| Raft replicas identical at the end | 3 of 3 | 3 of 3 |

Testing against a real broker found two bugs the stand-in could not show, both fixed before the
numbers above were taken. (1) Each orchestrator replica reused a fixed consumer group, so on a second
run it resumed from offsets committed by the first run and processed tens of seconds of old
telemetry; old records also counted as proof of life, so failure detection broke. Each replica now
joins a fresh group per start (telemetry is only useful while fresh), and liveness is computed from
each record's send time, so an old record can never make a dead site look alive. (2) kafka-python's
default fetch wait (up to 500 ms) made the telemetry delay 390 ms; the consumers now ask for
records as soon as they exist (`fetch_max_wait_ms=50`), which brought it to 35 ms.

On a machine with Docker, the same runs on Apache Kafka:

```
docker compose -f docker-compose.kafka.yml up -d
pip install kafka-python psutil
KAFKA_BOOTSTRAP=localhost:29092 python m12_run.py scenario      # results/m12/scenario-kafka-seed42/
python analyze_m12.py                                            # adds the runs to the tables
```

## 10.5 The Kafka demo (`kafka_demo/`)

The brief asked for one tool beyond the course list, shown on one aspect of the system. The demo is
a small, self-contained version of exactly that aspect, for the oral defence: **how the orchestrator
learns the state of every site through Kafka, and how it reacts when a site dies.**

```
sites ──► telecom.node.telemetry ──► monitor ──► telecom.control.events ──► sites
          (load + hosted sessions,     (view built     (MOVE decisions,        (adopt moved sessions; a
           every 0.5 s, key = site)    only from Kafka)  key = destination)      restarted site replays this log)
```

Four site processes publish their load and hosted sessions; the monitor builds its view only from
the topic, fails a site after 3 silent periods, and publishes `MOVE` decisions to a second topic;
the sites adopt the sessions moved to them, and the monitor counts a session restored only when it
appears in the new site's own telemetry. A restarted site rebuilds its state by replaying the control
log from offset 0; an audit consumer rebuilds the full history and placement from the logs alone.
Each part runs as its own container in `kafka_demo/docker-compose.yml`, so a crash in the defence is
`docker compose kill site-cloud-1`.

**Measured (Kafka wire protocol, Tansu 0.6.0):**

| Telemetry period | Runs | Crash → detected (s) | Detected → running on new site (s) | Crash → running (s) | Telemetry delay mean (ms) | Sessions restored | Log = live state |
|---|---|---|---|---|---|---|---|
| 250 ms | 1 | 0.69 | 0.16 | 0.85 | 33.8 | 5 / 5 | yes |
| 500 ms | 3 | 1.36 ± 0.04 | 0.48 ± 0.04 | 1.83 ± 0.05 | 33.5 | 5 / 5 each | yes |
| 1 s | 1 | 2.85 | 0.94 | 3.80 | 31.3 | 5 / 5 | yes |

A restarted site replayed the control log (6 events) in about 70 ms and came back empty, as it
should, because its sessions had been moved; a monitor restarted during the outage read the control
log first and did not repeat the failover; the audit read every record from offset 0 in 0.14 s and
rebuilt a placement identical to the live one. The demo's README lists what Kafka features each step
shows and the limits to state in the defence (one broker, so Kafka itself is a single point of
failure here).

# 11. Transaction management

From S5, unchanged in S12 and exercised in every scenario run: a chain request lists its parts; the coordinator (Raft leader) plans every part, writes `TXN_BEGIN` to the Raft log, sends PREPARE, collects votes, writes `TXN_DECIDE` (the commit point, replicated), then sends COMMIT/ABORT. Sites log every state change to a WAL before answering. A new leader finishes unfinished transactions from the log (presumed abort without a DECIDE); a restarted site asks the coordinator, then its peers.

| Property | Mechanism |
|---|---|
| Atomicity | 2PC (or 3PC); decision in the Raft log |
| Consistency | sites check capacity at PREPARE; coordinator checks links at BEGIN |
| Isolation | resources locked at PREPARE until COMMIT/ABORT (S6 lock manager) |
| Durability | Raft log on disk at the coordinator, WAL at every site |

**Measured.** S12 scenario: a chain on edge-A + core-1 commits in **5.01 ± 0.53 ms**. M5: 2PC 4.8 ms vs 1.5 ms non-atomic for 3 sites; with a Raft coordinator, locks held after a coordinator crash fell from 6.2 s (classic 2PC) to 0.93 s; no atomicity violation in 31 random SIGKILLs over 6 800 requests.

# 12. Concurrency management

From S6. Waiting for resources (instead of voting NO) creates hold-and-wait, so deadlock is possible. Per request the client picks `nowait`, `timeout`, `detect`, `waitdie` or `ordered`; each site has a lock manager (greedy, FIFO or aging queue). The coordinator's detector collects `LOCKSTATE` from every site, builds the resource-allocation graph and runs multi-instance detection; a cycle seen in 2 consecutive rounds gets a victim (the youngest).

**Measured.** S12 scenario: two chains lock edge-A and edge-B in opposite order (2 400 of 4 000 mc each); the detector found **1 deadlock and aborted 1 victim in every run**; both requests answered after **511 ± 37 ms**, and the survivor committed. M6: detection resolved the deadlock in 0.21 s while a timeout alone held both chains for 3.17 s and wasted 8–24× more CPU·s; an unsafe check-then-update over-committed a site by 700 % under 320 simultaneous requests.

Inside S12, concurrent admissions are serialised by one lock at the leader around decide-and-commit (released once the decision is committed), and both gateways update the same usage keys concurrently through CAS (§18).

# 13. Fault model

| Fault | Injected in S12 as | Detected by | Recovery |
|---|---|---|---|
| Compute-site crash | SIGKILL of the site process (and its worker pool) | missing telemetry, 3 × 500 ms (leader) | re-place instances (`MOVE`), restart them, republish routes; site restarted later |
| Coordinator-leader crash | SIGKILL of the Raft leader | Raft election timeout (300–600 ms) | election; new leader re-registers the alias with its term; clients retry |
| Storage-node crash | SIGKILL of a DataNode with a snapshot replica | NameNode heartbeat timeout (3 s) | readers fail over to the other replica; NameNode re-replicates |
| Deadlock (logical fault) | two crossing chains with forced interleaving | deadlock detector (RAG cycle) | abort a victim |
| Participant / coordinator crash inside 2PC | crash points (M5 harness, `m5_run.py`) | WAL + in-doubt timer | termination protocol |
| Omission, partition, hang | simulated in M7 (`Practical1/sim_w7_w8.py`) | heartbeat suspicion | election, catch-up |
| Byzantine | analysed only (M7 §A.7) | – | – |

# 14. Fault-tolerance mechanism

* **Replication of decisions:** Raft, 3 replicas, log on disk (S4).
* **Replication of data:** DFS with R = 2, re-replication on DataNode failure; the NameNode's namespace survives restarts through its edit journal; DataNodes write chunks atomically (write to a temporary file, then rename) and report the chunks they hold on (re)registration.
* **Failure detection:** registry heartbeats (naming liveness, 3 s), Raft heartbeats (50 ms), telemetry silence (3 × 500 ms), DataNode heartbeats (3 s).
* **Failover:** coordinator (Raft), 2PC termination (S5), **compute site (S12 telemetry failover)**, storage reads (replica failover).
* **Failure transparency:** gateways retry a task for up to 5 s after dropping the cached route and re-resolving; the registry route is updated by the failover. Admissions through a gateway are retried across a leader change (`call_service` with `retry_s`).
* **Fencing:** the alias `orchestrator` carries the Raft term; a deposed leader's REGISTER is refused.

# 15. Naming architecture

Flat names in one registry, resolved by `LOOKUP name → host:port` and cached by clients; routes `RESOLVE instance-id → site address` for the data path. Names: services (`registry`, `telemetry`, `bus`, `statestore`, `namenode`), replicas (`orch-o1..o3`), the alias `orchestrator` (current leader, fenced by term), sites (`edge-A` …), DataNodes (`dn-1..3`), gateways (`gw-A`, `gw-B`). Only the registry's address is configured anywhere.

**Measured (S12):** 17 services registered; 300 lookups: **0.323 ± 0.016 ms mean, 0.544 ms p95**. M3: the registry handles about 2 500 heartbeats/s per core; admission with 1 024 sites fell from 1.27 s to 33 ms after caching the site list.

The M10 code base (`Practical2`) implemented a richer hierarchical scheme (`service://telerm/{service}/{instance}` with generations that increase on every migration, resolution refused while migrating). S12 keeps the simpler S3 scheme; instance ids already stay the same across moves, which is what the gateways need.

# 16. Process management

`Create → Locate → Schedule → Coordinate → Terminate`:

| Step | S12 |
|---|---|
| Create | `REQUEST` at a gateway → orchestrator leader; global id `S000nn` assigned by the replicated state machine |
| Locate | registry: the site list (LIST_SITES) for placement; route set for the instance (ROUTE_SET), resolved by gateways |
| Schedule | tier-aware placement (global), stride scheduling over the worker pool (local), CPU tickets ∝ allocation |
| Coordinate | Raft commit of ADMIT / MOVE / RELEASE; 2PC for chains |
| Terminate | holding time ends → INSTANCE_EXIT → RELEASE committed → route deleted |
| Migrate (S12) | site failure → MOVE committed → ALLOCATE on the new site with the remaining holding time → ROUTE_SET |

# 17. RPC architecture

Client → client stub (`call` / `Channel`) → TCP → server stub (`make_server_callback`, one task per message, reply carries the request id) → handler. Every message carries the Lamport clock. Retries are at-least-once; handlers that change state are idempotent (ALLOCATE of an existing instance, request ids on admissions and state-store writes, 2PC messages keyed by transaction id).

**Measured (M11 benchmark, `capstone/results/m11_tables.md`, localhost):** custom RPC **0.091 ms** mean vs REST over HTTP/1.1 keep-alive **0.294 ms**; 5 858 vs 2 651 calls/s with 8 clients. REST first measured 44 ms per call because Nagle's algorithm and delayed ACK held the second segment; disabling Nagle fixed it. gRPC was not used.

# 18. Distributed memory / state

Three kinds of shared state, each with the consistency it needs:

| State | Abstraction | Consistency |
|---|---|---|
| Allocation table (who runs where, reservations) | replicated state machine (Raft) | linearizable: one leader, majority commit |
| Usage accounting shared by gateways | **state store**: versioned key-value, CAS, request ids | per-key linearizable writes; no lost updates with CAS; exactly-once with request ids |
| Read-mostly configuration | version-validated cache (`cached_get`) | always the latest version, one small RPC per read |

**Measured.** In the scenario both gateways add their served tasks to `usage/<instance>`, `usage/gw/<name>` and the shared `usage/total` every second with CAS: in all 3 runs `usage/total` equals the sum of the per-gateway keys and the number of tasks the clients saw succeed (1 463, 1 469 and 1 523 in the three runs), **0 lost updates**. Contention experiment (`m12_run.py dsm`, live state store):

| Mode | Clients | Lost updates | RPCs per increment | ms per increment |
|---|---|---|---|---|
| naive | 2 / 4 / 8 | 100 of 200 / 300 of 400 / 700 of 800 | 2.00 | 0.34–0.38 |
| CAS | 2 / 4 / 8 | 0 / 0 / 0 | 3.0 / 5.0 / 9.0 | 0.64 / 0.94 / 1.51 |

All clients share one event loop, so their reads interleave perfectly and exactly (k−1)/k of the naive updates are lost; real clients interleave less regularly (the M11 thread-based benchmark lost 79 % with 8 clients). The cache cut a 64 KB read from 0.376 ms to 0.082 ms at a 99.8 % hit rate (M11).

# 19. Distributed storage

HDFS-style, `telerm/dfs.py`:

* **NameNode** (`namenode`, cloud tier): namespace (file → chunks → replicas), placement of R = 2 replicas on the least-used live DataNodes, heartbeats, dead after 3 s, re-replication from a live replica, edit journal (`namenode.journal`) replayed at start, block reports from DataNodes on (re)registration.
* **DataNodes** (`dn-1` core, `dn-2`, `dn-3` cloud): chunks as files on their own disk directory, atomic writes, COPY_TO for repair.
* **Client**: 64 KB chunks; write = ALLOCATE → STORE on each replica → COMMIT (or ABORT, so no orphan chunk records); read tries live replicas first and fails over on error.

**What is stored.** The Raft leader writes the committed allocation table, its state hash, term and commit index every 3 s (`/telerm/snapshots/alloc-t<term>-<replica>-<n>.json`). These snapshots are an audit trail and a recovery aid (a replica whose disk is lost can be compared or reseeded from them); the authoritative copy remains the Raft log.

**Measured (S12, 3 runs).** Snapshot write **3.80 ± 1.09 ms**; ≈ 8 snapshots per run. After killing a DataNode that held a replica of the latest snapshot, the snapshot was read back **identical in 1.64 ± 0.18 ms** with one replica failover; the NameNode declared the DataNode dead and finished re-replication **3.03 ± 0.06 s** after the crash (6 chunks copied in every run). The snapshot's state hash equals the live replicas' hash at the end of the run. M12 prototype benchmark (`Practical3`): with R = 1 a single DataNode crash made 34 % of the file unreadable, with R = 2 nothing was lost and replication was restored; with two of three DataNodes lost, only R = 3 kept everything readable.

# 20. Implementation

Python 3 (developed and run on 3.13; 3.10+ required), standard library plus `psutil` (measurement) and `kafka-python` (Kafka path only). asyncio everywhere; site workers are separate OS processes (`ProcessPoolExecutor`).

| Module | Lines | Role |
|---|---|---|
| `telerm/protocol.py` | 210 | RPC, channels, Lamport clocks, event log |
| `telerm/registry.py`, `naming.py` | 280 | naming, liveness, routes, client |
| `telerm/manager.py` | 855 | orchestrator: admission, Raft state machine, 2PC coordinator hook, **telemetry watch, failover, MOVE, snapshots** |
| `telerm/raft.py` | 393 | Raft |
| `telerm/txn.py`, `deadlock.py` | 1 200 | 2PC/3PC, lock manager, deadlock detection |
| `telerm/site.py`, `scheduler.py`, `process.py` | 600 | sites, stride scheduler, instances, **telemetry publisher** |
| `telerm/gateway.py` | 214 | gateways, **retry across failover, usage accounting** |
| `telerm/bus.py` | 238 | **event bus: stand-in broker and Kafka client** |
| `telerm/statestore.py` | 180 | **state store and client** |
| `telerm/dfs.py` | 387 | **NameNode, DataNode, client** |
| `telerm/deploy.py` | 273 | local launch and Compose generation (**S12 services, Kafka**) |
| `m12_run.py`, `analyze_m12.py` | 964 | **integrated scenario, baseline, sweeps, DSM experiment, live mode; tables** |
| `tests/test_s12.py` | 169 |
| `kafka_demo/kafka_demo.py` | 607 | **10 unit tests** for the S12 parts |

Earlier experiment drivers (`perf_experiment.py`, `m3_run.py`, `m4_run.py`, `m5_run.py`, `m6_run.py`) still run on S12 unchanged; the new options default to off.

# 21. Experimental methodology

Every experiment follows hypothesis → design → implementation → measurement → analysis → conclusion.

**E1 – Integrated scenario (RQ1, RQ2).**
*Hypothesis:* all components work together and stay consistent under a site crash, a leader crash and a DataNode crash; telemetry-driven failover restores the crashed site's instances within about 3 telemetry periods with no user-visible errors, while the S6 behaviour loses them.
*Independent variable:* system version (S12 proposed vs S6 baseline = same processes with telemetry failover and gateway retry switched off).
*Dependent variables:* detection time, MTTR, instances restored, user-visible errors, availability, throughput, latency, jitter, loss, CPU, memory, bandwidth reservation, re-election time, DFS read/repair times, consistency checks.
*Controlled:* workload (12 instances, 5 tasks/s each, Poisson, 256 KB per task), topology and delays, placement policy (tier-aware), crash victim (the site with most instances: cloud-1, 8 instances), timings (8 s between phases), hardware, software.
*Seeds:* 42, 7, 2026 (traffic timing), same seeds for both versions.

**E2 – Telemetry interval (RQ3).** *Hypothesis:* detection time and MTTR grow linearly with the interval Δ (E[D] ≈ 2.5 Δ + 0.05 s) while telemetry load falls as 1/Δ. *Independent:* Δ ∈ {250, 500, 1000, 2000} ms. *Dependent:* detection, MTTR, failed tasks, records/s. *Controlled:* as E1, seed 42.

**E3 – Shared-state consistency (RQ4).** *Hypothesis:* naive read-modify-write loses updates in proportion to contention; CAS loses none at an RPC cost that grows with contention. *Independent:* mode, clients k ∈ {2, 4, 8}. *Dependent:* lost updates, RPCs and time per increment. 3 repetitions × 100 increments per client.

**E4 – Capstone factor sweeps (model).** The brief's full factor list (nodes, users, bandwidth, CPU, memory, network load, failure rate, request rate, data volume) is swept on the discrete-event model of the same three policies (`capstone/rm_experiments.py`, 10 seeds, common random numbers), because a live sweep over nine factors does not fit one machine and one night. The model compares policies; it does not predict live numbers.

**Reproducibility record.**

| Item | Value |
|---|---|
| Hardware | 2 vCPU (Intel Xeon), 7.8 GiB RAM, one machine |
| OS | Linux 6.x (exact string in each `scenario.json`, `meta.platform`) |
| Network | localhost; link delays emulated by gateways (data path) and Raft (`--peer-delay-ms`) from `config.json` |
| Language / libraries | Python 3.13, psutil 7.2, kafka-python 3.0.13 (Kafka path only) |
| Configuration | `config.json` (sections `sites`, `links`, `services`, `s3`, `s4`, `s12`), copied into `scenario.json` (`meta.s12`) |
| Seeds | E1: 42, 7, 2026; E2: 42; E3: deterministic; E4: 1–10 |
| Commands | see §21.1 |

## 21.1 Commands

```
cd Milestone12
pip install -r requirements.txt
python -m unittest discover -s tests -v                                   # 10 tests, < 1 s
for s in 42 7 2026; do python m12_run.py scenario --seed $s; done          # E1 proposed, ~45 s each
for s in 42 7 2026; do python m12_run.py scenario --baseline --seed $s; done   # E1 baseline
for t in 250 1000 2000; do python m12_run.py scenario --telemetry-ms $t --out results/m12/sweep-telemetry-${t}ms; done   # E2
python m12_run.py dsm --reps 3 --out results/m12/dsm                       # E3
python analyze_m12.py                                                      # tables → results/m12/m12_tables.md
cd capstone && python rm_experiments.py --seeds 10 --out results          # E4, ~10 min
```

# 22. Performance evaluation

## 22.1 Throughput, latency, jitter, loss (E1, proposed, mean ± sd over 3 seeds)

| Metric | Value |
|---|---|
| Throughput | 53.8 ± 1.2 tasks/s (offered: 12–13 flows × 5/s) |
| Latency mean / p95 | 25.8 ± 0.4 ms / 56.5 ± 0.1 ms |
| Jitter, steady state (failover transient excluded) | 4.4 ± 1.2 ms |
| Jitter, whole run | 15.8 ± 1.1 ms |
| Loss | 0 % |
| Admission through a gateway | 3.51 ± 0.69 ms |

Latency by tier of the hosting site (seed 42): **edge 2.6 ms** (p95 4.1), **core 13.1 ms** (p95 14.4), **cloud 38.4 ms** (p95 57.0). The spread is the emulated distance (edge → core 5–6 ms, core → cloud 20 ms one-way, each way); processing a 256 KB task takes about 1 ms.

The whole-run jitter is dominated by the failover: the moved flows see one task held for up to about 1.3 s by the gateway's retry, then step down from about 50 ms (cloud) to about 13 ms (core) because the failover placed them in the core. Without the 5 s after the crash, jitter falls to 4.4 ms. The baseline's 1.0 ms is lower partly because its crashed-site flows simply stop producing samples. The jump is the visible cost of failure transparency: an error turned into a delay.

Capacity limits (M2, same code on the same class of machine): the system kept up to about 600 tasks/s and peaked at 670 tasks/s; the bottleneck was the two CPU cores shared by all processes.

## 22.2 Resource utilisation (E1, seed 42)

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| edge-A | site | 8.8 | 86.1 | 94.7 |
| edge-B | site | 4.3 | 69.6 | 94.7 |
| core-1 | site | 7.5 | 87.2 | 164.6 |
| cloud-1 | site | 1.9 | 5.0 | 164.5 |
| gw-A / gw-B | gateway | 2.4 / 2.5 | 4.0 / 4.0 | 22.4 / 22.4 |
| orchestrator (leader) | service | 3.0 | 7.0 | 24.0 |
| registry | service | 1.4 | 7.9 | 22.1 |
| telemetry | service | 0.8 | 2.0 | 22.5 |

CPU 100 % = one core; site figures include their worker processes. Reserved shares (leader's view at the end) and link reservations are in `results/m12/*/summary.md`. Bandwidth is reserved, not measured on the wire: on localhost the transfer itself is not the constraint.

## 22.3 Telemetry interval (E2, seed 42)

| Interval Δ (ms) | Detection (s) | Model (k − ½)Δ + p/2 | MTTR mean (s) | MTTR max (s) | Failed tasks | Bus records/s |
|---|---|---|---|---|---|---|
| 250 | 0.63 | 0.68 | 0.73 | 1.04 | 0 | 14.7 |
| 500 | 1.36 | 1.30 | 1.57 | 1.89 | 0 | 7.3 |
| 1000 | 2.36 | 2.55 | 2.51 | 2.59 | 0 | 3.6 |
| 2000 | 5.42 | 5.05 | 5.48 | 5.52 | **6** | 1.8 |

Detection and MTTR are linear in Δ (MTTR ≈ 2.7 Δ + 0.1 s); MTTR exceeds detection by only 0.1–0.2 s, so the failover itself is cheap and **the telemetry interval is the dominant term**. Telemetry load is exactly N_sites/Δ. The hypothesis holds. With Δ = 2 s, detection (5.4 s) outlasted the gateways' 5 s retry budget, and 6 tasks failed before the move completed: failure transparency holds only while the retry budget exceeds k·Δ plus the failover time. That is a concrete configuration rule: the operator can lengthen Δ to save telemetry traffic only up to (retry budget − failover time) / k.

# 23. Reliability evaluation

## 23.1 Baseline vs proposed (E1, same seeds)

| Metric | Baseline (S6 behaviour) | Proposed (S12) |
|---|---|---|
| Instances on the crashed site | 8 | 8 |
| Detection after crash | none (registry marks SUSPECT after 3 s, nobody acts) | 1.39 ± 0.06 s |
| Instances moved / restored | 0 / 0 | 8 / 8 |
| MTTR per instance | ∞ (not restarted even after the site came back) | 1.59 ± 0.07 s |
| Failed tasks to those instances after the crash | 280.7 ± 10.4 | 0 |
| Their task success after the crash | 0 % | 100 % |
| Availability seen by all users (tasks ok) | 54.7 ± 1.0 % | 100.0 % |
| Throughput (successful tasks/s) | 28.3 ± 1.4 | 53.8 ± 1.2 |
| Latency mean / p95 (successful tasks) | 22.5 / 56.8 ms | 25.8 / 56.5 ms |
| Raft re-election | 0.52 ± 0.09 s | 0.48 ± 0.10 s |

The baseline's availability depends on how long the run continues after the crash (here about 20 s); it would keep falling, because in S6 nothing ever recreates an instance whose site died (the restarted site comes back empty; only 2PC parts are recovered from the WAL). The proposed system's availability is 100 % in these runs because the gateway's 5 s retry budget exceeds the 1.59 s MTTR.

## 23.2 Other failures (E1, proposed)

| Failure | Detection | Recovery | Service impact |
|---|---|---|---|
| Raft leader killed | election timeout | new leader in 0.48 ± 0.10 s | admission during the election succeeded after 558 ± 85 ms; no admitted instance lost; replicas identical at the end (3 of 3 runs) |
| DataNode killed | 3.03 s | re-replication complete at 3.03 s (6 chunks) | snapshot read during the outage succeeded (1.6 ms, 1 replica failover) |
| Deadlock | 1 round of the detector (200 ms, stable twice) | victim aborted | both requests answered in 511 ms |

## 23.3 Availability across milestones

| Source | Configuration | Availability | MTTR |
|---|---|---|---|
| M5 (live, coordinator killed under load) | 2PC + Raft(3) | 0.970 | 0.64 s |
| M5 | single coordinator | 0.705 | 6.47 s |
| M7 (model, MTBF 4 000 s) | single node + restart | 98.17 % | 82 s |
| M7 (model) | majority quorum n = 3 | 99.87 % | 5.1 s |
| **S12 (live, site crash)** | **telemetry failover** | **100 % of tasks** | **1.59 s** |
| S12 (live, site crash) | S6 baseline | 54.7 % of tasks (falling) | not recovered |

# 24. Scalability evaluation

Live, from earlier milestones on the same code:

* **Compute (M3):** 1 → 4 identical sites gave 39 → 79 → 115 → 158 tasks/s (98–101 % efficiency).
* **Control plane (M3):** admission with 1 024 sites 1.27 s → 33 ms after the site-list fix; registry ≈ 2 500 heartbeats/s per core.
* **Coordination (M4):** Raft messages and leader work grow linearly with replicas; commit = 2 × delay to the closest majority (core + edge + cloud: 12.5 ms; leader in the cloud: 43 ms).

S12 additions:

* **Telemetry** grows as N_sites/Δ records/s: 8 sites at 500 ms → 16 records/s; 1 000 sites → 2 000 records/s, well within one Kafka partition, but the leader would then process 2 000 records/s; with 3 replicas consuming independently, broker reads triple. Partitioning by site keeps per-site order at any scale.
* **Failover** costs ≈ 3 ms per instance at the leader (20 ms for 8), dominated by one Raft commit each; batching moves into one log entry would make it O(1) commits per failed site.
* **DFS** metadata is one NameNode (a single point of failure, see §28).

Model (E4, `capstone/results/rm_tables.md`, 10 seeds): doubling the nodes (k = 2) cut the proposed policy's QoS violation from 13.3 % to 9.1 % and lost sessions from 38 to 8, while the baseline stayed at about 36 % and 111 lost sessions, because the baseline's problem is stale information, not capacity. Control messages scale with nodes (7/s per k for polling, 27/s per k for telemetry).

# 25. Failure analysis

## 25.1 Failure → detection → recovery → restoration (the defence's Part E)

```
t = 14.5 s  CRASH     cloud-1 killed (SIGKILL), 8 instances on it
t = 15.9 s  DETECTED  leader: no telemetry from cloud-1 for 3 × 500 ms
t = 15.9 s  FAILOVER  8 MOVE commands committed, instances started on core-1, routes republished (26 ms)
t ≈ 16.1 s  RESTORED  first successful task per moved instance; mean MTTR 1.57 s; 0 errors seen by users
t = 19.9 s  REPAIR    cloud-1 restarted; telemetry resumes 0.8 s later; site usable again
```

(`results/m12/scenario-logbus-seed42/timeline.txt`; the other two failures follow in the same file.)

## 25.2 Failure-driven engineering log (Milestone 12)

| Question | Response |
|---|---|
| What changed? | DFS services and snapshots; state store; event bus with Kafka client; site telemetry; telemetry failover with `MOVE`; failure-transparent gateways; integrated scenario, baseline, sweeps, live mode; Compose with Kafka; tests. |
| What failed? | (1) **Integration itself.** The Week 11–12 prototype (`Practical3/theme3`) had been built from scratch beside TeleRM instead of in it, so the course's components never ran together. (2) **The local launcher stopped everything when one service died**, so the first live crash test brought the whole system down. (3) **A service that started before Kafka was reachable would have lost its telemetry loop for good**: the Kafka constructor raises when the broker is not ready and the task ended silently. (4) **Jitter looked 12× worse in the proposed system.** (5) The first three proposed runs predated two output fields, so the tables mixed code versions. |
| Why did it fail? | (1) Each week's work was organised as a separate submission folder, and the M11/M12 work started without the evolving code. (2) `deploy local` treated any process exit as "the run is over", which was right for experiments and wrong for fault injection. (3) Startup ordering across services was never exercised against an external broker. (4) The mean of per-flow jitter included the failover transient: one task held for 1.3 s by the gateway retry and the step from cloud to core latency. (5) Running experiments while still adding measurements. |
| How was it fixed? | (1) S12 is built on the S6 code base; the M11/M12 ideas were re-implemented as TeleRM services that use its RPC, naming and Raft. (2) The launcher keeps running and reports the exit. (3) `connect_bus` retries until the broker answers, for sites and replicas. (4) Report both whole-run and steady-state jitter (1.9 ms) and explain the difference. (5) Reran all proposed seeds on the final code; `analyze_m12.py` reads only result files. |
| What alternative was considered? | (a) Detect site failure from registry heartbeats instead of telemetry: one detector fewer, but heartbeats carry no load, and the brief asked for a Kafka aspect, which telemetry is. (b) A hot-standby replica per instance (M9/M10 code base): recovery without re-placement, but it doubles reserved capacity; S12 re-places on demand. (c) Storing snapshots in the Raft log itself: simpler but the log would grow without compaction; the DFS keeps them outside. (d) Running Kafka for the simulation as well: impossible in the build environment; the stand-in keeps the same semantics. |
| What was learned? | Integration is a property that has to be tested by one run that crosses every component; separately passing milestones did not add up to a system. Failure transparency moves cost from errors to latency, so jitter must be read together with availability. The telemetry interval, not the failover algorithm, sets the recovery time. |

# 26. Baseline comparison

Two baselines, at two levels:

1. **Live baseline (E1).** The S6 system (registry liveness, Raft, 2PC, deadlock handling; no telemetry failover, no gateway retry), run with the same processes, workload, seeds and failures. §23.1: 0 of 8 instances restored and 281 failed tasks, against 8 of 8 restored in 1.59 s and 0 failed tasks.
2. **Model baseline (E4).** Allocation from RPC polling every 2 s, no failover. At the default load the proposed policy cut QoS violation from 35.7 % to 13.3 % (paired difference −22.4 ± 1.4 pp), raised acceptance from 84.5 % to 95.3 %, and cut sessions lost from 120 to 38. The "Kafka view only" policy (fresh telemetry, no failover) was **not** better than the baseline on QoS (38.5 %): a fresher view alone admits more and overloads more. At saturation (720 users) the proposed policy was 3 pp worse on QoS: with every node full, failover and rebalancing have nowhere to go.

**Existing method ≠ implementation ≠ contribution** (as the brief asks):

| | |
|---|---|
| Existing methods used | Raft, 2PC, RAG deadlock detection, Lamport clocks, HDFS-style replication, CAS, Kafka consumer groups |
| Our implementation | all of the above, implemented in TeleRM and integrated (S1–S12) |
| Our contribution | using **one telemetry stream** for both the leader's load view and its failure detector, acting **only through the Raft log** (MOVE) so failover is consistent across coordinator crashes, and making it **invisible to users** through route republication and gateway retry; plus the measured relation MTTR ≈ 2.7 Δ + 0.1 s that tells an operator how to set Δ |

# 27. Proposed improvement

The improvement the brief asks for ("improved fault recovery", "edge-aware task placement", "improved service migration") is the S12 failover path:

1. Sites publish load on a Kafka topic, keyed by site.
2. Every orchestrator replica consumes it with its own group, so any new leader starts with a current view.
3. The leader declares a site failed after k missed periods and re-places each of its instances with the tier-aware policy, inside each instance's latency budget.
4. Each move is a replicated `MOVE` command: consistent, durable, and safe across a leader change.
5. The instance is started on the new site with its remaining holding time, and its route is republished; gateways retry across the move.

Evidence: §23.1 (live, 3 seeds), §22.3 (interval trade-off), §26 (model, 10 seeds, nine factors).

# 28. Limitations

1. **Apache Kafka itself not run.** The Kafka path was verified on Tansu, a Kafka-wire-protocol broker (§10.4), not on the Apache Kafka broker, and with one broker only, so Kafka's own replication and failover are not part of these results.
2. **One machine.** All processes share 2 vCPUs on localhost; link delays are emulated in software. Absolute latencies and CPU numbers describe this host, not a telecom network.
3. **Single points of failure remain:** the registry, the NameNode, the state store and the stand-in broker are single processes. Raft protects only the orchestrator. Replicating the registry (it is small) through the same Raft group is the next step.
4. **Failover covers single-instance sessions.** Parts of 2PC chains on a failed site are recovered by the S5 WAL when the site returns, not re-placed. Instances whose latency budget fits only the failed site (an edge DU) are lost; none were in these runs because the victim was the cloud site, which is the realistic failure domain for moved services.
5. **False suspicion.** A site that is alive but cannot publish telemetry (broker partition) would be failed over while still serving. There is no fencing of the old site's instances yet; the M9/M10 code base had site self-fencing through a lease, which S12 does not port.
6. **No move-back.** After the crashed site returns, moved instances stay where they were placed.
7. **M8 and the factor sweeps are models.** The nine-factor capstone sweep runs on the discrete-event model, not on the live system.
8. **M9/M10 features not ported:** hierarchical names with generations, standby replicas, SQLite control-plane persistence, migration on demand (S12 migrates only on failure).
9. **Raft has no log compaction**; the DFS snapshots are not yet used to truncate the log.
10. **Bandwidth** is accounted by reservation, not measured on the wire.
11. **The research paper** (brief §12) is not part of this report.

# 29. Future work

* Run the scenario on Apache Kafka (§10.4) and on several machines, with the brief's oral-defence demo using `docker compose` + `m12_run.py live`.
* Put the registry and the NameNode metadata into Raft (or replicate them with their own Raft groups) to remove the remaining single points of failure.
* Fence a suspected site (lease from the leader, as in M9/M10) before moving its instances; add a second, independent liveness signal (registry heartbeats) to reduce false suspicion.
* Batch a failed site's moves into one Raft entry; move instances back (rebalance) when the site recovers, gated by migration cost (the model showed the gain shrinks with large session state).
* Use DFS snapshots for Raft log compaction and for bootstrapping a replaced replica.
* Overload-aware admission control: the model shows the proposed policy loses its advantage at saturation.

# 30. Conclusion

S12 is one system in which every course topic is a running component: distributed processing on edge, core and cloud sites; a microservice architecture found by name; Raft and Lamport clocks for coordination; 2PC for atomic chains; deadlock detection for concurrency; failure detection and failover for fault tolerance; location and failure transparency at the gateways; RPC throughout; a shared state store; and a replicated file system, with one telemetry aspect on Kafka. One scripted run exercises all of them, crashes a site, the coordinator leader and a storage node, and ends consistent: identical replicas, routes that match the replicated table, and no lost shared-state updates.

The contribution beyond the S6 baseline is measured on the live system: with telemetry-driven failover through the Raft log and failure-transparent gateways, all 8 instances of a crashed site were back in 1.59 s with no error seen by any user, where the baseline lost them for good. The recovery time is set by the telemetry interval (MTTR ≈ 2.7 Δ + 0.1 s), which gives the operator a direct dial between recovery speed and monitoring traffic.

---

## References

Birrell, A. D., & Nelson, B. J. (1984). Implementing remote procedure calls. *ACM TOCS*, 2(1).
Chandra, T. D., & Toueg, S. (1996). Unreliable failure detectors for reliable distributed systems. *JACM*, 43(2).
Coffman, E. G., Elphick, M., & Shoshani, A. (1971). System deadlocks. *ACM Computing Surveys*, 3(2).
ETSI GS NFV 002 (Architectural framework) and ETSI GS MEC 003 (MEC framework and reference architecture).
Ghemawat, S., Gobioff, H., & Leung, S.-T. (2003). The Google file system. *SOSP*.
Gray, J. (1978). Notes on data base operating systems. In *Operating Systems: An Advanced Course*, Springer.
Gray, J., & Lamport, L. (2006). Consensus on transaction commit. *ACM TODS*, 31(1).
Kreps, J., Narkhede, N., & Rao, J. (2011). Kafka: a distributed messaging system for log processing. *NetDB*.
Lamport, L. (1978). Time, clocks, and the ordering of events in a distributed system. *CACM*, 21(7).
Li, K., & Hudak, P. (1989). Memory coherence in shared virtual memory systems. *ACM TOCS*, 7(4).
Ongaro, D., & Ousterhout, J. (2014). In search of an understandable consensus algorithm. *USENIX ATC*.
Rosenkrantz, D. J., Stearns, R. E., & Lewis, P. M. (1978). System level concurrency control for distributed database systems. *ACM TODS*, 3(2).
Shvachko, K., Kuang, H., Radia, S., & Chansler, R. (2010). The Hadoop distributed file system. *MSST*.
Skeen, D. (1981). Nonblocking commit protocols. *SIGMOD*.

## Appendix A – Oral defence map

| Part | Where |
|---|---|
| A Theory | §5, §8, §9 |
| B Architecture | §6, §7, M3/M8 results in §24 and §6 |
| C Algorithms | §8, §9, §11, §12 |
| D Working system | `python m12_run.py scenario` (45 s, prints the timeline) or `docker compose up -d --build` + `docker compose run --rm loadgen python m12_run.py live --registry registry:8010` |
| E Deliberate failure | Kafka demo: `cd kafka_demo && docker compose up -d --build`, `docker compose logs -f monitor`, then `docker compose kill site-cloud-1` and `start` (§10.5); or live mode: `docker compose kill cloud-1` (watch "failed sites", "last failover", instances per site), then `docker compose start cloud-1`; or the scenario's three crashes |
| F Quantitative evaluation | §22–§24 |
| G Contribution | §26, §27 |

## Appendix B – Result files

| File | Content |
|---|---|
| `results/m12/m12_tables.md` | all tables of §22–§23 (generated) |
| `results/m12/scenario-logbus-seed{42,7,2026}/` | proposed runs: `scenario.json`, `summary.md`, `timeline.txt`, `tasks.json`, `logs/` |
| `results/m12/scenario-baseline-logbus-seed{42,7,2026}/` | baseline runs |
| `results/m12/sweep-telemetry-{250,1000,2000}ms/` | E2 |
| `results/m12/dsm/` | E3 |
| `capstone/results/` | E4 model sweeps and M11 benchmarks |
