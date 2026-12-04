# TeleRM S12 integrated scenario

Seed 2026, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 17 services registered by name | lookup 0.447 ms mean, 0.611 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o2 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 3.825 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 3.941 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected None s, None moved / None lost, MTTR None s, 289 errors seen by users |
| M4 Leader crash | kill orch-o2 | new leader orch-o3 in 0.425 s; admission during election ACCEPTED (532.834 ms) |
| M12 Storage | 8 snapshots, kill dn-2 | read after crash OK (1 failover), re-replicated in 2.548 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 818 = sum of gateways 818; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 29.6 |
| Tasks sent / succeeded | 1500 / 818 |
| Throughput (tasks/s) | 27.6 |
| Latency mean / p50 / p95 / p99 (ms) | 22.559 / 8.552 / 56.743 / 57.922 |
| Jitter, mean per flow (ms) | 0.974 |
| Loss (%) | 45.467 |
| Availability seen by users (% tasks ok) | 54.533 |
| Tasks that needed a gateway retry | 0 |
| MTTR after site crash, mean / max (s) | None / None |
| Raft re-election (s) | 0.425 |
| Telemetry delay on the bus, mean / p95 (ms) | None / None |
| Telemetry records consumed by the leader | 0 |
| DFS snapshot write mean (ms) | 3.4 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 287 | 55.246 | 57.429 |
| core | 120 | 13.177 | 15.086 |
| edge | 411 | 2.474 | 3.876 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 2.2 | 6.0 | 164.4 |
| core-1 | site | 4.7 | 94.7 | 164.5 |
| edge-A | site | 7.5 | 92.4 | 94.6 |
| edge-B | site | 3.8 | 84.3 | 94.7 |
| gw-A | gateway | 2.4 | 4.0 | 22.4 |
| gw-B | gateway | 2.5 | 4.0 | 22.5 |
| orchestrator | service | 2.3 | 5.0 | 23.8 |
| registry | service | 2.1 | 8.9 | 22.1 |
| telemetry | service | 0.8 | 2.0 | 22.5 |

Reserved share of capacity at the end (leader's replicated view):

| Site | CPU | Memory | Bandwidth |
|---|---|---|---|
| cloud-1 | 0.33 | 0.12 | 0.02 |
| core-1 | 0.08 | 0.03 | 0.04 |
| edge-A | 0.62 | 0.25 | 0.35 |
| edge-B | 0.38 | 0.12 | 0.15 |

Link bandwidth reserved: edge-A<->core-1 1.00, edge-B<->core-1 0.18, edge-A<->edge-B 0.00, core-1<->cloud-1 0.08

Coordination overhead (Raft):

| Replica | Role | Commits | Commit ms mean | Messages sent |
|---|---|---|---|---|
| orch-o1 | follower | 0 | None | 793 |
| orch-o2 | follower | 0 | None | 173 |
| orch-o3 | leader | 1 | 68.171 | 948 |

## Timeline

```
[t=   0.0s]       mode: baseline (S6 behaviour: no telemetry failover, no gateway retry)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.4s] >>> == M10 naming: every service registered by name in the registry
[t=   1.4s]          datanode : dn-1, dn-2, dn-3
[t=   1.4s]          gateway  : gw-A, gw-B
[t=   1.4s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, orchestrator, statestore, telemetry
[t=   1.4s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.5s]          name resolution: 300 lookups, mean 0.447 ms, p95 0.611 ms
[t=   1.5s] >>> == M4 coordination: Raft leader orch-o2 (term 1) of orch-o1, orch-o2, orch-o3
[t=   1.5s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   1.5s]          chain T00001: COMMITTED across edge-A + core-1 in 3.8 ms
[t=   4.0s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   4.4s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 388 ms
[t=   5.9s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   6.0s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   6.0s]          core-1   S00005:UPF
[t=   6.0s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   6.0s]          edge-B   S00002:vRAN-DU
[t=   6.0s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  14.0s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  14.0s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  18.0s] !!!    baseline: nobody moves the instances; their users depend on the site coming back
[t=  22.0s] +++    no instance restored
[t=  22.0s] +++    REPAIR: restarting cloud-1
[t=  22.3s] +++    cloud-1 telemetry resumed 0.25 s after restart; site usable again
[t=  24.3s] >>> == M4 leader crash: kill Raft leader orch-o2 (term 1)
[t=  24.3s] !!!    CRASH: orch-o2 killed
[t=  24.8s] >>>    NEW LEADER orch-o3 (term 2) after 0.42 s; admission sent during the election: ACCEPTED after 533 ms
[t=  27.8s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  27.8s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o3-00001.json on dn-2, dn-3
[t=  27.8s] !!!    CRASH: DataNode dn-2 killed
[t=  27.8s] >>>    snapshot read back after the crash in 2.0 ms (1 replica failover); content identical: True; state hash 9b0a1b9047dcb0f2
[t=  30.4s] +++    NameNode declared dn-2 dead after 2.55 s; re-replication complete after 2.55 s (6 chunks copied)
[t=  38.1s] >>> == consistency checks
[t=  38.1s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:9b0a1b90@29, orch-o2:9b0a1b90@29, orch-o3:9b0a1b90@29)
[t=  38.1s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  38.1s]          shared usage accounting (CAS): total 818, sum per gateway 818, sum per instance 818, tasks the clients saw succeed 818
[t=  38.1s]          throughput 27.6 tasks/s, latency mean 22.559 ms (p95 56.743), jitter 0.974 ms, loss 45.467 %, telemetry delay None ms (None)
```
