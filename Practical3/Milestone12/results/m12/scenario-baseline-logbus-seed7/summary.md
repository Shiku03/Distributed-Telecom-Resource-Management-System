# TeleRM S12 integrated scenario

Seed 7, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 17 services registered by name | lookup 0.38 ms mean, 0.668 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o1 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.174 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 2.862 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected None s, None moved / None lost, MTTR None s, 269 errors seen by users |
| M4 Leader crash | kill orch-o1 | new leader orch-o3 in 0.57 s; admission during election ACCEPTED (679.112 ms) |
| M12 Storage | 8 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 2.545 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 869 = sum of gateways 869; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 29.0 |
| Tasks sent / succeeded | 1560 / 869 |
| Throughput (tasks/s) | 30.0 |
| Latency mean / p50 / p95 / p99 (ms) | 22.91 / 12.191 / 56.782 / 58.364 |
| Jitter, mean per flow (ms) | 0.938 |
| Loss (%) | 44.295 |
| Availability seen by users (% tasks ok) | 55.705 |
| Tasks that needed a gateway retry | 0 |
| MTTR after site crash, mean / max (s) | None / None |
| Raft re-election (s) | 0.57 |
| Telemetry delay on the bus, mean / p95 (ms) | None / None |
| Telemetry records consumed by the leader | 0 |
| DFS snapshot write mean (ms) | 3.88 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 310 | 55.391 | 57.73 |
| core | 130 | 13.215 | 15.045 |
| edge | 429 | 2.376 | 3.562 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 2.5 | 6.0 | 164.4 |
| core-1 | site | 4.3 | 85.7 | 164.5 |
| edge-A | site | 7.5 | 84.1 | 94.8 |
| edge-B | site | 4.0 | 81.4 | 94.7 |
| gw-A | gateway | 2.5 | 4.0 | 22.5 |
| gw-B | gateway | 2.6 | 4.0 | 22.5 |
| orchestrator | service | 2.3 | 6.0 | 23.8 |
| registry | service | 2.0 | 7.9 | 22.1 |
| telemetry | service | 0.7 | 2.0 | 22.5 |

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
| orch-o1 | follower | 0 | None | 162 |
| orch-o2 | follower | 0 | None | 710 |
| orch-o3 | leader | 1 | 66.72 | 921 |

## Timeline

```
[t=   0.0s]       mode: baseline (S6 behaviour: no telemetry failover, no gateway retry)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.2s] >>> == M10 naming: every service registered by name in the registry
[t=   1.2s]          datanode : dn-1, dn-2, dn-3
[t=   1.2s]          gateway  : gw-A, gw-B
[t=   1.2s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, orchestrator, statestore, telemetry
[t=   1.2s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.3s]          name resolution: 300 lookups, mean 0.380 ms, p95 0.668 ms
[t=   1.3s] >>> == M4 coordination: Raft leader orch-o1 (term 1) of orch-o1, orch-o2, orch-o3
[t=   1.3s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   1.3s]          chain T00001: COMMITTED across edge-A + core-1 in 4.2 ms
[t=   3.8s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   4.3s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 467 ms
[t=   5.8s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   5.8s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   5.8s]          core-1   S00005:UPF
[t=   5.8s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   5.8s]          edge-B   S00002:vRAN-DU
[t=   5.8s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  13.8s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  13.8s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  17.8s] !!!    baseline: nobody moves the instances; their users depend on the site coming back
[t=  21.8s] +++    no instance restored
[t=  21.8s] +++    REPAIR: restarting cloud-1
[t=  22.1s] +++    cloud-1 telemetry resumed 0.27 s after restart; site usable again
[t=  24.1s] >>> == M4 leader crash: kill Raft leader orch-o1 (term 1)
[t=  24.1s] !!!    CRASH: orch-o1 killed
[t=  24.8s] >>>    NEW LEADER orch-o3 (term 2) after 0.57 s; admission sent during the election: ACCEPTED after 679 ms
[t=  27.8s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  27.8s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o3-00001.json on dn-1, dn-3
[t=  27.8s] !!!    CRASH: DataNode dn-1 killed
[t=  27.8s] >>>    snapshot read back after the crash in 1.9 ms (1 replica failover); content identical: True; state hash 9b0a1b9047dcb0f2
[t=  30.3s] +++    NameNode declared dn-1 dead after 2.44 s; re-replication complete after 2.55 s (6 chunks copied)
[t=  37.3s] >>> == consistency checks
[t=  37.3s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:9b0a1b90@29, orch-o2:9b0a1b90@29, orch-o3:9b0a1b90@29)
[t=  37.3s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  37.3s]          shared usage accounting (CAS): total 869, sum per gateway 869, sum per instance 869, tasks the clients saw succeed 869
[t=  37.3s]          throughput 30.0 tasks/s, latency mean 22.91 ms (p95 56.782), jitter 0.938 ms, loss 44.295 %, telemetry delay None ms (None)
```
