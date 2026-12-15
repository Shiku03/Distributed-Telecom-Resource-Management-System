# TeleRM S12 integrated scenario

Seed 42, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 16 services registered by name | lookup 0.291 ms mean, 0.404 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o1 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.756 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 3.842 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 0.631 s, 8 moved / 0 lost, MTTR 0.73 s, 0 errors seen by users |
| M4 Leader crash | kill orch-o1 | new leader orch-o3 in 0.757 s; admission during election ACCEPTED (806.338 ms) |
| M12 Storage | 7 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 3.059 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1452 = sum of gateways 1452; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 26.5 |
| Tasks sent / succeeded | 1452 / 1452 |
| Throughput (tasks/s) | 54.7 |
| Latency mean / p50 / p95 / p99 (ms) | 22.323 / 13.966 / 56.474 / 59.624 |
| Jitter, mean per flow (ms) | 7.948 |
| Loss (%) | 0.0 |
| Availability seen by users (% tasks ok) | 100.0 |
| Tasks that needed a gateway retry | 8 |
| MTTR after site crash, mean / max (s) | 0.73 / 1.036 |
| Raft re-election (s) | 0.757 |
| Telemetry delay on the bus, mean / p95 (ms) | 52.038 / 96.759 |
| Telemetry records consumed by the leader | 520 |
| DFS snapshot write mean (ms) | 4.31 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 930 | 32.009 | 56.918 |
| core | 127 | 13.115 | 14.616 |
| edge | 395 | 2.479 | 3.635 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 2.2 | 8.0 | 164.4 |
| core-1 | site | 7.4 | 86.6 | 164.6 |
| edge-A | site | 8.8 | 88.5 | 94.7 |
| edge-B | site | 4.6 | 46.6 | 94.7 |
| gw-A | gateway | 2.4 | 4.0 | 22.4 |
| gw-B | gateway | 2.6 | 5.0 | 22.4 |
| orchestrator | service | 2.9 | 6.0 | 24.0 |
| registry | service | 1.3 | 6.0 | 22.1 |
| telemetry | service | 0.8 | 2.0 | 22.4 |

Reserved share of capacity at the end (leader's replicated view):

| Site | CPU | Memory | Bandwidth |
|---|---|---|---|
| cloud-1 | 0.01 | 0.00 | 0.00 |
| core-1 | 0.56 | 0.21 | 0.10 |
| edge-A | 0.62 | 0.25 | 0.35 |
| edge-B | 0.88 | 0.38 | 0.25 |

Link bandwidth reserved: edge-A<->core-1 0.80, edge-B<->core-1 0.18, edge-A<->edge-B 0.50, core-1<->cloud-1 0.00

Coordination overhead (Raft):

| Replica | Role | Commits | Commit ms mean | Messages sent |
|---|---|---|---|---|
| orch-o1 | follower | 0 | None | 297 |
| orch-o2 | follower | 0 | None | 1017 |
| orch-o3 | leader | 1 | 42.38 | 1248 |

## Timeline

```
[t=   0.0s]       mode: proposed (S12)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.1s] >>> == M10 naming: every service registered by name in the registry
[t=   1.1s]          datanode : dn-1, dn-2, dn-3
[t=   1.1s]          gateway  : gw-A, gw-B
[t=   1.1s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, statestore, telemetry
[t=   1.1s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.2s]          name resolution: 300 lookups, mean 0.291 ms, p95 0.404 ms
[t=   1.2s] >>> == M4 coordination: Raft leader orch-o1 (term 1) of orch-o1, orch-o2, orch-o3
[t=   1.6s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via logbus
[t=   1.6s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   1.6s]          chain T00001: COMMITTED across edge-A + core-1 in 4.8 ms
[t=   4.1s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   4.6s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 494 ms
[t=   6.1s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   6.2s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   6.2s]          core-1   S00005:UPF
[t=   6.2s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   6.2s]          edge-B   S00002:vRAN-DU
[t=   6.2s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  14.2s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  14.2s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  14.8s] >>>    DETECTED by orch-o1: no telemetry from cloud-1 for 3 x 250 ms
[t=  14.8s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 12 ms
[t=  18.8s] +++    service restored for 8/8 instances; MTTR mean 0.73 s; errors seen by users 0 of 149 tasks
[t=  18.8s] +++    REPAIR: restarting cloud-1
[t=  19.4s] +++    cloud-1 telemetry resumed 0.62 s after restart; site usable again
[t=  21.4s] >>> == M4 leader crash: kill Raft leader orch-o1 (term 1)
[t=  21.4s] !!!    CRASH: orch-o1 killed
[t=  22.3s] >>>    NEW LEADER orch-o3 (term 3) after 0.76 s; admission sent during the election: ACCEPTED after 806 ms
[t=  25.3s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  25.3s]          7 snapshots written; latest /telerm/snapshots/alloc-t003-o3-00001.json on dn-1, dn-2
[t=  25.3s] !!!    CRASH: DataNode dn-1 killed
[t=  25.3s] >>>    snapshot read back after the crash in 1.4 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  28.3s] +++    NameNode declared dn-1 dead after 3.06 s; re-replication complete after 3.06 s (5 chunks copied)
[t=  35.2s] >>> == consistency checks
[t=  35.2s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  35.3s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  35.3s]          shared usage accounting (CAS): total 1452, sum per gateway 1452, sum per instance 1452, tasks the clients saw succeed 1452
[t=  35.3s]          throughput 54.7 tasks/s, latency mean 22.323 ms (p95 56.474), jitter 7.948 ms, loss 0.0 %, telemetry delay 52.038 ms (logbus)
```
