# TeleRM S12 integrated scenario

Seed 42, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 17 services registered by name | lookup 0.377 ms mean, 0.697 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o2 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.154 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 5.239 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 2.361 s, 8 moved / 0 lost, MTTR 2.514 s, 0 errors seen by users |
| M4 Leader crash | kill orch-o2 | new leader orch-o3 in 0.425 s; admission during election ACCEPTED (533.613 ms) |
| M12 Storage | 8 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 3.159 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1509 = sum of gateways 1509; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 29.4 |
| Tasks sent / succeeded | 1509 / 1509 |
| Throughput (tasks/s) | 51.3 |
| Latency mean / p50 / p95 / p99 (ms) | 31.543 / 13.915 / 56.715 / 58.942 |
| Jitter, mean per flow (ms) | 27.049 |
| Loss (%) | 0.0 |
| Availability seen by users (% tasks ok) | 100.0 |
| Tasks that needed a gateway retry | 8 |
| MTTR after site crash, mean / max (s) | 2.514 / 2.589 |
| Raft re-election (s) | 0.425 |
| Telemetry delay on the bus, mean / p95 (ms) | 52.891 / 96.726 |
| Telemetry records consumed by the leader | 141 |
| DFS snapshot write mean (ms) | 3.03 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 960 | 46.444 | 57.121 |
| core | 150 | 13.323 | 14.678 |
| edge | 399 | 2.54 | 3.781 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 2.1 | 6.0 | 164.4 |
| core-1 | site | 8.2 | 89.2 | 164.5 |
| edge-A | site | 8.8 | 85.2 | 94.6 |
| edge-B | site | 4.2 | 75.4 | 94.7 |
| gw-A | gateway | 2.4 | 4.0 | 22.3 |
| gw-B | gateway | 2.6 | 5.0 | 22.4 |
| orchestrator | service | 3.1 | 6.0 | 24.0 |
| registry | service | 1.4 | 7.9 | 22.1 |
| telemetry | service | 0.8 | 2.0 | 22.5 |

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
| orch-o1 | follower | 0 | None | 1180 |
| orch-o2 | follower | 0 | None | 312 |
| orch-o3 | leader | 1 | 72.921 | 1340 |

## Timeline

```
[t=   0.0s]       mode: proposed (S12)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.3s] >>> == M10 naming: every service registered by name in the registry
[t=   1.3s]          datanode : dn-1, dn-2, dn-3
[t=   1.3s]          gateway  : gw-A, gw-B
[t=   1.3s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, orchestrator, statestore, telemetry
[t=   1.3s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.4s]          name resolution: 300 lookups, mean 0.377 ms, p95 0.697 ms
[t=   1.4s] >>> == M4 coordination: Raft leader orch-o2 (term 1) of orch-o1, orch-o2, orch-o3
[t=   2.4s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via logbus
[t=   2.4s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   2.4s]          chain T00001: COMMITTED across edge-A + core-1 in 4.2 ms
[t=   4.9s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   5.4s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 475 ms
[t=   6.9s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   7.0s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   7.0s]          core-1   S00005:UPF
[t=   7.0s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   7.0s]          edge-B   S00002:vRAN-DU
[t=   7.0s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  15.0s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  15.0s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  17.4s] >>>    DETECTED by orch-o2: no telemetry from cloud-1 for 3 x 1000 ms
[t=  17.4s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 17 ms
[t=  21.4s] +++    service restored for 8/8 instances; MTTR mean 2.51 s; errors seen by users 0 of 145 tasks
[t=  21.4s] +++    REPAIR: restarting cloud-1
[t=  22.7s] +++    cloud-1 telemetry resumed 1.35 s after restart; site usable again
[t=  24.7s] >>> == M4 leader crash: kill Raft leader orch-o2 (term 1)
[t=  24.7s] !!!    CRASH: orch-o2 killed
[t=  25.3s] >>>    NEW LEADER orch-o3 (term 2) after 0.43 s; admission sent during the election: ACCEPTED after 534 ms
[t=  28.3s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  28.3s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o3-00001.json on dn-1, dn-3
[t=  28.3s] !!!    CRASH: DataNode dn-1 killed
[t=  28.3s] >>>    snapshot read back after the crash in 1.7 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  31.4s] +++    NameNode declared dn-1 dead after 3.16 s; re-replication complete after 3.16 s (6 chunks copied)
[t=  38.9s] >>> == consistency checks
[t=  38.9s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  38.9s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  38.9s]          shared usage accounting (CAS): total 1509, sum per gateway 1509, sum per instance 1509, tasks the clients saw succeed 1509
[t=  39.0s]          throughput 51.3 tasks/s, latency mean 31.543 ms (p95 56.715), jitter 27.049 ms, loss 0.0 %, telemetry delay 52.891 ms (logbus)
```
