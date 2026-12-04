# TeleRM S12 integrated scenario

Seed 7, policy `tier_aware`, telemetry bus: kafka (Tansu 0.6.0, Kafka wire protocol at 127.0.0.1:29092), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 16 services registered by name | lookup 1.061 ms mean, 4.35 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o2 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 5.1 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 5.647 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 1.354 s, 8 moved / 0 lost, MTTR 1.569 s, 0 errors seen by users |
| M4 Leader crash | kill orch-o2 | new leader orch-o1 in 0.504 s; admission during election ACCEPTED (657.065 ms) |
| M12 Storage | 8 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 3.367 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1540 = sum of gateways 1540; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 28.1 |
| Tasks sent / succeeded | 1540 / 1540 |
| Throughput (tasks/s) | 54.9 |
| Latency mean / p50 / p95 / p99 (ms) | 26.775 / 14.283 / 56.514 / 58.164 |
| Jitter, mean per flow (ms) | 14.668 |
| Loss (%) | 0.0 |
| Availability seen by users (% tasks ok) | 100.0 |
| Tasks that needed a gateway retry | 8 |
| MTTR after site crash, mean / max (s) | 1.569 / 1.788 |
| Raft re-election (s) | 0.504 |
| Telemetry delay on the bus, mean / p95 (ms) | 34.954 / 58.075 |
| Telemetry records consumed by the leader | 269 |
| DFS snapshot write mean (ms) | 3.24 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 1023 | 37.588 | 57.008 |
| core | 134 | 13.421 | 16.667 |
| edge | 383 | 2.563 | 4.227 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 3.1 | 11.9 | 177.3 |
| core-1 | site | 8.6 | 93.2 | 177.3 |
| edge-A | site | 9.2 | 86.4 | 107.4 |
| edge-B | site | 4.6 | 78.2 | 107.4 |
| gw-A | gateway | 2.3 | 4.0 | 22.5 |
| gw-B | gateway | 2.5 | 4.0 | 22.5 |
| orchestrator | service | 6.4 | 19.9 | 37.9 |
| registry | service | 1.3 | 6.9 | 22.0 |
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
| orch-o1 | leader | 1 | 41.675 | 1323 |
| orch-o2 | follower | 0 | None | 292 |
| orch-o3 | follower | 0 | None | 492 |

## Timeline

```
[t=   0.1s]       mode: proposed (S12)
[t=   0.1s]       starting 16 services as separate OS processes (telemetry bus: Kafka broker at 127.0.0.1:29092)
[t=   1.4s] >>> == M10 naming: every service registered by name in the registry
[t=   1.4s]          datanode : dn-1, dn-2, dn-3
[t=   1.4s]          gateway  : gw-A, gw-B
[t=   1.4s]          service  : namenode, orch-o1, orch-o2, orch-o3, orchestrator, statestore, telemetry
[t=   1.4s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.7s]          name resolution: 300 lookups, mean 1.061 ms, p95 4.350 ms
[t=   1.7s] >>> == M4 coordination: Raft leader orch-o2 (term 1) of orch-o1, orch-o2, orch-o3
[t=   2.3s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via kafka
[t=   2.3s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   2.4s]          chain T00001: COMMITTED across edge-A + core-1 in 5.1 ms
[t=   4.9s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   5.4s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 567 ms
[t=   6.9s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   7.0s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   7.0s]          core-1   S00005:UPF
[t=   7.0s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   7.0s]          edge-B   S00002:vRAN-DU
[t=   7.0s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  15.0s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  15.0s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  16.3s] >>>    DETECTED by orch-o2: no telemetry from cloud-1 for 3 x 500 ms
[t=  16.4s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 22 ms
[t=  20.4s] +++    service restored for 8/8 instances; MTTR mean 1.57 s; errors seen by users 0 of 145 tasks
[t=  20.4s] +++    REPAIR: restarting cloud-1
[t=  21.3s] +++    cloud-1 telemetry resumed 0.94 s after restart; site usable again
[t=  23.3s] >>> == M4 leader crash: kill Raft leader orch-o2 (term 1)
[t=  23.4s] !!!    CRASH: orch-o2 killed
[t=  24.0s] >>>    NEW LEADER orch-o1 (term 2) after 0.50 s; admission sent during the election: ACCEPTED after 657 ms
[t=  27.0s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  27.0s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o1-00001.json on dn-1, dn-3
[t=  27.0s] !!!    CRASH: DataNode dn-1 killed
[t=  27.0s] >>>    snapshot read back after the crash in 1.8 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  30.4s] +++    NameNode declared dn-1 dead after 3.37 s; re-replication complete after 3.37 s (6 chunks copied)
[t=  37.6s] >>> == consistency checks
[t=  37.6s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  37.6s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  37.6s]          shared usage accounting (CAS): total 1540, sum per gateway 1540, sum per instance 1540, tasks the clients saw succeed 1540
[t=  37.6s]          throughput 54.9 tasks/s, latency mean 26.775 ms (p95 56.514), jitter 14.668 ms, loss 0.0 %, telemetry delay 34.954 ms (kafka)
```
