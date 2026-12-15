# TeleRM S12 integrated scenario

Seed 42, policy `tier_aware`, telemetry bus: kafka (Tansu 0.6.0, Kafka wire protocol at 127.0.0.1:29092), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 16 services registered by name | lookup 1.362 ms mean, 6.117 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o1 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.675 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 5.244 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 1.478 s, 8 moved / 0 lost, MTTR 1.58 s, 0 errors seen by users |
| M4 Leader crash | kill orch-o1 | new leader orch-o3 in 0.36 s; admission during election ACCEPTED (505.948 ms) |
| M12 Storage | 8 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 2.552 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1443 = sum of gateways 1443; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 27.0 |
| Tasks sent / succeeded | 1443 / 1443 |
| Throughput (tasks/s) | 53.4 |
| Latency mean / p50 / p95 / p99 (ms) | 26.084 / 13.791 / 56.594 / 58.228 |
| Jitter, mean per flow (ms) | 16.564 |
| Loss (%) | 0.0 |
| Availability seen by users (% tasks ok) | 100.0 |
| Tasks that needed a gateway retry | 8 |
| MTTR after site crash, mean / max (s) | 1.58 / 1.672 |
| Raft re-election (s) | 0.36 |
| Telemetry delay on the bus, mean / p95 (ms) | 35.362 / 91.165 |
| Telemetry records consumed by the leader | 261 |
| DFS snapshot write mean (ms) | 3.48 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 923 | 37.896 | 56.882 |
| core | 119 | 13.224 | 14.699 |
| edge | 401 | 2.714 | 4.572 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 2.9 | 12.9 | 177.3 |
| core-1 | site | 8.7 | 81.9 | 177.3 |
| edge-A | site | 9.6 | 87.1 | 107.4 |
| edge-B | site | 5.0 | 83.8 | 107.5 |
| gw-A | gateway | 2.4 | 4.0 | 22.4 |
| gw-B | gateway | 2.5 | 4.0 | 22.4 |
| orchestrator | service | 6.8 | 22.9 | 37.9 |
| registry | service | 1.4 | 7.9 | 22.0 |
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
| orch-o1 | follower | 0 | None | 162 |
| orch-o2 | follower | 0 | None | 689 |
| orch-o3 | leader | 1 | 42.416 | 900 |

## Timeline

```
[t=   0.1s]       mode: proposed (S12)
[t=   0.1s]       starting 16 services as separate OS processes (telemetry bus: Kafka broker at 127.0.0.1:29092)
[t=   1.5s] >>> == M10 naming: every service registered by name in the registry
[t=   1.5s]          datanode : dn-1, dn-2, dn-3
[t=   1.5s]          gateway  : gw-A, gw-B
[t=   1.5s]          service  : namenode, orch-o1, orch-o2, orch-o3, orchestrator, statestore, telemetry
[t=   1.5s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.9s]          name resolution: 300 lookups, mean 1.362 ms, p95 6.117 ms
[t=   1.9s] >>> == M4 coordination: Raft leader orch-o1 (term 1) of orch-o1, orch-o2, orch-o3
[t=   2.5s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via kafka
[t=   2.5s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   2.5s]          chain T00001: COMMITTED across edge-A + core-1 in 4.7 ms
[t=   5.0s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   5.4s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 436 ms
[t=   6.9s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   7.0s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   7.0s]          core-1   S00005:UPF
[t=   7.0s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   7.0s]          edge-B   S00002:vRAN-DU
[t=   7.0s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  15.0s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  15.0s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  16.5s] >>>    DETECTED by orch-o1: no telemetry from cloud-1 for 3 x 500 ms
[t=  16.5s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 23 ms
[t=  20.5s] +++    service restored for 8/8 instances; MTTR mean 1.58 s; errors seen by users 0 of 154 tasks
[t=  20.5s] +++    REPAIR: restarting cloud-1
[t=  21.4s] +++    cloud-1 telemetry resumed 0.92 s after restart; site usable again
[t=  23.4s] >>> == M4 leader crash: kill Raft leader orch-o1 (term 1)
[t=  23.4s] !!!    CRASH: orch-o1 killed
[t=  23.9s] >>>    NEW LEADER orch-o3 (term 2) after 0.36 s; admission sent during the election: ACCEPTED after 506 ms
[t=  26.9s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  26.9s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o3-00001.json on dn-1, dn-3
[t=  26.9s] !!!    CRASH: DataNode dn-1 killed
[t=  26.9s] >>>    snapshot read back after the crash in 1.9 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  29.5s] +++    NameNode declared dn-1 dead after 2.55 s; re-replication complete after 2.55 s (6 chunks copied)
[t=  36.5s] >>> == consistency checks
[t=  36.5s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  36.5s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  36.5s]          shared usage accounting (CAS): total 1443, sum per gateway 1443, sum per instance 1443, tasks the clients saw succeed 1443
[t=  36.5s]          throughput 53.4 tasks/s, latency mean 26.084 ms (p95 56.594), jitter 16.564 ms, loss 0.0 %, telemetry delay 35.362 ms (kafka)
```
