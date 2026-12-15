# TeleRM S12 integrated scenario

Seed 42, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 16 services registered by name | lookup 0.317 ms mean, 0.464 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o1 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.62 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 3.911 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 1.359 s, 8 moved / 0 lost, MTTR 1.566 s, 0 errors seen by users |
| M4 Leader crash | kill orch-o1 | new leader orch-o2 in 0.401 s; admission during election ACCEPTED (513.51 ms) |
| M12 Storage | 8 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 3.062 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1469 = sum of gateways 1469; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 27.6 |
| Tasks sent / succeeded | 1469 / 1469 |
| Throughput (tasks/s) | 53.3 |
| Latency mean / p50 / p95 / p99 (ms) | 25.639 / 13.557 / 56.535 / 59.194 |
| Jitter, mean per flow (ms) | 16.958 |
| Loss (%) | 0.0 |
| Availability seen by users (% tasks ok) | 100.0 |
| Tasks that needed a gateway retry | 8 |
| MTTR after site crash, mean / max (s) | 1.566 / 1.892 |
| Raft re-election (s) | 0.401 |
| Telemetry delay on the bus, mean / p95 (ms) | 54.695 / 97.003 |
| Telemetry records consumed by the leader | 268 |
| DFS snapshot write mean (ms) | 5.06 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 903 | 38.42 | 56.952 |
| core | 144 | 13.07 | 14.404 |
| edge | 422 | 2.578 | 4.05 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 1.9 | 5.0 | 164.5 |
| core-1 | site | 7.5 | 87.2 | 164.6 |
| edge-A | site | 8.8 | 86.1 | 94.7 |
| edge-B | site | 4.3 | 69.6 | 94.7 |
| gw-A | gateway | 2.4 | 4.0 | 22.4 |
| gw-B | gateway | 2.5 | 4.0 | 22.4 |
| orchestrator | service | 3.0 | 7.0 | 24.0 |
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
| orch-o1 | follower | 0 | None | 420 |
| orch-o2 | leader | 1 | 50.75 | 1605 |
| orch-o3 | follower | 0 | None | 829 |

## Timeline

```
[t=   0.0s]       mode: proposed (S12)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.2s] >>> == M10 naming: every service registered by name in the registry
[t=   1.2s]          datanode : dn-1, dn-2, dn-3
[t=   1.2s]          gateway  : gw-A, gw-B
[t=   1.2s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, statestore, telemetry
[t=   1.2s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.3s]          name resolution: 300 lookups, mean 0.317 ms, p95 0.464 ms
[t=   1.3s] >>> == M4 coordination: Raft leader orch-o1 (term 1) of orch-o1, orch-o2, orch-o3
[t=   1.9s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via logbus
[t=   1.9s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   1.9s]          chain T00001: COMMITTED across edge-A + core-1 in 4.6 ms
[t=   4.4s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   4.9s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 551 ms
[t=   6.4s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   6.5s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   6.5s]          core-1   S00005:UPF
[t=   6.5s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   6.5s]          edge-B   S00002:vRAN-DU
[t=   6.5s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  14.5s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  14.5s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  15.9s] >>>    DETECTED by orch-o1: no telemetry from cloud-1 for 3 x 500 ms
[t=  15.9s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 26 ms
[t=  19.9s] +++    service restored for 8/8 instances; MTTR mean 1.57 s; errors seen by users 0 of 151 tasks
[t=  19.9s] +++    REPAIR: restarting cloud-1
[t=  20.7s] +++    cloud-1 telemetry resumed 0.82 s after restart; site usable again
[t=  22.7s] >>> == M4 leader crash: kill Raft leader orch-o1 (term 1)
[t=  22.7s] !!!    CRASH: orch-o1 killed
[t=  23.3s] >>>    NEW LEADER orch-o2 (term 2) after 0.40 s; admission sent during the election: ACCEPTED after 514 ms
[t=  26.3s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  26.3s]          8 snapshots written; latest /telerm/snapshots/alloc-t002-o2-00001.json on dn-1, dn-3
[t=  26.3s] !!!    CRASH: DataNode dn-1 killed
[t=  26.3s] >>>    snapshot read back after the crash in 1.8 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  29.3s] +++    NameNode declared dn-1 dead after 3.06 s; re-replication complete after 3.06 s (6 chunks copied)
[t=  36.6s] >>> == consistency checks
[t=  36.6s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  36.6s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  36.6s]          shared usage accounting (CAS): total 1469, sum per gateway 1469, sum per instance 1469, tasks the clients saw succeed 1469
[t=  36.6s]          throughput 53.3 tasks/s, latency mean 25.639 ms (p95 56.535), jitter 16.958 ms, loss 0.0 %, telemetry delay 54.695 ms (logbus)
```
