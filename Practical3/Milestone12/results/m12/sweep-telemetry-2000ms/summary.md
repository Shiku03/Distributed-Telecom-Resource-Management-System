# TeleRM S12 integrated scenario

Seed 42, policy `tier_aware`, telemetry bus: logbus (Kafka semantics, telerm/bus.py), Linux-6.18.44-fc-v1157-x86_64-with-glibc2.39, Python 3.13.18, 2 CPUs.

| Milestone | What was exercised | Result |
|---|---|---|
| M10 Naming | 16 services registered by name | lookup 0.332 ms mean, 0.568 ms p95 |
| M4 Coordination | Raft, 3 replicas | leader orch-o2 term 1 |
| M5 Transactions | 2-site chain, 2PC | COMMITTED in 4.412 ms |
| M6 Deadlock | two crossing chains, detection | T1 COMMITTED, T2 ABORTED (deadlock_victim); 1 deadlock detected, 1 victim |
| M1-M3 Processing | 12 instances on edge/core/cloud | admission 4.496 ms mean |
| M7/M9 + Kafka | crash of cloud-1 (8 instances) | detected 5.417 s, 8 moved / 0 lost, MTTR 5.475 s, 6 errors seen by users |
| M4 Leader crash | kill orch-o2 | new leader orch-o3 in 0.45 s; admission during election ACCEPTED (506.808 ms) |
| M12 Storage | 10 snapshots, kill dn-1 | read after crash OK (1 failover), re-replicated in 3.156 s |
| M11 Shared state | usage accounting with CAS from 2 gateways | total 1613 = sum of gateways 1613; lost updates 0 |
| Consistency | Raft state hash, routes | identical: True; routes disagreeing: 0 |

## Metrics

| Metric | Value |
|---|---|
| Duration of traffic (s) | 33.0 |
| Tasks sent / succeeded | 1619 / 1613 |
| Throughput (tasks/s) | 48.9 |
| Latency mean / p50 / p95 / p99 (ms) | 24.28 / 13.087 / 56.36 / 58.046 |
| Jitter, mean per flow (ms) | 16.779 |
| Loss (%) | 0.371 |
| Availability seen by users (% tasks ok) | 99.629 |
| Tasks that needed a gateway retry | 14 |
| MTTR after site crash, mean / max (s) | 5.475 / 5.518 |
| Raft re-election (s) | 0.45 |
| Telemetry delay on the bus, mean / p95 (ms) | 51.501 / 98.418 |
| Telemetry records consumed by the leader | 78 |
| DFS snapshot write mean (ms) | 3.69 |

Latency by tier of the hosting site:

| Tier | n | mean (ms) | p95 (ms) |
|---|---|---|---|
| cloud | 975 | 36.986 | 56.833 |
| core | 146 | 12.934 | 14.001 |
| edge | 492 | 2.467 | 3.688 |

CPU and memory per node (psutil, sampled every second by the telemetry service):

| Node | Kind | CPU % mean | CPU % max | RSS MB mean |
|---|---|---|---|---|
| cloud-1 | site | 1.9 | 6.0 | 164.5 |
| core-1 | site | 7.3 | 93.2 | 164.6 |
| edge-A | site | 8.1 | 91.0 | 94.7 |
| edge-B | site | 4.0 | 87.6 | 94.7 |
| gw-A | gateway | 2.2 | 4.0 | 22.3 |
| gw-B | gateway | 2.5 | 4.0 | 22.4 |
| orchestrator | service | 3.0 | 6.9 | 24.0 |
| registry | service | 1.5 | 7.8 | 22.1 |
| telemetry | service | 0.8 | 2.0 | 22.6 |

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
| orch-o1 | follower | 0 | None | 1398 |
| orch-o2 | follower | 0 | None | 303 |
| orch-o3 | leader | 1 | 42.18 | 1426 |

## Timeline

```
[t=   0.0s]       mode: proposed (S12)
[t=   0.0s]       starting 17 services as separate OS processes (telemetry bus: stand-in log broker)
[t=   1.2s] >>> == M10 naming: every service registered by name in the registry
[t=   1.2s]          datanode : dn-1, dn-2, dn-3
[t=   1.2s]          gateway  : gw-A, gw-B
[t=   1.2s]          service  : bus, namenode, orch-o1, orch-o2, orch-o3, statestore, telemetry
[t=   1.2s]          site     : cloud-1, core-1, edge-A, edge-B
[t=   1.3s]          name resolution: 300 lookups, mean 0.332 ms, p95 0.568 ms
[t=   1.3s] >>> == M4 coordination: Raft leader orch-o2 (term 1) of orch-o1, orch-o2, orch-o3
[t=   3.3s]          leader receives telemetry from ['cloud-1', 'core-1', 'edge-A', 'edge-B'] via logbus
[t=   3.3s] >>> == M5 distributed transaction: 2-site service chain with two-phase commit
[t=   3.3s]          chain T00001: COMMITTED across edge-A + core-1 in 4.4 ms
[t=   5.8s] >>> == M6 deadlock: two chains lock edge-A and edge-B in opposite order
[t=   6.2s]          T1 COMMITTED (-), T2 ABORTED (deadlock_victim); deadlocks detected 1, victims 1, both answered after 420 ms
[t=   7.7s] >>> == M1-M3 processing: admitting 12 service instances through the edge gateways
[t=   7.8s]          cloud-1  S00003:Transcoder, S00004:IoT-GW, S00006:IMS-CSCF, S00007:Transcoder, S00008:IoT-GW, S00010:IMS-CSCF, S00011:Transcoder, S00012:IoT-GW
[t=   7.8s]          core-1   S00005:UPF
[t=   7.8s]          edge-A   S00001:vRAN-DU, S00009:UPF
[t=   7.8s]          edge-B   S00002:vRAN-DU
[t=   7.8s]          traffic started: 12 flows x 5.0/s (Poisson), 256 KB per task
[t=  15.8s] >>> == M7 fault tolerance + Kafka telemetry: crash site cloud-1 (8 instances)
[t=  15.8s] !!!    CRASH: cloud-1 killed (SIGKILL, no clean shutdown)
[t=  21.2s] >>>    DETECTED by orch-o2: no telemetry from cloud-1 for 3 x 2000 ms
[t=  21.3s] >>>    FAILOVER: 8 instances moved, 0 lost (no feasible site in their latency budget), 29 ms
[t=  25.3s] +++    service restored for 8/8 instances; MTTR mean 5.47 s; errors seen by users 6 of 156 tasks
[t=  25.3s] +++    REPAIR: restarting cloud-1
[t=  27.6s] +++    cloud-1 telemetry resumed 2.29 s after restart; site usable again
[t=  29.6s] >>> == M4 leader crash: kill Raft leader orch-o2 (term 1)
[t=  29.6s] !!!    CRASH: orch-o2 killed
[t=  30.1s] >>>    NEW LEADER orch-o3 (term 2) after 0.45 s; admission sent during the election: ACCEPTED after 507 ms
[t=  33.1s] >>> == M12 distributed storage: allocation snapshots in the DFS (R = 2)
[t=  33.1s]          10 snapshots written; latest /telerm/snapshots/alloc-t002-o3-00001.json on dn-1, dn-2
[t=  33.1s] !!!    CRASH: DataNode dn-1 killed
[t=  33.1s] >>>    snapshot read back after the crash in 1.6 ms (1 replica failover); content identical: True; state hash 26fafedea9c35c7c
[t=  36.2s] +++    NameNode declared dn-1 dead after 3.16 s; re-replication complete after 3.16 s (7 chunks copied)
[t=  43.3s] >>> == consistency checks
[t=  43.3s]          Raft replicas: state hash IDENTICAL on 3 replicas (orch-o1:26fafede@37, orch-o2:26fafede@37, orch-o3:26fafede@37)
[t=  43.3s]          routes in the registry that disagree with the replicated allocation table: 0
[t=  43.3s]          shared usage accounting (CAS): total 1613, sum per gateway 1613, sum per instance 1613, tasks the clients saw succeed 1613
[t=  43.3s]          throughput 48.9 tasks/s, latency mean 24.28 ms (p95 56.36), jitter 16.779 ms, loss 0.371 %, telemetry delay 51.501 ms (logbus)
```
