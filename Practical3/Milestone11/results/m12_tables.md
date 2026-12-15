## M12 DFS throughput (3 DataNodes, R = 2, 64 KB chunks, 3 repetitions)

| File size | Write (MB/s) | Read (MB/s) |
|---|---|---|
| 0.25 MB | 23.6 ± 12.6 | 55.0 ± 13.3 |
| 1 MB | 40.9 ± 2.9 | 77.9 ± 31.7 |
| 4 MB | 40.0 ± 6.8 | 73.5 ± 29.0 |

## M12 availability under DataNode crashes (2 MB file, 32 chunks, 3 repetitions)

| Replication R | Crashed DataNodes | Readable immediately after crash | Dead-node detection (s) | Replication restored | Readable after repair |
|---|---|---|---|---|---|
| 1 | 1 of 3 | 65.6 ± 0.0% | 2.42 ± 0.01 | 0/3 runs | 65.6 ± 0.0% |
| 1 | 2 of 3 | 31.2 ± 0.0% | 2.92 ± 0.00 | 0/3 runs | 31.2 ± 0.0% |
| 2 | 1 of 3 | 100.0 ± 0.0% | 2.43 ± 0.01 | 3/3 runs | 100.0 ± 0.0% |
| 2 | 2 of 3 | 65.6 ± 0.0% | 2.93 ± 0.01 | 0/3 runs | 65.6 ± 0.0% |
| 3 | 1 of 3 | 100.0 ± 0.0% | 2.43 ± 0.01 | 0/3 runs | 100.0 ± 0.0% |
| 3 | 2 of 3 | 100.0 ± 0.0% | 2.94 ± 0.01 | 0/3 runs | 100.0 ± 0.0% |
