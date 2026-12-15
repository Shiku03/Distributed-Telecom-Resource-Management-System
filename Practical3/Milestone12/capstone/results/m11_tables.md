## M11 transport: RPC vs REST (256 B payload, 5 repetitions, 95% CI)

| Transport | Mean latency (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Throughput, 8 clients (calls/s) |
|---|---|---|---|---|---|
| Custom RPC (length-prefixed JSON) | 0.091 ± 0.016 | 0.083 ± 0.014 | 0.130 ± 0.040 | 0.180 ± 0.063 | 5858 ± 377 |
| REST (HTTP/1.1 keep-alive, JSON) | 0.294 ± 0.043 | 0.275 ± 0.046 | 0.405 ± 0.080 | 0.570 ± 0.166 | 2651 ± 189 |

## M11 read path: plain get vs version-validated cache (64 KB value)

| Read | Mean latency per read (ms) | Cache hit rate |
|---|---|---|
| Plain get (full value every time) | 0.376 ± 0.074 | – |
| Cached get (version check, value on hit) | 0.082 ± 0.014 | 0.998 ± 0.000 |

## M11 consistency: 8 clients x 200 increments on one shared counter

| Write mode | Expected | Final value (mean) | Lost updates (mean ± CI) | RPC calls per increment |
|---|---|---|---|---|
| Naive read-modify-write | 1600 | 340 | 1260.4 ± 16.1 | 2.00 ± 0.00 |
| Compare-and-set with request ids | 1600 | 1600 | 0.0 ± 0.0 | 7.25 ± 0.17 |
