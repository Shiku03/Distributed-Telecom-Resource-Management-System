## Default configuration (180 users, k=1, 10 seeds, 95% CI)

| Metric | Baseline | Kafka view only | Proposed |
|---|---|---|---|
| Acceptance | 84.5 ± 1.4% | 91.8 ± 1.1% | 95.3 ± 0.8% |
| QoS violation (% session-s) | 35.7 ± 2.2% | 38.5 ± 2.7% | 13.3 ± 2.5% |
| Overloaded session-s (%) | 28.8 ± 0.7% | 31.5 ± 1.0% | 10.8 ± 1.7% |
| Sessions lost | 119.6 ± 24.9 | 131.5 ± 29.2 | 37.7 ± 21.1 |
| Mean recovery time (s) | n/a | n/a | 1.40 ± 0.20 |
| Migrations per run | 0 ± 0 | 0 ± 0 | 1001 ± 52 |
| Load imbalance (std of CPU util) | 0.286 ± 0.006 | 0.275 ± 0.008 | 0.177 ± 0.003 |
| Control messages per second | 7.0 ± 0.0 | 27.1 ± 0.2 | 27.1 ± 0.2 |

Paired difference, proposed − baseline (same seeds): QoS violation -22.4 ± 1.4 pp, acceptance 10.8 ± 1.1 pp, sessions lost -81.9 ± 17.4.

## Factor sweeps (one factor at a time; other factors at default)

| Factor | Level | Policy | Acceptance | QoS violation | Lost | Mean recovery (s) | Migrations | Control msgs/s |
|---|---|---|---|---|---|---|---|---|
| users (request rate) | 90 | baseline | 90.5 ± 0.7% | 27.9 ± 2.0% | 56.4 ± 14.1 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| users (request rate) | 90 | kafka_view | 97.3 ± 0.4% | 29.3 ± 1.9% | 60.5 ± 15.7 | n/a | 0 ± 0 | 27.2 ± 0.2 |
| users (request rate) | 90 | proposed | 97.6 ± 0.2% | 3.1 ± 0.3% | 3.6 ± 2.2 | 1.32 ± 0.03 | 902 ± 24 | 27.2 ± 0.2 |
| users (request rate) | 180 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| users (request rate) | 180 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| users (request rate) | 180 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| users (request rate) | 360 | baseline | 69.2 ± 0.9% | 40.7 ± 2.0% | 172.4 ± 44.1 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| users (request rate) | 360 | kafka_view | 73.5 ± 1.0% | 44.1 ± 1.6% | 183.9 ± 47.5 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| users (request rate) | 360 | proposed | 73.0 ± 1.0% | 40.8 ± 1.4% | 117.2 ± 31.5 | 1.33 ± 0.04 | 147 ± 28 | 27.1 ± 0.2 |
| users (request rate) | 720 | baseline | 42.2 ± 0.6% | 54.5 ± 0.8% | 210.9 ± 22.1 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| users (request rate) | 720 | kafka_view | 43.6 ± 0.4% | 58.1 ± 0.7% | 217.5 ± 24.8 | n/a | 0 ± 0 | 27.2 ± 0.1 |
| users (request rate) | 720 | proposed | 43.3 ± 0.5% | 57.5 ± 0.7% | 188.7 ± 24.8 | 1.34 ± 0.05 | 44 ± 7 | 27.2 ± 0.1 |
| node count multiplier k | 1 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| node count multiplier k | 1 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| node count multiplier k | 1 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| node count multiplier k | 2 | baseline | 86.4 ± 0.6% | 36.0 ± 1.3% | 111.0 ± 17.3 | n/a | 0 ± 0 | 14.0 ± 0.0 |
| node count multiplier k | 2 | kafka_view | 96.3 ± 0.4% | 38.3 ± 1.3% | 125.2 ± 19.4 | n/a | 0 ± 0 | 54.4 ± 0.3 |
| node count multiplier k | 2 | proposed | 96.9 ± 0.2% | 9.1 ± 0.6% | 8.0 ± 4.3 | 1.34 ± 0.08 | 1415 ± 8 | 54.4 ± 0.3 |
| node count multiplier k | 3 | baseline | 85.4 ± 0.7% | 38.1 ± 1.7% | 112.1 ± 23.0 | n/a | 0 ± 0 | 21.0 ± 0.0 |
| node count multiplier k | 3 | kafka_view | 96.3 ± 0.3% | 40.1 ± 1.5% | 125.9 ± 28.5 | n/a | 0 ± 0 | 81.4 ± 0.5 |
| node count multiplier k | 3 | proposed | 96.8 ± 0.2% | 11.0 ± 0.7% | 8.9 ± 7.4 | 1.36 ± 0.07 | 1420 ± 2 | 81.4 ± 0.5 |
| node count multiplier k | 4 | baseline | 85.2 ± 0.4% | 38.8 ± 1.4% | 106.3 ± 17.4 | n/a | 0 ± 0 | 28.0 ± 0.0 |
| node count multiplier k | 4 | kafka_view | 96.1 ± 0.3% | 41.8 ± 1.1% | 121.5 ± 17.9 | n/a | 0 ± 0 | 108.4 ± 0.5 |
| node count multiplier k | 4 | proposed | 96.6 ± 0.4% | 10.4 ± 0.6% | 6.8 ± 2.5 | 1.31 ± 0.01 | 1418 ± 4 | 108.4 ± 0.5 |
| CPU capacity multiplier | 0.75 | baseline | 78.5 ± 1.5% | 37.2 ± 2.3% | 113.2 ± 25.7 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| CPU capacity multiplier | 0.75 | kafka_view | 85.1 ± 1.2% | 39.7 ± 2.5% | 123.5 ± 30.4 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| CPU capacity multiplier | 0.75 | proposed | 88.7 ± 1.5% | 24.4 ± 2.6% | 66.2 ± 27.6 | 1.31 ± 0.03 | 538 ± 59 | 27.1 ± 0.2 |
| CPU capacity multiplier | 1 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| CPU capacity multiplier | 1 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| CPU capacity multiplier | 1 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| CPU capacity multiplier | 1.5 | baseline | 88.1 ± 0.8% | 33.8 ± 1.9% | 127.2 ± 26.8 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| CPU capacity multiplier | 1.5 | kafka_view | 96.6 ± 0.3% | 35.6 ± 1.8% | 136.4 ± 27.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| CPU capacity multiplier | 1.5 | proposed | 97.1 ± 0.3% | 7.6 ± 0.9% | 14.9 ± 12.6 | 1.34 ± 0.09 | 1322 ± 17 | 27.1 ± 0.2 |
| memory capacity multiplier | 0.25 | baseline | 79.6 ± 1.5% | 8.8 ± 2.4% | 115.1 ± 34.4 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| memory capacity multiplier | 0.25 | kafka_view | 80.9 ± 1.2% | 9.0 ± 2.4% | 117.5 ± 34.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| memory capacity multiplier | 0.25 | proposed | 82.6 ± 1.4% | 4.6 ± 2.2% | 62.9 ± 31.3 | 1.31 ± 0.04 | 338 ± 28 | 27.1 ± 0.2 |
| memory capacity multiplier | 0.5 | baseline | 85.6 ± 1.3% | 30.6 ± 2.4% | 119.4 ± 24.6 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| memory capacity multiplier | 0.5 | kafka_view | 91.6 ± 0.9% | 33.9 ± 2.6% | 130.6 ± 27.9 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| memory capacity multiplier | 0.5 | proposed | 95.3 ± 1.0% | 12.5 ± 2.3% | 41.8 ± 20.2 | 1.58 ± 0.52 | 989 ± 56 | 27.1 ± 0.2 |
| memory capacity multiplier | 1 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| memory capacity multiplier | 1 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| memory capacity multiplier | 1 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 0.25 | baseline | 81.9 ± 1.4% | 33.4 ± 2.3% | 116.9 ± 24.6 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| bandwidth capacity multiplier | 0.25 | kafka_view | 87.5 ± 1.1% | 36.4 ± 2.2% | 125.7 ± 29.7 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 0.25 | proposed | 93.1 ± 1.5% | 17.8 ± 2.6% | 59.0 ± 26.1 | 1.31 ± 0.04 | 753 ± 33 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 0.5 | baseline | 83.9 ± 1.4% | 35.1 ± 1.7% | 118.2 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| bandwidth capacity multiplier | 0.5 | kafka_view | 91.0 ± 0.9% | 38.1 ± 2.1% | 129.6 ± 28.3 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 0.5 | proposed | 94.7 ± 1.0% | 14.3 ± 2.6% | 43.7 ± 20.9 | 1.31 ± 0.03 | 924 ± 39 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 1 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| bandwidth capacity multiplier | 1 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| bandwidth capacity multiplier | 1 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.1 | baseline | 84.9 ± 1.3% | 35.6 ± 2.4% | 120.9 ± 25.8 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| network load (background bw, max fraction) | 0.1 | kafka_view | 91.7 ± 1.0% | 38.3 ± 2.4% | 130.1 ± 27.5 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.1 | proposed | 95.4 ± 0.9% | 13.4 ± 2.6% | 35.5 ± 20.2 | 1.40 ± 0.20 | 1002 ± 54 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.3 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| network load (background bw, max fraction) | 0.3 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.3 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.5 | baseline | 84.4 ± 1.1% | 36.2 ± 2.1% | 118.8 ± 26.1 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| network load (background bw, max fraction) | 0.5 | kafka_view | 91.5 ± 0.9% | 39.3 ± 2.3% | 128.6 ± 28.5 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| network load (background bw, max fraction) | 0.5 | proposed | 95.3 ± 0.9% | 13.6 ± 2.4% | 36.0 ± 18.7 | 1.39 ± 0.21 | 1002 ± 52 | 27.1 ± 0.2 |
| failure rate (MTBF per node, s) | 7200 | baseline | 84.9 ± 0.8% | 30.2 ± 1.1% | 26.4 ± 12.7 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| failure rate (MTBF per node, s) | 7200 | kafka_view | 91.4 ± 0.9% | 33.5 ± 1.0% | 28.4 ± 12.9 | n/a | 0 ± 0 | 27.7 ± 0.2 |
| failure rate (MTBF per node, s) | 7200 | proposed | 95.8 ± 0.7% | 10.6 ± 2.0% | 4.4 ± 4.7 | 1.31 ± 0.07 | 1018 ± 44 | 27.7 ± 0.2 |
| failure rate (MTBF per node, s) | 1800 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| failure rate (MTBF per node, s) | 1800 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| failure rate (MTBF per node, s) | 1800 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| failure rate (MTBF per node, s) | 600 | baseline | 84.2 ± 0.9% | 45.8 ± 1.8% | 286.9 ± 26.8 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| failure rate (MTBF per node, s) | 600 | kafka_view | 91.7 ± 0.9% | 48.5 ± 2.2% | 308.8 ± 27.2 | n/a | 0 ± 0 | 25.4 ± 0.4 |
| failure rate (MTBF per node, s) | 600 | proposed | 93.4 ± 0.8% | 17.1 ± 1.5% | 83.9 ± 12.3 | 1.35 ± 0.06 | 992 ± 45 | 25.4 ± 0.4 |
| data volume (session state, MB) | 10 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| data volume (session state, MB) | 10 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| data volume (session state, MB) | 10 | proposed | 95.3 ± 0.8% | 12.9 ± 2.6% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| data volume (session state, MB) | 100 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| data volume (session state, MB) | 100 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| data volume (session state, MB) | 100 | proposed | 95.3 ± 0.8% | 13.3 ± 2.5% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |
| data volume (session state, MB) | 1000 | baseline | 84.5 ± 1.4% | 35.7 ± 2.2% | 119.6 ± 24.9 | n/a | 0 ± 0 | 7.0 ± 0.0 |
| data volume (session state, MB) | 1000 | kafka_view | 91.8 ± 1.1% | 38.5 ± 2.7% | 131.5 ± 29.2 | n/a | 0 ± 0 | 27.1 ± 0.2 |
| data volume (session state, MB) | 1000 | proposed | 95.3 ± 0.8% | 17.1 ± 2.3% | 37.7 ± 21.1 | 1.40 ± 0.20 | 1001 ± 52 | 27.1 ± 0.2 |

## Paired differences, proposed − baseline, per sweep level

| Factor | Level | Δ QoS violation (pp) | Δ Acceptance (pp) | Δ Sessions lost |
|---|---|---|---|---|
| users (request rate) | 90 | -24.8 ± 2.0 | 7.1 ± 0.8 | -52.8 ± 13.5 |
| users (request rate) | 180 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| users (request rate) | 360 | 0.1 ± 1.2 | 3.8 ± 0.4 | -55.2 ± 17.6 |
| users (request rate) | 720 | 3.0 ± 0.5 | 1.2 ± 0.2 | -22.2 ± 6.4 |
| node count multiplier k | 1 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| node count multiplier k | 2 | -26.8 ± 1.5 | 10.5 ± 0.6 | -103.0 ± 17.9 |
| node count multiplier k | 3 | -27.1 ± 1.2 | 11.3 ± 0.8 | -103.2 ± 20.2 |
| node count multiplier k | 4 | -28.4 ± 1.4 | 11.4 ± 0.6 | -99.5 ± 17.2 |
| CPU capacity multiplier | 0.75 | -12.8 ± 1.0 | 10.2 ± 0.7 | -47.0 ± 17.0 |
| CPU capacity multiplier | 1 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| CPU capacity multiplier | 1.5 | -26.2 ± 1.5 | 8.9 ± 0.7 | -112.3 ± 27.1 |
| memory capacity multiplier | 0.25 | -4.2 ± 0.7 | 3.0 ± 0.4 | -52.2 ± 9.1 |
| memory capacity multiplier | 0.5 | -18.1 ± 1.4 | 9.8 ± 0.8 | -77.6 ± 17.2 |
| memory capacity multiplier | 1 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| bandwidth capacity multiplier | 0.25 | -15.6 ± 1.2 | 11.2 ± 0.6 | -57.9 ± 13.5 |
| bandwidth capacity multiplier | 0.5 | -20.8 ± 1.5 | 10.8 ± 0.8 | -74.5 ± 14.3 |
| bandwidth capacity multiplier | 1 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| network load (background bw, max fraction) | 0.1 | -22.1 ± 1.6 | 10.5 ± 1.0 | -85.4 ± 17.8 |
| network load (background bw, max fraction) | 0.3 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| network load (background bw, max fraction) | 0.5 | -22.7 ± 1.4 | 10.9 ± 0.8 | -82.8 ± 17.6 |
| failure rate (MTBF per node, s) | 7200 | -19.7 ± 1.4 | 11.0 ± 1.0 | -22.0 ± 11.5 |
| failure rate (MTBF per node, s) | 1800 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| failure rate (MTBF per node, s) | 600 | -28.8 ± 1.9 | 9.2 ± 0.8 | -203.0 ± 24.2 |
| data volume (session state, MB) | 10 | -22.8 ± 1.5 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| data volume (session state, MB) | 100 | -22.4 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |
| data volume (session state, MB) | 1000 | -18.6 ± 1.4 | 10.8 ± 1.1 | -81.9 ± 17.4 |

## Staleness ablation (status-feed interval)

| Policy | Interval (s) | QoS violation | Overloaded s (%) | Control msgs/s | Acceptance |
|---|---|---|---|---|---|
| baseline (RPC poll) | 0.5 | 38.6 ± 2.3% | 31.5 ± 1.0% | 28.0 ± 0.0 | 92.0 ± 0.9% |
| baseline (RPC poll) | 2 | 35.7 ± 2.2% | 28.8 ± 0.7% | 7.0 ± 0.0 | 84.5 ± 1.4% |
| baseline (RPC poll) | 5 | 30.1 ± 2.0% | 23.2 ± 1.2% | 2.8 ± 0.0 | 73.5 ± 0.8% |
| baseline (RPC poll) | 10 | 27.1 ± 1.6% | 20.4 ± 0.7% | 1.4 ± 0.0 | 66.7 ± 1.2% |
| kafka_view (Kafka telemetry) | 0.25 | 38.5 ± 2.2% | 31.5 ± 0.8% | 54.3 ± 0.5 | 92.8 ± 0.9% |
| proposed (Kafka telemetry) | 0.25 | 13.9 ± 2.5% | 11.4 ± 1.8% | 54.3 ± 0.5 | 96.4 ± 0.9% |
| kafka_view (Kafka telemetry) | 0.5 | 38.5 ± 2.7% | 31.5 ± 1.0% | 27.1 ± 0.2 | 91.8 ± 1.1% |
| proposed (Kafka telemetry) | 0.5 | 13.3 ± 2.5% | 10.8 ± 1.7% | 27.1 ± 0.2 | 95.3 ± 0.8% |
| kafka_view (Kafka telemetry) | 2 | 35.6 ± 2.1% | 28.5 ± 0.8% | 6.8 ± 0.1 | 84.5 ± 1.1% |
| proposed (Kafka telemetry) | 2 | 10.8 ± 2.1% | 7.6 ± 1.2% | 6.8 ± 0.1 | 88.3 ± 1.0% |
| kafka_view (Kafka telemetry) | 5 | 31.0 ± 2.0% | 23.8 ± 0.9% | 2.7 ± 0.0 | 74.1 ± 1.4% |
| proposed (Kafka telemetry) | 5 | 8.8 ± 1.9% | 4.4 ± 0.6% | 2.7 ± 0.0 | 78.7 ± 1.0% |
