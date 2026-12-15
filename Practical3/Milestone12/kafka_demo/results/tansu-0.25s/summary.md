# TeleRM Kafka demo – result

Broker `127.0.0.1:29092`; telemetry every 250 ms; failure after 3 missed periods; crashed site `cloud-1`.

| Measure | Value |
|---|---|
| Telemetry records consumed by the monitor | 308 |
| End-to-end telemetry delay, site → Kafka → monitor (mean / p95 / max ms) | 33.76 / 57.15 / 105.85 |
| Crash → failure detected (s) | 0.687 |
| Sessions on the crashed site / restored elsewhere | 5 / 5 |
| Detection → session running on its new site, mean (s) | 0.163 |
| Crash (kill -9) → session running on its new site, mean / max (s) | 0.85 / 0.861 |
| Monitor's consumer lag at the end (records) | {'telecom.node.telemetry[1]': 0, 'telecom.node.telemetry[2]': 0, 'telecom.node.telemetry[0]': 0} |
| Audit: records replayed from offset 0 | 308 telemetry + 7 control, 0.141 s |
| Audit: placement rebuilt from the log matches live telemetry | True |

Sessions moved:

| Session | Service | New site | Detection → running (s) |
|---|---|---|---|
| S12 | IMS-CSCF | edge-A | 0.12 |
| S09 | Transcoder | core-1 | 0.174 |
| S10 | Transcoder | core-1 | 0.174 |
| S08 | IMS-CSCF | core-1 | 0.174 |
| S11 | IoT-GW | core-1 | 0.174 |

Control log:

| Partition:offset | Event |
|---|---|
| 1:0 | SITE_FAILED site=cloud-1 |
| 0:0 | MOVE sid=S09 src=cloud-1 dst=core-1 |
| 0:1 | MOVE sid=S10 src=cloud-1 dst=core-1 |
| 0:2 | MOVE sid=S08 src=cloud-1 dst=core-1 |
| 0:3 | MOVE sid=S12 src=cloud-1 dst=edge-A |
| 0:4 | MOVE sid=S11 src=cloud-1 dst=core-1 |
| 1:1 | SITE_RECOVERED site=cloud-1 |
