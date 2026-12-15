# TeleRM Kafka demo: site telemetry and failover through Apache Kafka

The brief asked for one tool beyond the course list. We chose **Apache Kafka** and use it for one
aspect of TeleRM: **how the orchestrator knows the state of every compute site, and how it reacts
when a site dies.** This folder is a small, self-contained demo of exactly that aspect.

```
 edge-A ─┐                                                          ┌─► edge-A
 edge-B ─┼─► telecom.node.telemetry ─► monitor ─► telecom.control.events ─┼─► edge-B
 core-1 ─┤   load + hosted sessions,     (orchestrator's     MOVE decisions,       ├─► core-1
 cloud-1 ┘   every 0.5 s, key = site     view, built only    key = destination     └─► cloud-1
             (one partition per key,      from Kafka)        site
              so per-site order holds)
```

1. **Sites publish telemetry.** Every 0.5 s each site publishes its CPU load and the list of
   sessions it hosts to `telecom.node.telemetry`, with its site id as the key. Kafka sends all
   records with the same key to the same partition, so each site's records stay in order.
2. **The monitor builds its view from Kafka only.** It never talks to a site directly.
3. **Failure detection.** If a site's telemetry stops for 3 periods (1.5 s), the monitor declares
   it failed. It knows which sessions the site was hosting from the site's last telemetry record.
4. **Failover.** For each session, the monitor picks a live site whose tier fits the service's
   latency budget and has room, and publishes a `MOVE` event to `telecom.control.events`.
5. **Sites adopt.** Every site consumes the control topic and adopts the sessions moved to it. The
   monitor counts a session as restored only when it appears in the new site's own telemetry, so
   the whole loop goes through Kafka.
6. **Repair by replay.** A restarted site has lost its memory. It reads `telecom.control.events`
   from offset 0 and rebuilds its state: it learns that its sessions were moved while it was down,
   so it comes back empty instead of running duplicates.
7. **Audit by replay.** At the end, a fresh consumer reads both topics from offset 0 and rebuilds
   the whole history and the final placement purely from the logs, then checks that the result
   matches what the sites report live.

## Why Kafka fits this aspect (what to say in the defence)

| Need | Kafka feature used |
|---|---|
| Many sites publish, several readers consume independently | topics, consumer groups (the monitor and each site have their own group) |
| Per-site order, not global order | key = site id → same partition |
| A component that restarts must learn what it missed | durable log + replay from offset 0 (sites), committed offsets (groups) |
| A decision must not be lost or applied twice | `acks=all` + idempotent producer; applying `MOVE` is idempotent (a set of sessions) |
| An audit trail of every failover | the control topic is the record; `replay` rebuilds it |

What Kafka is **not** used for in TeleRM: admission decisions (they need consensus, which is Raft) and
request/reply calls (RPC). Kafka carries the telemetry stream and the decisions derived from it.

## Run it

You need Docker (for the broker) and Python 3.9+.

### Option A: one command, scripted (best for recording results)

```bash
cd Milestone12/kafka_demo
docker compose up -d kafka              # only the broker; wait ~15 s until it is healthy
pip install kafka-python==3.0.13
python kafka_demo.py run                # ~45 s
```

The script starts the monitor and 4 site processes, lets them run, kills `cloud-1` with `kill -9`,
waits for the failover, restarts `cloud-1`, and finishes with the audit. Results go to
`results/run-<date>/summary.md` and `summary.json`. Options: `--victim core-1`, `--interval 0.25`,
`--miss-k 3`, `--steady-s 8`.

### Option B: everything in containers, crash by hand (best for the live defence)

```bash
cd Milestone12/kafka_demo
docker compose up -d --build            # broker + monitor + 4 sites, each its own container
docker compose logs -f monitor          # terminal 1: the live view
docker compose kill site-cloud-1        # terminal 2: crash a site
docker compose start site-cloud-1       # terminal 2: repair it
docker compose logs site-cloud-1        # shows the replay on restart
docker compose run --rm tools replay    # audit from offset 0
docker compose down -v
```

### Useful Kafka commands to show the topics during the defence

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic telecom.control.events --from-beginning --property print.key=true --property print.partition=true
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group telerm-monitor          # partitions, offsets and lag of the monitor
```

## What you should see (a real run)

Full output: `results/example-run-output.txt`.

```
[t=   2.7s] >>>  all 4 sites visible to the monitor through Kafka
[t=  10.7s]  !!!  CRASH: kill -9 cloud-1 (it stops publishing; no goodbye message)
[t=  12.1s]  >>>  DETECTED: no telemetry from cloud-1 for 1.58 s (> 3 x 500 ms) -> site FAILED; its 5 sessions ...
[t=  12.1s]  >>>  MOVE S09 (Transcoder, 3000 mc) cloud-1 -> core-1 [control partition 0 offset 0]
[t=  12.1s]  >>>  MOVE S12 (IMS-CSCF, 1000 mc) cloud-1 -> edge-A [control partition 0 offset 3]
[t=  12.1s] SITE core-1: adopted S09 (Transcoder) [control partition 0 offset 0]
[t=  12.6s]  +++  S09 running on core-1: restored 0.51 s after detection (confirmed by core-1's own telemetry)
[t=  20.7s]  +++  REPAIR: restart cloud-1; it rebuilds its state by replaying telecom.control.events from offset 0
[t=  20.9s] SITE cloud-1: replayed 6 control events in 68 ms -> hosting []
[t=  26.7s] AUDIT   placement rebuilt from the log: core-1 ['S05', ..., 'S11']   matches its last telemetry: True
[t=  26.7s] DONE  crash -> detected 1.414 s; 5/5 sessions restored, crash -> running 1.898 s mean; telemetry delay 34.67 ms mean
```

## Measured results

Run on a 2-vCPU Linux machine against **Tansu 0.6.0**, an open-source broker that speaks the Apache
Kafka wire protocol (in-memory storage). Docker Hub was blocked in the environment where the demo
was built, so the official `apache/kafka` image could not be used there. The client side
(kafka-python 3.0.13, the topics, partitions, keys, consumer group, offsets, `acks=all`, idempotent
producer, replay by seeking to offset 0) is exactly what runs against Apache Kafka. Rerun
`python kafka_demo.py run` on Apache Kafka (Option A) to get the numbers for the real broker.

| Telemetry period | Runs | Crash → detected (s) | Detected → session running on new site (s) | Crash → running (s) | Telemetry delay mean / p95 (ms) | Telemetry records consumed | Sessions restored | Log = live state |
|---|---|---|---|---|---|---|---|---|
| 250 ms | 1 | 0.69 | 0.16 | 0.85 | 33.8 / 57.2 | 308 | 5 / 5 | yes |
| **500 ms** | **3** | **1.36 ± 0.04** | **0.48 ± 0.04** | **1.83 ± 0.05** | **33.5 / 67.7** | 161 | 5 / 5 (each run) | yes |
| 1 s | 1 | 2.85 | 0.94 | 3.80 | 31.3 / 55.1 | 89 | 5 / 5 | yes |

* Detection scales with the period, as designed: a site is failed after 3 silent periods, counted
  from its last record, which was sent up to one period before the crash, so detection ≈ 2.5–3
  periods.
* Detected → running is about one telemetry period. The `MOVE` reaches the destination site in
  under 100 ms; the rest is waiting for that site's next telemetry record to confirm it.
* A restarted site replays the control log (6 events) in about 70 ms and comes back with the right
  state (empty, because its sessions were moved).
* The audit reads every record from offset 0 in about 0.14 s and rebuilds a placement identical to
  what the sites report live.
* Restarting the monitor during an outage does not repeat the failover: it reads the control log
  first (checked: the log holds exactly the 5 original `MOVE`s).

Each run's `summary.md` and `summary.json` are in `results/tansu-*`.

### Testing without Docker (how these numbers were produced)

```bash
cargo install tansu --locked --features dynostore        # Kafka-protocol broker, ~25 min build
tansu broker --listener-url tcp://127.0.0.1:29092 --advertised-listener-url tcp://127.0.0.1:29092 \
             --storage-engine memory://tansu/ &
python kafka_demo.py run --bootstrap 127.0.0.1:29092
```

## Things to try

* `python kafka_demo.py run --interval 0.25` or `--interval 1.0`: detection time scales with the
  period (≈ 3 × period); the number of telemetry records scales with 1/period. This is the trade-off
  measured in the main report (§22.3).
* Stop the **monitor** during the run and start it again: it reads the control log first, so it
  does not repeat a failover that was already decided.
* `docker compose stop kafka` for 10 s, then `start`: the sites' producers block and retry, and the
  monitor sees a gap from every site at once. With one broker, Kafka itself is a single point of
  failure; production would run 3 brokers with replication factor 3 (see `Practical1/kafka-crash-demo`).

## Limits (be ready to say these)

* One broker, replication factor 1: shows the data flow, not Kafka's own fault tolerance.
* Silence is the only failure signal: a site that is alive but cut off from Kafka would also be
  failed over. TeleRM's Raft orchestrator and registry heartbeats are the second signal in the full system.
* The sites here are lightweight stand-ins that report load; the full system's sites (`telerm/site.py`)
  publish the same telemetry while running real service instances (`python m12_run.py scenario`
  with `KAFKA_BOOTSTRAP` set).
