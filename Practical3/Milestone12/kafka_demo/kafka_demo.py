"""TeleRM Kafka demo: site telemetry and failover through Apache Kafka (Milestone 12).

One aspect of TeleRM, end to end on Kafka:

    sites ──► telecom.node.telemetry ──► monitor ──► telecom.control.events ──► sites
    (load + hosted sessions, every 0.5 s,   (view built only    (MOVE decisions,       (adopt moved sessions;
     key = site id, so each site's records   from Kafka; a site   key = destination)     a restarted site rebuilds
     stay ordered in one partition)          silent for 3 periods                         its state by replaying
                                             is failed over)                             this log from offset 0)

Roles (each is its own OS process or container):

    python kafka_demo.py run                       # whole demo, scripted: start, crash, failover, repair, audit (~60 s)
    python kafka_demo.py monitor                   # the orchestrator's view (live dashboard)
    python kafka_demo.py site --id cloud-1         # one compute site
    python kafka_demo.py replay                    # audit: rebuild history and placement from the logs alone
    python kafka_demo.py reset                     # delete the demo topics (fresh start)

All roles take --bootstrap HOST:PORT (default $KAFKA_BOOTSTRAP or localhost:29092).
Needs: a Kafka broker (docker compose up -d kafka) and `pip install kafka-python`.
"""
import argparse
import json
import os
import random
import signal
import statistics
import subprocess
import sys
import threading
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError, UnknownTopicOrPartitionError
from kafka.serializer import Deserializer, Serializer

TEL = "telecom.node.telemetry"
CTL = "telecom.control.events"
PARTITIONS = 3

# TeleRM's sites and service catalogue (same values as Milestone12/config.json)
SITES = {"edge-A": {"tier": "edge", "cpu": 4000}, "edge-B": {"tier": "edge", "cpu": 4000},
         "core-1": {"tier": "core", "cpu": 12000}, "cloud-1": {"tier": "cloud", "cpu": 24000}}
SERVICES = {  # cpu in millicores; tiers its latency budget allows, in order of preference
    "UPF": {"cpu": 1500, "tiers": ["edge", "core"]},
    "IMS-CSCF": {"cpu": 1000, "tiers": ["cloud", "core", "edge"]},
    "Transcoder": {"cpu": 3000, "tiers": ["cloud", "core"]},
    "IoT-GW": {"cpu": 500, "tiers": ["cloud", "core", "edge"]},
}
INITIAL = {"edge-A": {"S01": "UPF", "S02": "IoT-GW"},
           "edge-B": {"S03": "UPF", "S04": "IoT-GW"},
           "core-1": {"S05": "IMS-CSCF", "S06": "Transcoder", "S07": "IoT-GW"},
           "cloud-1": {"S08": "IMS-CSCF", "S09": "Transcoder", "S10": "Transcoder", "S11": "IoT-GW", "S12": "IMS-CSCF"}}

T0 = float(os.environ.get("DEMO_T0", time.time()))    # `run` passes its start time so all processes share one clock
FETCH_WAIT_MS = 50          # a control loop wants records as soon as they exist (Kafka's default waits up to 500 ms)


def say(msg, tag="     "):
    print(f"[t={time.time() - T0:6.1f}s] {tag} {msg}", flush=True)


class JsonSer(Serializer):
    def serialize(self, topic, value):
        return json.dumps(value, separators=(",", ":")).encode()


class JsonDe(Deserializer):
    def deserialize(self, topic, data):
        return json.loads(data.decode()) if data is not None else None


class StrSer(Serializer):
    def serialize(self, topic, value):
        return value.encode()


class StrDe(Deserializer):
    def deserialize(self, topic, data):
        return data.decode() if data is not None else None


def wait_for_broker(bootstrap, timeout=90):
    end = time.time() + timeout
    while True:
        try:
            adm = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="telerm-demo-admin")
            return adm
        except (KafkaError, OSError) as exc:                      # broker not up yet (name differs by version)
            if time.time() > end:
                print(f"last error: {exc!r}", file=sys.stderr)
                sys.exit(f"no Kafka broker at {bootstrap} (start it: docker compose up -d kafka)")
            time.sleep(1)


def ensure_topics(bootstrap):
    adm = wait_for_broker(bootstrap)
    try:
        existing = set(adm.list_topics())
        new = [NewTopic(t, num_partitions=PARTITIONS, replication_factor=1) for t in (TEL, CTL) if t not in existing]
        if new:
            try:
                adm.create_topics(new)
            except TopicAlreadyExistsError:
                pass
    finally:
        adm.close()
    # wait until the topics' metadata is visible to clients
    c = KafkaConsumer(bootstrap_servers=bootstrap, client_id="telerm-demo-meta")
    end = time.time() + 30
    while time.time() < end:
        if c.partitions_for_topic(TEL) and c.partitions_for_topic(CTL):
            break
        time.sleep(0.3)
    c.close()


def producer(bootstrap, client_id):
    # acks=all + idempotence: a record the broker acknowledged is not lost or duplicated by retries
    return KafkaProducer(bootstrap_servers=bootstrap, client_id=client_id, acks="all", linger_ms=0,
                         enable_idempotence=True, key_serializer=StrSer(), value_serializer=JsonSer())


def read_log(bootstrap, topic, client_id, with_ends=False):
    """Every record of a topic from offset 0 to the current end (no consumer group: nothing is committed)."""
    c = KafkaConsumer(bootstrap_servers=bootstrap, client_id=client_id, group_id=None, enable_auto_commit=False,
                      key_deserializer=StrDe(), value_deserializer=JsonDe(), fetch_max_wait_ms=FETCH_WAIT_MS)
    parts = None
    end = time.time() + 20
    while not parts and time.time() < end:
        parts = c.partitions_for_topic(topic)
        if not parts:
            time.sleep(0.2)
    tps = [TopicPartition(topic, p) for p in sorted(parts or [])]
    c.assign(tps)
    c.seek_to_beginning(*tps)
    ends = c.end_offsets(tps)
    out = []
    while any(c.position(tp) < ends[tp] for tp in tps):
        for tp, recs in c.poll(timeout_ms=500).items():
            out.extend(recs)
    c.close()
    out.sort(key=lambda r: (r.timestamp, r.partition, r.offset))
    if with_ends:
        return out, {tp.partition: off for tp, off in ends.items()}
    return out


def apply_control(sessions, me, ev):
    """Event sourcing: a site's sessions = its initial sessions + every MOVE in the control log."""
    if ev.get("type") != "MOVE":
        return
    if ev["dst"] == me:
        sessions[ev["sid"]] = ev["service"]
    elif ev["src"] == me:
        sessions.pop(ev["sid"], None)


# ============================================================================ site
def run_site(a):
    me = a.id
    info = SITES[me]
    ensure_topics(a.bootstrap)
    # 1. rebuild state from the control log (this is how a restarted site learns what it missed)
    t0 = time.time()
    sessions = dict(INITIAL[me])
    log, ends = read_log(a.bootstrap, CTL, f"site-{me}-replay", with_ends=True)
    for r in log:
        apply_control(sessions, me, r.value)
    say(f"{me}: replayed {len(log)} control events in {(time.time() - t0) * 1000:.0f} ms -> hosting "
        f"{sorted(sessions)}", "SITE")
    lock = threading.Lock()
    stop = threading.Event()

    # 2. follow new control events from exactly where the replay ended. No consumer group is needed:
    #    every site reads every partition of the control log (it is small), and it rebuilds its state
    #    from offset 0 on every start, so it does not depend on committed offsets.
    def make_follower():
        c = KafkaConsumer(bootstrap_servers=a.bootstrap, client_id=f"site-{me}", group_id=None,
                          enable_auto_commit=False, key_deserializer=StrDe(), value_deserializer=JsonDe(),
                          fetch_max_wait_ms=FETCH_WAIT_MS)
        tps = [TopicPartition(CTL, p) for p in sorted(ends)]
        c.assign(tps)
        for tp in tps:
            c.seek(tp, ends[tp.partition])
        return c

    def follow():
        c = make_follower()
        while not stop.is_set():
            try:
                batches = c.poll(timeout_ms=200)
            except Exception as exc:                              # keep the site alive; reconnect
                say(f"{me}: control consumer error {exc!r}; reconnecting", "SITE")
                time.sleep(0.5)
                continue
            for tp, recs in batches.items():
                for r in recs:
                    ends[r.partition] = r.offset + 1
                    ev = r.value
                    with lock:
                        before = set(sessions)
                        apply_control(sessions, me, ev)
                        if set(sessions) != before:
                            say(f"{me}: {'adopted' if ev['dst'] == me else 'released'} {ev['sid']} ({ev['service']}) "
                                f"[control partition {r.partition} offset {r.offset}]", "SITE")
        c.close()
    threading.Thread(target=follow, daemon=True).start()

    # 3. publish telemetry
    p = producer(a.bootstrap, f"site-{me}")
    rng = random.Random(me)
    seq = 0
    incarnation = time.time()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    first = True
    try:
        while not stop.is_set():
            with lock:
                snap = dict(sessions)
            demand = sum(SERVICES[s]["cpu"] for s in snap.values())
            used = min(info["cpu"], demand * rng.uniform(0.85, 1.05) + rng.uniform(50, 150))
            seq += 1
            v = {"site": me, "tier": info["tier"], "seq": seq, "ts": time.time(), "incarnation": incarnation,
                 "cpu_used": round(used), "cpu_cap": info["cpu"], "cpu_reserved": demand, "sessions": snap}
            md = p.send(TEL, key=me, value=v).get(timeout=10)
            if first:
                say(f"{me}: publishing telemetry every {a.interval * 1000:.0f} ms to {TEL} partition {md.partition} "
                    f"(key '{me}')", "SITE")
                first = False
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        p.close(timeout=2)


# ============================================================================ monitor
class Monitor:
    """The orchestrator's view, built only from Kafka; detects silent sites and fails them over."""

    def __init__(self, bootstrap, interval=0.5, miss_k=3, quiet=False, group="telerm-monitor"):
        self.bootstrap, self.interval, self.miss_k, self.quiet = bootstrap, interval, miss_k, quiet
        self.group = group
        self.window = miss_k * interval
        self.view = {}                     # site -> last telemetry value
        self.part = {}                     # site -> partition
        self.last_ts = {}                  # site -> producer timestamp of the newest record
        self.failed = {}                   # site -> failure record
        self.pending = {}                  # sid -> {"dst", "t_detect", "t_pub"}
        self.restored = []                 # per-session results
        self.delay_ms = []                 # end-to-end telemetry delay (producer ts -> monitor)
        self.records = 0
        self.events = []
        self.stop = threading.Event()
        self.lag = None

    def ev(self, msg, tag, **kw):
        self.events.append({"t": round(time.time() - T0, 3), "event": msg, **kw})
        if not self.quiet:
            say(msg, tag)

    def run(self):
        ensure_topics(self.bootstrap)
        self.p = producer(self.bootstrap, "telerm-monitor")
        # moves already decided before this monitor started (a restarted monitor must not redo them)
        for r in read_log(self.bootstrap, CTL, "telerm-monitor-replay"):
            if r.value.get("type") == "SITE_FAILED":
                self.failed[r.value["site"]] = {"t_detect": None, "replayed": True}
            elif r.value.get("type") == "SITE_RECOVERED":
                self.failed.pop(r.value["site"], None)
        def make():
            # consumer group: Kafka tracks the monitor's committed offsets; a restarted monitor resumes there
            return KafkaConsumer(TEL, bootstrap_servers=self.bootstrap, client_id="telerm-monitor", group_id=self.group,
                                 auto_offset_reset="latest", enable_auto_commit=True, key_deserializer=StrDe(),
                                 value_deserializer=JsonDe(), fetch_max_wait_ms=FETCH_WAIT_MS)
        c = make()
        self.consumer = c
        while not self.stop.is_set():
            try:
                batches = c.poll(timeout_ms=100)
            except Exception as exc:
                say(f"monitor: consumer error {exc!r}; reconnecting", " !!! ")
                try:
                    c.close()
                except Exception:
                    pass
                time.sleep(0.5)
                c = self.consumer = make()
                continue
            for tp, recs in batches.items():
                for r in recs:
                    self.on_record(r)
            self.check()
        try:
            tps = list(c.assignment())
            ends = c.end_offsets(tps)
            self.lag = {f"{tp.topic}[{tp.partition}]": ends[tp] - c.position(tp) for tp in tps}
        except Exception:
            self.lag = None
        c.close()
        self.p.close(timeout=2)

    def on_record(self, r):
        v = r.value
        site = v["site"]
        now = time.time()
        self.records += 1
        self.delay_ms.append((now - v["ts"]) * 1000)
        if site not in self.view:
            self.ev(f"first telemetry from {site} ({v['tier']}) on partition {r.partition}: "
                    f"{len(v['sessions'])} sessions", "  +  ")
        self.view[site] = v
        self.part[site] = r.partition
        self.last_ts[site] = max(self.last_ts.get(site, 0), v["ts"])
        if site in self.failed and v["ts"] > self.failed[site].get("t_fail_ts", 0):
            self.failed.pop(site)
            self.ev(f"{site} is back (new incarnation, telemetry resumed); hosting {sorted(v['sessions'])}", " +++ ",
                    site=site)
            self.publish(site, {"type": "SITE_RECOVERED", "site": site, "ts": now})
        for sid in list(self.pending):
            pend = self.pending[sid]
            if pend["dst"] == site and sid in v["sessions"]:
                self.pending.pop(sid)
                res = {"sid": sid, "service": v["sessions"][sid], "dst": site, "t_wall": now,
                       "detect_to_restored_s": round(now - pend["t_detect"], 3),
                       "last_record_to_restored_s": round(now - pend["t_last_seen"], 3)}
                self.restored.append(res)
                self.ev(f"{sid} running on {site}: restored {res['detect_to_restored_s']:.2f} s after detection "
                        f"(confirmed by {site}'s own telemetry)", " +++ ", **res)

    def alive(self, site):
        return site not in self.failed and site in self.last_ts and time.time() - self.last_ts[site] <= self.window

    def check(self):
        now = time.time()
        for site, last in list(self.last_ts.items()):
            if site in self.failed:
                continue
            silent = now - last
            if silent > self.window:
                self.failover(site, silent)

    def headroom(self, site, extra):
        v = self.view[site]
        return v["cpu_cap"] - v["cpu_reserved"] - extra.get(site, 0)

    def failover(self, site, silent):
        t_detect = time.time()
        sessions = self.view[site]["sessions"]
        self.failed[site] = {"t_detect": t_detect, "t_fail_ts": self.last_ts[site], "silent_s": silent}
        self.ev(f"DETECTED: no telemetry from {site} for {silent:.2f} s (> {self.miss_k} x {self.interval * 1000:.0f} ms)"
                f" -> site FAILED; its {len(sessions)} sessions from its last telemetry: {sorted(sessions)}",
                " >>> ", site=site, silent_s=round(silent, 3))
        self.publish(site, {"type": "SITE_FAILED", "site": site, "silent_s": round(silent, 3), "ts": t_detect,
                            "sessions": sessions})
        extra = {}
        moved = lost = 0
        for sid, service in sorted(sessions.items(), key=lambda kv: -SERVICES[kv[1]]["cpu"]):
            need = SERVICES[service]["cpu"]
            dst = None
            for tier in SERVICES[service]["tiers"]:
                cands = [s for s, v in self.view.items() if v["tier"] == tier and self.alive(s)
                         and self.headroom(s, extra) >= need]
                if cands:
                    dst = max(cands, key=lambda s: self.headroom(s, extra))
                    break
            if dst is None:
                lost += 1
                self.publish(site, {"type": "LOST", "sid": sid, "service": service, "src": site, "ts": time.time()})
                self.ev(f"{sid} ({service}) cannot be placed: no live site in its latency budget has room", " !!! ")
                continue
            extra[dst] = extra.get(dst, 0) + need
            md = self.publish(dst, {"type": "MOVE", "sid": sid, "service": service, "src": site, "dst": dst,
                                    "ts": time.time()})
            self.pending[sid] = {"dst": dst, "t_detect": t_detect, "t_last_seen": self.last_ts[site]}
            moved += 1
            self.ev(f"MOVE {sid} ({service}, {need} mc) {site} -> {dst} [control partition {md.partition} "
                    f"offset {md.offset}]", " >>> ", sid=sid, dst=dst)
        self.failed[site].update(moved=moved, lost=lost, decided_ms=round((time.time() - t_detect) * 1000, 1))

    def publish(self, key, value):
        return self.p.send(CTL, key=key, value=value).get(timeout=10)

    def dashboard(self):
        rows = []
        for site in SITES:
            v = self.view.get(site)
            if not v:
                rows.append(f"{site}: FAILED (from control log)" if site in self.failed else f"{site}: -")
                continue
            st = "FAILED" if site in self.failed else ("ok" if self.alive(site) else "silent")
            age = time.time() - self.last_ts[site]
            rows.append(f"{site}[p{self.part[site]}] {st:6s} {len(v['sessions']):2d} ses "
                        f"cpu {100 * v['cpu_used'] / v['cpu_cap']:3.0f}% age {age:4.1f}s")
        return " | ".join(rows)


def run_monitor(a):
    m = Monitor(a.bootstrap, a.interval, a.miss_k)
    th = threading.Thread(target=m.run, daemon=True)
    th.start()
    signal.signal(signal.SIGTERM, lambda *_: m.stop.set())
    try:
        while th.is_alive():
            time.sleep(a.dashboard_s)
            say(m.dashboard(), "VIEW ")
    except KeyboardInterrupt:
        m.stop.set()
    th.join(timeout=5)


# ============================================================================ audit / replay
def run_replay(a, quiet=False):
    t0 = time.time()
    tel = read_log(a.bootstrap, TEL, "telerm-audit")
    ctl = read_log(a.bootstrap, CTL, "telerm-audit")
    took = time.time() - t0
    per = {}
    for r in tel:
        d = per.setdefault(r.key, {"records": 0, "partition": r.partition, "incarnations": set(), "first": r.timestamp,
                                   "last": r.timestamp})
        d["records"] += 1
        d["incarnations"].add(r.value["incarnation"])
        d["last"] = r.timestamp
    placement = {}
    for site in SITES:
        s = dict(INITIAL[site])
        for r in ctl:
            apply_control(s, site, r.value)
        placement[site] = s
    last_tel = {}
    for r in tel:
        last_tel[r.key] = r.value["sessions"]
    agree = {site: sorted(placement[site]) == sorted(last_tel.get(site, {})) for site in SITES if site in last_tel}
    out = {"replay_s": round(took, 3), "telemetry_records": len(tel), "control_events": len(ctl),
           "per_site": {k: {"records": v["records"], "partition": v["partition"], "incarnations": len(v["incarnations"]),
                            "span_s": round((v["last"] - v["first"]) / 1000, 1)} for k, v in per.items()},
           "control_log": [{"partition": r.partition, "offset": r.offset, "key": r.key,
                            **{k: r.value[k] for k in ("type", "site", "sid", "service", "src", "dst") if k in r.value}}
                           for r in ctl],
           "placement_from_log": {k: sorted(v) for k, v in placement.items()},
           "log_matches_last_telemetry": agree}
    if not quiet:
        say(f"AUDIT: read {len(tel)} telemetry records and {len(ctl)} control events from offset 0 in {took:.2f} s", "AUDIT")
        for k, v in sorted(out["per_site"].items()):
            say(f"  {k:8s} partition {v['partition']}  {v['records']:4d} records  {v['incarnations']} incarnation(s)  "
                f"over {v['span_s']} s", "AUDIT")
        for e in out["control_log"]:
            say(f"  control [{e['partition']}:{e['offset']}] {e['type']:14s} "
                + " ".join(f"{k}={e[k]}" for k in ("site", "sid", "service", "src", "dst") if k in e), "AUDIT")
        for site, ss in out["placement_from_log"].items():
            say(f"  placement rebuilt from the log: {site:8s} {ss}   matches its last telemetry: "
                f"{agree.get(site)}", "AUDIT")
    return out


def run_reset(a):
    adm = wait_for_broker(a.bootstrap)
    try:
        gone = [t for t in (TEL, CTL) if t in set(adm.list_topics())]
        if gone:
            adm.delete_topics(gone)
            say(f"deleted topics {', '.join(gone)} (fresh start)")
    except UnknownTopicOrPartitionError:
        pass
    finally:
        adm.close()
    # deletion is asynchronous in Kafka: wait until the topics are really gone
    end = time.time() + 30
    while time.time() < end:
        adm = KafkaAdminClient(bootstrap_servers=a.bootstrap, client_id="telerm-demo-admin")
        left = set(adm.list_topics()) & {TEL, CTL}
        adm.close()
        if not left:
            break
        time.sleep(0.5)


# ============================================================================ scripted demo
def run_all(a):
    out = a.out or os.path.join(os.path.dirname(os.path.abspath(__file__)), "results",
                                time.strftime("run-%Y%m%d-%H%M%S"))
    os.makedirs(out, exist_ok=True)
    say(f"Kafka at {a.bootstrap}; topics {TEL}, {CTL} ({PARTITIONS} partitions each)", ">>> ")
    if not a.keep_topics:
        run_reset(a)
    ensure_topics(a.bootstrap)
    procs = {}

    def spawn(site):
        procs[site] = subprocess.Popen([sys.executable, os.path.abspath(__file__), "site", "--id", site,
                                        "--bootstrap", a.bootstrap, "--interval", str(a.interval)],
                                       env={**os.environ, "DEMO_T0": str(T0)})

    m = Monitor(a.bootstrap, a.interval, a.miss_k, group=f"telerm-monitor-{int(T0)}")   # fresh group per run
    th = threading.Thread(target=m.run, daemon=True)
    th.start()
    time.sleep(2)
    for s in SITES:
        spawn(s)
    end = time.time() + 60
    while len(m.view) < len(SITES) and time.time() < end:
        time.sleep(0.2)
    say("all 4 sites visible to the monitor through Kafka", ">>> ")

    def watch(seconds):
        end = time.time() + seconds
        while time.time() < end:
            time.sleep(min(1.0, end - time.time()))
            say(m.dashboard(), "VIEW ")
    watch(a.steady_s)
    victim = a.victim
    say(f"CRASH: kill -9 {victim} (it stops publishing; no goodbye message)", " !!! ")
    t_crash = time.time()
    procs[victim].send_signal(signal.SIGKILL)
    procs[victim].wait()
    n = len(m.view[victim]["sessions"])
    end = time.time() + 30
    while time.time() < end and (victim not in m.failed or len([r for r in m.restored]) < n - m.failed[victim].get("lost", 0)
                                 or m.pending):
        time.sleep(0.1)
    t_ok = time.time()
    watch(a.steady_s)
    say(f"REPAIR: restart {victim}; it rebuilds its state by replaying {CTL} from offset 0", " +++ ")
    spawn(victim)
    end = time.time() + 30
    while time.time() < end and victim in m.failed:
        time.sleep(0.1)
    watch(4)
    m.stop.set()
    th.join(timeout=5)
    for p in procs.values():
        p.send_signal(signal.SIGTERM)
    for p in procs.values():
        try:
            p.wait(timeout=5)
        except subprocess.TimeoutExpired:
            p.kill()
    time.sleep(1)
    audit = run_replay(a)
    det = next((e for e in m.events if e["event"].startswith("DETECTED")), None)
    d = sorted(m.delay_ms)
    rest = [r["detect_to_restored_s"] for r in m.restored]
    rest_crash = [r["t_wall"] - t_crash for r in m.restored]
    summary = {
        "bootstrap": a.bootstrap, "interval_ms": a.interval * 1000, "miss_k": a.miss_k, "victim": victim,
        "telemetry_records_consumed": m.records,
        "telemetry_delay_ms": {"mean": round(statistics.mean(d), 2), "p50": round(d[len(d) // 2], 2),
                               "p95": round(d[int(0.95 * (len(d) - 1))], 2), "max": round(d[-1], 2)} if d else None,
        "detection_after_crash_s": round(det["t"] - (t_crash - T0), 3) if det else None,
        "sessions_on_victim": n, "sessions_restored": len(m.restored),
        "detect_to_restored_s_mean": round(statistics.mean(rest), 3) if rest else None,
        "crash_to_restored_s_mean": round(statistics.mean(rest_crash), 3) if rest_crash else None,
        "crash_to_restored_s_max": round(max(rest_crash), 3) if rest_crash else None,
        "restored": m.restored, "consumer_lag_at_end": m.lag, "audit": audit, "events": m.events,
    }
    json.dump(summary, open(os.path.join(out, "summary.json"), "w"), indent=1)
    L = ["# TeleRM Kafka demo – result", "",
         f"Broker `{a.bootstrap}`; telemetry every {a.interval * 1000:.0f} ms; failure after {a.miss_k} missed periods; "
         f"crashed site `{victim}`.", "", "| Measure | Value |", "|---|---|",
         f"| Telemetry records consumed by the monitor | {m.records} |",
         f"| End-to-end telemetry delay, site → Kafka → monitor (mean / p95 / max ms) | "
         f"{summary['telemetry_delay_ms']['mean']} / {summary['telemetry_delay_ms']['p95']} / {summary['telemetry_delay_ms']['max']} |"
         if d else "| Telemetry delay | n/a |",
         f"| Crash → failure detected (s) | {summary['detection_after_crash_s']} |",
         f"| Sessions on the crashed site / restored elsewhere | {n} / {len(m.restored)} |",
         f"| Detection → session running on its new site, mean (s) | {summary['detect_to_restored_s_mean']} |",
         f"| Crash (kill -9) → session running on its new site, mean / max (s) | {summary['crash_to_restored_s_mean']} / "
         f"{summary['crash_to_restored_s_max']} |",
         f"| Monitor's consumer lag at the end (records) | {m.lag} |",
         f"| Audit: records replayed from offset 0 | {audit['telemetry_records']} telemetry + {audit['control_events']} control, "
         f"{audit['replay_s']} s |",
         f"| Audit: placement rebuilt from the log matches live telemetry | {all(audit['log_matches_last_telemetry'].values())} |",
         "", "Sessions moved:", "", "| Session | Service | New site | Detection → running (s) |", "|---|---|---|---|"]
    L += [f"| {r['sid']} | {r['service']} | {r['dst']} | {r['detect_to_restored_s']} |" for r in m.restored]
    L += ["", "Control log:", "", "| Partition:offset | Event |", "|---|---|"]
    L += [f"| {e['partition']}:{e['offset']} | {e['type']} "
          + " ".join(f"{k}={e[k]}" for k in ("site", "sid", "src", "dst") if k in e) + " |" for e in audit["control_log"]]
    open(os.path.join(out, "summary.md"), "w").write("\n".join(L) + "\n")
    say(f"crash -> detected {summary['detection_after_crash_s']} s; {len(m.restored)}/{n} sessions restored, "
        f"crash -> running {summary['crash_to_restored_s_mean']} s mean; telemetry delay "
        f"{summary['telemetry_delay_ms']['mean'] if d else 'n/a'} ms mean; results in {out}", "DONE ")


def main():
    ap = argparse.ArgumentParser(description="TeleRM Kafka demo: site telemetry and failover")
    ap.add_argument("role", choices=["run", "site", "monitor", "replay", "reset"])
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092"))
    ap.add_argument("--id", choices=list(SITES), help="site: which site")
    ap.add_argument("--interval", type=float, default=0.5, help="telemetry period in seconds")
    ap.add_argument("--miss-k", type=int, default=3, help="missed periods before a site is failed")
    ap.add_argument("--dashboard-s", type=float, default=1.0)
    ap.add_argument("--victim", default="cloud-1", choices=list(SITES))
    ap.add_argument("--steady-s", type=float, default=8.0)
    ap.add_argument("--keep-topics", action="store_true", help="run: do not delete the topics first")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    if a.role == "site" and not a.id:
        ap.error("site needs --id")
    {"run": run_all, "site": run_site, "monitor": run_monitor, "replay": run_replay, "reset": run_reset}[a.role](a)


if __name__ == "__main__":
    main()
