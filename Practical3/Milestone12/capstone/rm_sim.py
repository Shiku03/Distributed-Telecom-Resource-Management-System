"""Theme 3 - discrete-event model of the distributed telecom resource manager.

Nodes sit in three tiers (edge, core, cloud) with CPU, memory and bandwidth.
Sessions arrive, need resources for a while and leave. Latency-critical sessions
must be placed within 10 ms of their access point (edge or core); normal ones
within 50 ms. Each node has background CPU and network load that the allocator
cannot see directly, so it must learn it from a status feed.

Three policies share one workload per seed (common random numbers):

  baseline    static first-fit in tier order; the status view comes from RPC polling
              every poll_s; sessions on a failed node are lost; no rebalancing.
  kafka_view  as baseline, but the status view comes from node telemetry published
              to a Kafka topic (telemetry_s); placement avoids nodes whose telemetry
              has stopped; sessions on a failed node are still lost.
  proposed    kafka_view + edge-aware best-fit (lowest tier that fits, then tightest
              fit) + failover of sessions from nodes whose telemetry has stopped +
              rebalancing of overloaded nodes (with a data-volume migration cost).

Telemetry goes through bus.InMemoryBus (Kafka semantics). The allocator polls the
topic every consumer_s. Real broker latency is NOT modelled beyond that cadence.
"""
import heapq
import math
import random
import statistics
from dataclasses import dataclass

from bus import InMemoryBus, TELEMETRY_TOPIC

TIERS = {
    "edge":  dict(rtt=1.0,  n=4, cpu=8,  mem=16,  bw=1000),
    "core":  dict(rtt=5.0,  n=2, cpu=32, mem=64,  bw=10000),
    "cloud": dict(rtt=20.0, n=1, cpu=64, mem=256, bw=40000),
}
BUDGET_MS = {"critical": 10.0, "normal": 50.0}
POLICIES = ("baseline", "kafka_view", "proposed")


@dataclass
class Cfg:
    policy: str = "proposed"
    users: int = 180
    per_user_rate: float = 1 / 300      # sessions per user per second (default ~70% offered load)
    k: int = 1                          # node-count multiplier
    cpu_mult: float = 1.0
    mem_mult: float = 1.0
    bw_mult: float = 1.0
    bg_cpu_max: float = 0.30            # background CPU, fraction of capacity (upper bound)
    net_load: float = 0.30              # background bandwidth, fraction of capacity (upper bound)
    mtbf_s: float = 1800.0
    mttr_s: float = 60.0
    data_mb: float = 100.0              # session state size; drives migration time
    migrate_mbps: float = 100.0
    crit_frac: float = 0.4
    mem_demand: tuple = (0.5, 2.0)      # GB per session, uniform
    bw_demand: tuple = (20.0, 150.0)    # Mbps per session, uniform (wide enough to bind at bw_mult < 1)
    hold_mean_s: float = 120.0
    horizon_s: float = 3600.0
    warmup_s: float = 300.0             # arrivals before this are not counted for acceptance
    poll_s: float = 2.0                 # baseline RPC polling interval
    telemetry_s: float = 0.5            # node telemetry publish interval
    consumer_s: float = 0.1             # allocator consumer poll interval
    hb_missed: int = 3
    rebal_s: float = 5.0
    rebal_hi: float = 0.85
    rebal_lo: float = 0.60
    max_moves: int = 2
    sample_s: float = 0.5


class Sim:
    def __init__(self, cfg: Cfg, seed: int):
        if cfg.policy not in POLICIES:
            raise ValueError(f"unknown policy {cfg.policy!r}")
        self.c = cfg
        self.rng = random.Random(seed)
        self.t = 0.0
        self._seq = 0
        self._ev = []
        self._next_sid = 0
        self.bus = InMemoryBus()
        self.bus.create_topic(TELEMETRY_TOPIC, partitions=3)

        self.nodes = []
        for tier, spec in TIERS.items():
            for _ in range(spec["n"] * cfg.k):
                i = len(self.nodes)
                self.nodes.append({
                    "id": i, "tier": tier, "rtt": spec["rtt"],
                    "cpu": spec["cpu"] * cfg.cpu_mult, "mem": spec["mem"] * cfg.mem_mult,
                    "bw": spec["bw"] * cfg.bw_mult,
                    "up": True, "cpu_used": 0.0, "mem_used": 0.0, "bw_used": 0.0,
                    "bg_cpu": 0.0, "bg_bw": 0.0, "sess": set(),
                })
        n = len(self.nodes)
        self.view_bg_cpu = [0.0] * n     # allocator's view of background load
        self.view_bg_bw = [0.0] * n
        self.last_seen = [0.0] * n       # time of the last status update per node
        self.view_up = [True] * n
        self.suspect = set()
        self.sessions = {}               # sid -> session (placed, or waiting for failover)

        self.m = {k: 0 for k in (
            "arrivals", "accepted", "rej_nocand", "rej_conflict", "lost", "recovered",
            "migrations", "failures", "control_msgs", "telemetry_pub", "consumed", "polls")}
        self.m.update(mig_s=0.0, outage_s=0.0, overload_s=0.0, active_s=0.0,
                      util_sum=0.0, util_std_sum=0.0, util_n=0)
        self.rec_times = []

        # initial events
        self._push(self.rng.expovariate(cfg.users * cfg.per_user_rate), "arrive")
        for nd in self.nodes:
            i = nd["id"]
            self._push(self.rng.expovariate(1 / cfg.mtbf_s), "fail", i)
            self._push(self.rng.uniform(0, cfg.telemetry_s), "telem", i)
            self._push(self.rng.uniform(1, 5), "bg", i)
        self._push(0.0, "poll" if cfg.policy == "baseline" else "consume")
        if cfg.policy == "proposed":
            self._push(cfg.rebal_s, "rebal")
        self._push(cfg.sample_s, "sample")

    # ------------------------------------------------------------ event loop
    def _push(self, t, kind, data=None):
        self._seq += 1
        heapq.heappush(self._ev, (t, self._seq, kind, data))

    def run(self):
        H = self.c.horizon_s
        while self._ev and self._ev[0][0] <= H:
            t, _, kind, data = heapq.heappop(self._ev)
            self.t = t
            getattr(self, "_on_" + kind)(data)
        return self._summary()

    # ------------------------------------------------------------ handlers
    def _on_arrive(self, _):
        c = self.c
        self._push(self.t + self.rng.expovariate(c.users * c.per_user_rate), "arrive")
        crit = self.rng.random() < c.crit_frac
        sid = self._next_sid
        self._next_sid += 1
        sess = {"sid": sid, "cpu": self.rng.uniform(0.5, 2.0),
                "mem": self.rng.uniform(c.mem_demand[0], c.mem_demand[1]),
                "bw": self.rng.uniform(c.bw_demand[0], c.bw_demand[1]), "crit": crit,
                "budget": BUDGET_MS["critical" if crit else "normal"], "node": None,
                "end": self.t + self.rng.expovariate(1 / c.hold_mean_s),
                "outage_since": None, "data_mb": c.data_mb}
        counted = self.t >= c.warmup_s
        if counted:
            self.m["arrivals"] += 1
        status, _ = self._place(sess)
        if status == "ok":
            if counted:
                self.m["accepted"] += 1
            self._push(sess["end"], "depart", sid)
        elif counted:
            self.m["rej_nocand" if status == "nocand" else "rej_conflict"] += 1

    def _on_depart(self, sid):
        s = self.sessions.get(sid)
        if s is None:
            return                                   # already lost
        if s["outage_since"] is not None:
            self.m["outage_s"] += self.t - s["outage_since"]
        self._unplace(s)
        del self.sessions[sid]

    def _on_fail(self, i):
        nd = self.nodes[i]
        nd["up"] = False
        self.m["failures"] += 1
        for sid in sorted(nd["sess"]):
            s = self.sessions[sid]
            if s["outage_since"] is None:
                s["outage_since"] = self.t
            if self.c.policy != "proposed":          # no failover: the sessions die with the node
                self._lose(sid)
        self._push(self.t + self.rng.expovariate(1 / self.c.mttr_s), "repair", i)

    def _on_repair(self, i):
        nd = self.nodes[i]
        for sid in sorted(nd["sess"]):                # ended while the node was down
            self._lose(sid)
        nd.update(up=True, cpu_used=0.0, mem_used=0.0, bw_used=0.0, bg_cpu=0.0, bg_bw=0.0)
        nd["sess"].clear()
        self._push(self.t + self.rng.expovariate(1 / self.c.mtbf_s), "fail", i)

    def _on_bg(self, i):
        nd = self.nodes[i]
        if nd["up"]:
            nd["bg_cpu"] = self.rng.uniform(0, self.c.bg_cpu_max) * nd["cpu"]
            nd["bg_bw"] = self.rng.uniform(0, self.c.net_load) * nd["bw"]
        self._push(self.t + self.rng.uniform(1, 5), "bg", i)

    def _on_telem(self, i):
        nd = self.nodes[i]
        if nd["up"] and self.c.policy != "baseline":   # baseline has no Kafka feed
            self.bus.publish(TELEMETRY_TOPIC, i,
                             {"node": i, "cpu_bg": nd["bg_cpu"], "bw_bg": nd["bg_bw"]}, ts=self.t)
            self.m["telemetry_pub"] += 1
            self.m["control_msgs"] += 1
        self._push(self.t + self.c.telemetry_s, "telem", i)

    def _on_consume(self, _):
        recs = self.bus.poll("allocator", TELEMETRY_TOPIC, max_records=1_000_000)
        self.m["consumed"] += len(recs)
        self.m["control_msgs"] += len(recs)
        for r in recs:
            nid = r["value"]["node"]
            self.view_bg_cpu[nid] = r["value"]["cpu_bg"]
            self.view_bg_bw[nid] = r["value"]["bw_bg"]
            self.last_seen[nid] = r["ts"]
        self._refresh_view()
        self._push(self.t + self.c.consumer_s, "consume")

    def _on_poll(self, _):
        for nd in self.nodes:
            self.m["control_msgs"] += 2              # request + response
            if nd["up"]:
                i = nd["id"]
                self.view_bg_cpu[i] = nd["bg_cpu"]
                self.view_bg_bw[i] = nd["bg_bw"]
                self.last_seen[i] = self.t
        self.m["polls"] += 1
        self._refresh_view()
        self._push(self.t + self.c.poll_s, "poll")

    def _on_rebal(self, _):
        c = self.c
        moves = 0
        for src in sorted(self.nodes, key=lambda n: -self._view_util(n)):
            if moves >= c.max_moves:
                break
            if not self.view_up[src["id"]] or self._view_util(src) <= c.rebal_hi:
                continue
            for sid in sorted(src["sess"], key=lambda x: self.sessions[x]["cpu"]):
                if moves >= c.max_moves or self._view_util(src) <= c.rebal_hi:
                    break
                s = self.sessions[sid]
                tgt = self._migration_target(s, src["id"])
                if tgt is None:
                    continue
                self._unplace(s)
                self._commit(s, tgt)
                self.m["migrations"] += 1
                self.m["mig_s"] += s["data_mb"] / c.migrate_mbps
                moves += 1
        self._push(self.t + c.rebal_s, "rebal")

    def _on_sample(self, _):
        c = self.c
        dt = c.sample_s
        utils = []
        for nd in self.nodes:
            k = len(nd["sess"])
            self.m["active_s"] += k * dt
            if nd["up"]:
                cpu_now = nd["cpu_used"] + nd["bg_cpu"]
                utils.append(cpu_now / nd["cpu"])
                if self.t >= c.warmup_s and (cpu_now > nd["cpu"] or
                                             nd["bw_used"] + nd["bg_bw"] > nd["bw"]):
                    self.m["overload_s"] += k * dt
        if self.t >= c.warmup_s and utils:
            self.m["util_sum"] += statistics.fmean(utils)
            self.m["util_std_sum"] += statistics.pstdev(utils)
            self.m["util_n"] += 1
        self._push(self.t + dt, "sample")

    # ------------------------------------------------------------ policy helpers
    def _window(self):
        c = self.c
        return c.hb_missed * (c.poll_s if c.policy == "baseline" else c.telemetry_s)

    def _refresh_view(self):
        window = self._window()
        newly_suspect = []
        for nd in self.nodes:                       # pass 1: update the whole view
            i = nd["id"]
            up = (self.t - self.last_seen[i]) <= window
            self.view_up[i] = up
            if not up and i not in self.suspect:
                self.suspect.add(i)
                newly_suspect.append(i)
            elif up and i in self.suspect:
                self.suspect.discard(i)
        if self.c.policy == "proposed":             # pass 2: fail over on a consistent view
            for i in newly_suspect:
                self._failover(i)

    def _view_feasible(self, nd, s):
        i = nd["id"]
        return (nd["cpu_used"] + self.view_bg_cpu[i] + s["cpu"] <= nd["cpu"]
                and nd["mem_used"] + s["mem"] <= nd["mem"]
                and nd["bw_used"] + self.view_bg_bw[i] + s["bw"] <= nd["bw"])

    def _view_util(self, nd):
        return (nd["cpu_used"] + self.view_bg_cpu[nd["id"]]) / nd["cpu"]

    def _place(self, s, exclude=()):
        cands = []
        for nd in self.nodes:
            if nd["id"] in exclude or not self.view_up[nd["id"]] or s["budget"] < nd["rtt"]:
                continue
            if not self._view_feasible(nd, s):
                continue
            resid = nd["cpu"] - nd["cpu_used"] - self.view_bg_cpu[nd["id"]] - s["cpu"]
            cands.append((nd, resid))
        if not cands:
            return "nocand", None
        if self.c.policy == "proposed":
            cands.sort(key=lambda x: (x[0]["rtt"], x[1]))        # edge-aware best fit
        else:
            cands.sort(key=lambda x: x[0]["id"])                 # static first fit
        nd = cands[0][0]
        if not self._truly_fits(nd, s):                          # ground truth, not the view
            return "conflict", nd["id"]
        self._commit(s, nd)
        return "ok", nd["id"]

    def _truly_fits(self, nd, s):
        return (nd["up"] and nd["cpu_used"] + nd["bg_cpu"] + s["cpu"] <= nd["cpu"]
                and nd["mem_used"] + s["mem"] <= nd["mem"]
                and nd["bw_used"] + nd["bg_bw"] + s["bw"] <= nd["bw"])

    def _migration_target(self, s, src_id):
        best = None
        for nd in self.nodes:
            if nd["id"] == src_id or not self.view_up[nd["id"]] or s["budget"] < nd["rtt"]:
                continue
            if not self._view_feasible(nd, s):
                continue
            after = (nd["cpu_used"] + self.view_bg_cpu[nd["id"]] + s["cpu"]) / nd["cpu"]
            if after > self.c.rebal_lo:
                continue
            key = (nd["rtt"], after)
            if best is None or key < best[0]:
                best = (key, nd)
        if best is None or not self._truly_fits(best[1], s):
            return None
        return best[1]

    def _failover(self, i):
        nd = self.nodes[i]
        for sid in sorted(nd["sess"], key=lambda x: (not self.sessions[x]["crit"], x)):
            s = self.sessions[sid]
            self._unplace(s)
            status, _ = self._place(s, exclude={i})
            if status == "ok":
                since = s["outage_since"] if s["outage_since"] is not None else self.t
                self.m["outage_s"] += self.t - since
                self.rec_times.append(self.t - since)
                self.m["recovered"] += 1
                s["outage_since"] = None
            else:
                self._lose(sid)

    def _commit(self, s, nd):
        s["node"] = nd["id"]
        nd["sess"].add(s["sid"])
        nd["cpu_used"] += s["cpu"]
        nd["mem_used"] += s["mem"]
        nd["bw_used"] += s["bw"]
        self.sessions[s["sid"]] = s

    def _unplace(self, s):
        if s["node"] is None:
            return
        nd = self.nodes[s["node"]]
        nd["sess"].discard(s["sid"])
        nd["cpu_used"] -= s["cpu"]
        nd["mem_used"] -= s["mem"]
        nd["bw_used"] -= s["bw"]
        s["node"] = None

    def _lose(self, sid):
        s = self.sessions.pop(sid)
        self._unplace(s)
        since = s["outage_since"] if s["outage_since"] is not None else self.t
        end = min(s["end"], self.c.horizon_s)
        self.m["outage_s"] += max(0.0, end - since)
        self.m["lost"] += 1

    # ------------------------------------------------------------ results
    def _summary(self):
        m, c = self.m, self.c
        for s in self.sessions.values():                         # still waiting at horizon
            if s["outage_since"] is not None:
                m["outage_s"] += c.horizon_s - s["outage_since"]
        arr = m["arrivals"]
        active = m["active_s"] or float("nan")
        qos_bad = m["overload_s"] + m["outage_s"] + m["mig_s"]
        return {
            "policy": c.policy,
            "acceptance": m["accepted"] / arr if arr else float("nan"),
            "rej_nocand": m["rej_nocand"], "rej_conflict": m["rej_conflict"],
            "lost": m["lost"], "recovered": m["recovered"],
            "failures": m["failures"],
            "mean_recovery_s": statistics.fmean(self.rec_times) if self.rec_times else float("nan"),
            "qos_violation": qos_bad / active,
            "overload_frac": m["overload_s"] / active,
            "outage_session_s": m["outage_s"],
            "migrations": m["migrations"], "mig_s": m["mig_s"],
            "util_mean": m["util_sum"] / m["util_n"] if m["util_n"] else float("nan"),
            "util_imbalance": m["util_std_sum"] / m["util_n"] if m["util_n"] else float("nan"),
            "control_msgs_per_s": m["control_msgs"] / c.horizon_s,
            "telemetry_msgs": m["telemetry_pub"], "consumed_msgs": m["consumed"],
        }


def run(cfg: Cfg, seed: int):
    return Sim(cfg, seed).run()
