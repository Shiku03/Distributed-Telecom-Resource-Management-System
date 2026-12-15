"""Theme 3 capstone experiments on the resource-manager model.

One-factor-at-a-time sweeps around the default configuration, for the three
policies, 10 seeds each. Also a staleness ablation: how the status-feed interval
(RPC polling for the baseline, Kafka telemetry for the Kafka-based policies)
changes QoS and control traffic.

Output: results/rm_sweeps.json and results/rm_tables.md

    python3 rm_experiments.py [--seeds 10] [--out results]
"""
import argparse
import json
import math
import os
import platform
import statistics
import sys
import time
from dataclasses import asdict
from dataclasses import replace as dc_replace

from rm_sim import POLICIES, TIERS, Cfg, run

T_CRIT = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447,
          7: 2.365, 8: 2.306, 9: 2.262}
METRICS = ["acceptance", "qos_violation", "overload_frac", "lost", "mean_recovery_s",
           "migrations", "util_imbalance", "control_msgs_per_s"]

SWEEPS = {
    "users (request rate)": ("users", [90, 180, 360, 720]),
    "node count multiplier k": ("k", [1, 2, 3, 4]),
    "CPU capacity multiplier": ("cpu_mult", [0.75, 1.0, 1.5]),
    "memory capacity multiplier": ("mem_mult", [0.25, 0.5, 1.0]),
    "bandwidth capacity multiplier": ("bw_mult", [0.25, 0.5, 1.0]),
    "network load (background bw, max fraction)": ("net_load", [0.1, 0.3, 0.5]),
    "failure rate (MTBF per node, s)": ("mtbf_s", [7200.0, 1800.0, 600.0]),
    "data volume (session state, MB)": ("data_mb", [10.0, 100.0, 1000.0]),
}


def ci95(xs):
    xs = [x for x in xs if not (isinstance(x, float) and math.isnan(x))]
    n = len(xs)
    if n == 0:
        return (float("nan"), float("nan"))
    if n == 1:
        return (xs[0], float("nan"))
    return statistics.fmean(xs), T_CRIT.get(n - 1, 1.96) * statistics.stdev(xs) / math.sqrt(n)


def run_cell(cfg, seeds):
    return [run(cfg, s) for s in seeds]


def agg(runs):
    return {k: ci95([r[k] for r in runs]) for k in METRICS}


def paired(a_runs, b_runs, key):
    """Per-seed difference b - a with a 95% CI (common random numbers make this tight)."""
    d = [b[key] - a[key] for a, b in zip(a_runs, b_runs)
         if not (math.isnan(a[key]) or math.isnan(b[key]))]
    return ci95(d)


def fmt(pair, digits=3, scale=1.0, unit=""):
    m, h = pair
    if math.isnan(m):
        return "n/a"
    if math.isnan(h):
        return f"{m * scale:.{digits}f}{unit}"
    return f"{m * scale:.{digits}f} ± {h * scale:.{digits}f}{unit}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=10)
    ap.add_argument("--out", default="results")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    seeds = list(range(1, args.seeds + 1))
    t0 = time.time()

    out = {"meta": {"python": sys.version.split()[0], "platform": platform.platform(),
                    "seeds": seeds, "default_cfg": asdict(Cfg()), "tiers": TIERS,
                    "policies": list(POLICIES)},
           "sweeps": [], "staleness": []}

    # ---- default configuration, all policies
    default = {p: run_cell(Cfg(policy=p), seeds) for p in POLICIES}
    out["default"] = {p: agg(r) for p, r in default.items()}
    out["default_paired"] = {
        "qos_violation": paired(default["baseline"], default["proposed"], "qos_violation"),
        "acceptance": paired(default["baseline"], default["proposed"], "acceptance"),
        "lost": paired(default["baseline"], default["proposed"], "lost"),
    }
    print("default done", round(time.time() - t0), "s", flush=True)

    # ---- factor sweeps
    for label, (field, levels) in SWEEPS.items():
        for lv in levels:
            per_policy = {}
            for p in POLICIES:
                cfg = dc_replace(Cfg(policy=p), **{field: lv})
                per_policy[p] = run_cell(cfg, seeds)
            out["sweeps"].append({
                "factor": label, "field": field, "level": lv,
                "policies": {p: agg(r) for p, r in per_policy.items()},
                "paired_proposed_minus_baseline": {
                    k: paired(per_policy["baseline"], per_policy["proposed"], k)
                    for k in ("qos_violation", "acceptance", "lost")},
            })
            print(f"{label} = {lv} done ({round(time.time() - t0)} s)", flush=True)

    # ---- staleness ablation: feed interval
    for interval in (0.5, 2.0, 5.0, 10.0):
        cfg = Cfg(policy="baseline", poll_s=interval)
        rs = run_cell(cfg, seeds)
        out["staleness"].append({"policy": "baseline (RPC poll)", "interval_s": interval,
                                 "metrics": agg(rs)})
    for interval in (0.25, 0.5, 2.0, 5.0):
        for p in ("kafka_view", "proposed"):
            cfg = Cfg(policy=p, telemetry_s=interval)
            rs = run_cell(cfg, seeds)
            out["staleness"].append({"policy": f"{p} (Kafka telemetry)", "interval_s": interval,
                                     "metrics": agg(rs)})
    print("staleness done", round(time.time() - t0), "s", flush=True)

    with open(os.path.join(args.out, "rm_sweeps.json"), "w") as f:
        json.dump(out, f, indent=2, default=lambda x: None if isinstance(x, float) and math.isnan(x) else str(x))

    # ---- markdown tables
    L = []
    L.append("## Default configuration (180 users, k=1, 10 seeds, 95% CI)\n")
    L.append("| Metric | Baseline | Kafka view only | Proposed |")
    L.append("|---|---|---|---|")
    labels = {"acceptance": ("Acceptance", 100, 1, "%"), "qos_violation": ("QoS violation (% session-s)", 100, 1, "%"),
              "overload_frac": ("Overloaded session-s (%)", 100, 1, "%"), "lost": ("Sessions lost", 1, 1, ""),
              "mean_recovery_s": ("Mean recovery time (s)", 1, 2, ""), "migrations": ("Migrations per run", 1, 0, ""),
              "util_imbalance": ("Load imbalance (std of CPU util)", 1, 3, ""),
              "control_msgs_per_s": ("Control messages per second", 1, 1, "")}
    for k, (name, scale, dig, unit) in labels.items():
        row = [fmt(out["default"][p][k], dig, scale, unit) for p in POLICIES]
        L.append(f"| {name} | " + " | ".join(row) + " |")
    dp = out["default_paired"]
    L.append(f"\nPaired difference, proposed − baseline (same seeds): QoS violation "
             f"{fmt(dp['qos_violation'], 1, 100, ' pp')}, acceptance {fmt(dp['acceptance'], 1, 100, ' pp')}, "
             f"sessions lost {fmt(dp['lost'], 1)}.\n")

    L.append("## Factor sweeps (one factor at a time; other factors at default)\n")
    L.append("| Factor | Level | Policy | Acceptance | QoS violation | Lost | Mean recovery (s) | Migrations | Control msgs/s |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    for s in out["sweeps"]:
        for p in POLICIES:
            a = s["policies"][p]
            L.append(f"| {s['factor']} | {s['level']:g} | {p} | {fmt(a['acceptance'], 1, 100, '%')} | "
                     f"{fmt(a['qos_violation'], 1, 100, '%')} | {fmt(a['lost'], 1)} | "
                     f"{fmt(a['mean_recovery_s'], 2)} | {fmt(a['migrations'], 0)} | "
                     f"{fmt(a['control_msgs_per_s'], 1)} |")
    L.append("\n## Paired differences, proposed − baseline, per sweep level\n")
    L.append("| Factor | Level | Δ QoS violation (pp) | Δ Acceptance (pp) | Δ Sessions lost |")
    L.append("|---|---|---|---|---|")
    for s in out["sweeps"]:
        pp = s["paired_proposed_minus_baseline"]
        L.append(f"| {s['factor']} | {s['level']:g} | {fmt(pp['qos_violation'], 1, 100)} | "
                 f"{fmt(pp['acceptance'], 1, 100)} | {fmt(pp['lost'], 1)} |")
    L.append("\n## Staleness ablation (status-feed interval)\n")
    L.append("| Policy | Interval (s) | QoS violation | Overloaded s (%) | Control msgs/s | Acceptance |")
    L.append("|---|---|---|---|---|---|")
    for s in out["staleness"]:
        a = s["metrics"]
        L.append(f"| {s['policy']} | {s['interval_s']:g} | {fmt(a['qos_violation'], 1, 100, '%')} | "
                 f"{fmt(a['overload_frac'], 1, 100, '%')} | {fmt(a['control_msgs_per_s'], 1)} | "
                 f"{fmt(a['acceptance'], 1, 100, '%')} |")
    with open(os.path.join(args.out, "rm_tables.md"), "w") as f:
        f.write("\n".join(L) + "\n")
    print(f"done in {round(time.time() - t0)} s", flush=True)


if __name__ == "__main__":
    main()
