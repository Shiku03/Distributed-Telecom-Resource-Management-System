"""Milestone 11 benchmarks.

1. RPC vs REST: latency (sequential calls) and throughput (8 concurrent clients),
   256-byte payloads, 5 repetitions, 95% CI.
2. Cached read vs plain read on a 64 KB value (latency, 5 repetitions).
3. Distributed state consistency: 8 clients x 200 increments on one shared counter,
   naive read-modify-write vs compare-and-set. Lost updates and RPC cost per increment.

All traffic is localhost TCP on this machine. Absolute numbers describe this host;
the comparisons are what carry over.
"""
import argparse
import json
import math
import os
import platform
import statistics
import sys
import threading
import time

from dsm import DSMClient, StateStore
from rpc import RESTClient, RESTServer, RPCClient, RPCServer

T_CRIT = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571}


def ci95(xs):
    n = len(xs)
    if n == 1:
        return xs[0], float("nan")
    return statistics.fmean(xs), T_CRIT.get(n - 1, 1.96) * statistics.stdev(xs) / math.sqrt(n)


def pct(xs, p):
    s = sorted(xs)
    return s[min(len(s) - 1, int(p * len(s)))]


def echo(data):
    return data


def latency(client, n, payload):
    lat = []
    for _ in range(n):
        t = time.perf_counter()
        client.call("echo", data=payload)
        lat.append((time.perf_counter() - t) * 1000.0)
    return lat


def throughput(make_client, threads, per_thread, payload):
    clients = [make_client() for _ in range(threads)]

    def work(c):
        for _ in range(per_thread):
            c.call("echo", data=payload)

    ts = [threading.Thread(target=work, args=(c,)) for c in clients]
    t0 = time.perf_counter()
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return threads * per_thread / (time.perf_counter() - t0)


def bench_transport(reps, n_seq, threads, per_thread):
    payload = "x" * 256
    out = {"rpc": {"p50": [], "p95": [], "p99": [], "mean": [], "ops": []},
           "rest": {"p50": [], "p95": [], "p99": [], "mean": [], "ops": []}}
    for _ in range(reps):
        rpc_srv = RPCServer({"echo": echo}).start()
        rest_srv = RESTServer({"echo": echo}).start()
        try:
            for name, addr, cls in (("rpc", rpc_srv.address, RPCClient),
                                    ("rest", rest_srv.address, RESTClient)):
                c = cls(addr)
                latency(c, 200, payload)                      # warm-up
                lat = latency(c, n_seq, payload)
                c.close() if hasattr(c, "close") else None
                out[name]["p50"].append(pct(lat, 0.50))
                out[name]["p95"].append(pct(lat, 0.95))
                out[name]["p99"].append(pct(lat, 0.99))
                out[name]["mean"].append(statistics.fmean(lat))
                out[name]["ops"].append(throughput(lambda a=addr, cl=cls: cl(a), threads, per_thread, payload))
        finally:
            rpc_srv.stop()
            rest_srv.stop()
    return {k: {m: ci95(v) for m, v in d.items()} for k, d in out.items()}


def bench_cache(reps, reads=500):
    payload = "v" * 65536
    out = {"plain_get_ms": [], "cached_get_ms": [], "cache_hit_rate": []}
    for _ in range(reps):
        store = StateStore()
        srv = RPCServer(store.handlers()).start()
        store.put_cas("blob", payload)
        c = DSMClient(srv.address)
        try:
            t = time.perf_counter()
            for _ in range(reads):
                c.get("blob")
            out["plain_get_ms"].append((time.perf_counter() - t) * 1000 / reads)
            c2 = DSMClient(srv.address)
            c2.cached_get("blob")
            t = time.perf_counter()
            for _ in range(reads):
                c2.cached_get("blob")
            out["cached_get_ms"].append((time.perf_counter() - t) * 1000 / reads)
            out["cache_hit_rate"].append(c2.cache_hits / (c2.cache_hits + c2.cache_misses))
            c.close()
            c2.close()
        finally:
            srv.stop()
    return {k: ci95(v) for k, v in out.items()}


def bench_consistency(mode, reps, clients=8, incs=200):
    rows = []
    for _ in range(reps):
        store = StateStore()
        srv = RPCServer(store.handlers()).start()
        store.put_cas("ctr", 0)
        cls = [DSMClient(srv.address) for _ in range(clients)]

        def work(c):
            for _ in range(incs):
                if mode == "naive":
                    c.naive_update("ctr", lambda v: (v or 0) + 1)
                else:
                    c.cas_update("ctr", lambda v: (v or 0) + 1)

        ts = [threading.Thread(target=work, args=(c,)) for c in cls]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        expected = clients * incs
        final = store.get("ctr")["value"]
        rpcs = sum(c.rpc.calls for c in cls)
        rows.append({"expected": expected, "final": final, "lost": expected - final,
                     "rpc_per_increment": rpcs / expected})
        for c in cls:
            c.close()
        srv.stop()
    return {"runs": rows,
            "lost_mean": ci95([r["lost"] for r in rows]),
            "rpc_per_increment": ci95([r["rpc_per_increment"] for r in rows])}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="results")
    ap.add_argument("--reps", type=int, default=5)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    t0 = time.time()
    res = {
        "meta": {"python": sys.version.split()[0], "platform": platform.platform(),
                 "cpu_count": os.cpu_count(), "reps": args.reps,
                 "payload_bytes": 256, "seq_calls": 2000, "threads": 8, "calls_per_thread": 1500},
        "transport": bench_transport(args.reps, 2000, 8, 1500),
        "cache": bench_cache(args.reps),
        "consistency_naive": bench_consistency("naive", args.reps),
        "consistency_cas": bench_consistency("cas", args.reps),
    }
    with open(os.path.join(args.out, "m11_bench.json"), "w") as f:
        json.dump(res, f, indent=2, default=lambda x: None if isinstance(x, float) and math.isnan(x) else str(x))

    def f(pair, d=2, s=1.0, u=""):
        m, h = pair
        return f"{m * s:.{d}f}{u}" if math.isnan(h) else f"{m * s:.{d}f} ± {h * s:.{d}f}{u}"

    tr = res["transport"]
    L = ["## M11 transport: RPC vs REST (256 B payload, 5 repetitions, 95% CI)\n",
         "| Transport | Mean latency (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Throughput, 8 clients (calls/s) |",
         "|---|---|---|---|---|---|"]
    for name, label in (("rpc", "Custom RPC (length-prefixed JSON)"), ("rest", "REST (HTTP/1.1 keep-alive, JSON)")):
        d = tr[name]
        L.append(f"| {label} | {f(d['mean'], 3)} | {f(d['p50'], 3)} | {f(d['p95'], 3)} | "
                 f"{f(d['p99'], 3)} | {f(d['ops'], 0)} |")
    c = res["cache"]
    L += ["\n## M11 read path: plain get vs version-validated cache (64 KB value)\n",
          "| Read | Mean latency per read (ms) | Cache hit rate |", "|---|---|---|",
          f"| Plain get (full value every time) | {f(c['plain_get_ms'], 3)} | – |",
          f"| Cached get (version check, value on hit) | {f(c['cached_get_ms'], 3)} | {f(c['cache_hit_rate'], 3)} |"]
    cn, cc = res["consistency_naive"], res["consistency_cas"]
    L += ["\n## M11 consistency: 8 clients x 200 increments on one shared counter\n",
          "| Write mode | Expected | Final value (mean) | Lost updates (mean ± CI) | RPC calls per increment |",
          "|---|---|---|---|---|",
          f"| Naive read-modify-write | 1600 | {statistics.fmean(r['final'] for r in cn['runs']):.0f} | "
          f"{f(cn['lost_mean'], 1)} | {f(cn['rpc_per_increment'], 2)} |",
          f"| Compare-and-set with request ids | 1600 | {statistics.fmean(r['final'] for r in cc['runs']):.0f} | "
          f"{f(cc['lost_mean'], 1)} | {f(cc['rpc_per_increment'], 2)} |"]
    with open(os.path.join(args.out, "m11_tables.md"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))
    print(f"done in {round(time.time() - t0)} s")


if __name__ == "__main__":
    main()
