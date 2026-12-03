"""Milestone 12 benchmarks: distributed file system.

1. Write and read throughput (3 DataNodes, replication 2, 64 KB chunks), 3 repetitions.
2. Availability vs replication factor under DataNode crashes:
     single crash (1 of 3 DataNodes) and double crash (2 of 3, simultaneous).
   For each: readable fraction of chunks immediately after the crash (before the NameNode
   notices), time to dead-node detection, and whether replication is restored.

Localhost sockets, in-memory chunk storage. Throughput describes this host's RPC and
base64 path, not disk or network performance.
"""
import argparse
import json
import math
import os
import platform
import statistics
import sys
import time

from dfs import DataNode, DFSClient, NameNode
from rpc import RPCError, RemoteError, RPCServer

T_CRIT = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571}


def ci95(xs):
    n = len(xs)
    if n == 1:
        return xs[0], float("nan")
    return statistics.fmean(xs), T_CRIT.get(n - 1, 1.96) * statistics.stdev(xs) / math.sqrt(n)


def cluster(R, n_dn=3, dead_after=3.0):
    nn = NameNode(replication=R, dead_after_s=dead_after, check_every_s=0.5)
    srv = RPCServer(nn.handlers()).start()
    dns = [DataNode(f"dn{i}", srv.address, hb_every_s=0.5).start() for i in range(n_dn)]
    nn.start_monitor()
    time.sleep(0.6)
    return nn, srv, dns


def teardown(nn, srv, dns):
    nn.stop_monitor()
    for d in dns:
        try:
            d.kill()
        except Exception:
            pass
    srv.stop()


def throughput(size_mb, reps):
    nn, srv, dns = cluster(2)
    cli = DFSClient(srv.address, chunk_size=64 * 1024)
    data = os.urandom(int(size_mb * 2 ** 20))
    w, r = [], []
    try:
        for i in range(reps):
            t = time.perf_counter()
            cli.write(f"/t{i}", data)
            w.append(len(data) / 2 ** 20 / (time.perf_counter() - t))
            t = time.perf_counter()
            back = cli.read(f"/t{i}")
            r.append(len(back) / 2 ** 20 / (time.perf_counter() - t))
            assert back == data, "read-back mismatch"
    finally:
        cli.close()
        teardown(nn, srv, dns)
    return w, r


def chunk_readable_fraction(cli, path):
    meta = cli.nn.call("lookup", path=path)
    ok = 0
    for c in meta:
        for r in c["replicas"]:
            try:
                cli._dn_client(r["addr"]).call("fetch", chunk_id=c["id"])
                ok += 1
                break
            except (RPCError, RemoteError):
                continue
    return ok / len(meta)


def availability(R, n_crash, reps):
    rows = []
    for _ in range(reps):
        nn, srv, dns = cluster(R)
        cli = DFSClient(srv.address, chunk_size=64 * 1024)
        try:
            cli.write("/a", os.urandom(2 * 2 ** 20))
            for d in dns[:n_crash]:
                d.kill()
            t_kill = time.monotonic()
            immediate = chunk_readable_fraction(cli, "/a")
            detect = restore = None
            dead_names = {f"dn{i}" for i in range(n_crash)}
            deadline = t_kill + 15
            while time.monotonic() < deadline:
                st = nn.status()
                if detect is None and dead_names <= set(st["dead"]):
                    detect = time.monotonic() - t_kill
                if detect is not None and st["under_replicated"] == 0:
                    restore = time.monotonic() - t_kill
                    break
                time.sleep(0.1)
            after = chunk_readable_fraction(cli, "/a")
            rows.append({"readable_immediately": immediate, "detect_s": detect,
                         "restored_s": restore, "readable_after": after,
                         "under_replicated_end": nn.status()["under_replicated"]})
        finally:
            cli.close()
            teardown(nn, srv, dns)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="results")
    ap.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    t0 = time.time()
    res = {"meta": {"python": sys.version.split()[0], "platform": platform.platform(),
                    "datanodes": 3, "chunk_kb": 64, "reps": args.reps},
           "throughput": {}, "availability": {}}
    for size in (0.25, 1.0, 4.0):
        w, r = throughput(size, args.reps)
        res["throughput"][str(size)] = {"write_MBps": ci95(w), "read_MBps": ci95(r)}
    for R in (1, 2, 3):
        for n_crash in (1, 2):
            rows = availability(R, n_crash, args.reps)
            res["availability"][f"R={R},crash={n_crash}"] = {
                "runs": rows,
                "readable_immediately": ci95([r["readable_immediately"] for r in rows]),
                "detect_s": ci95([r["detect_s"] for r in rows if r["detect_s"] is not None])
                if any(r["detect_s"] is not None for r in rows) else (float("nan"), float("nan")),
                "readable_after": ci95([r["readable_after"] for r in rows]),
                "replication_restored": sum(1 for r in rows if r["restored_s"] is not None),
            }
            print(f"R={R} crash={n_crash} done ({round(time.time() - t0)} s)", flush=True)
    with open(os.path.join(args.out, "m12_bench.json"), "w") as f:
        json.dump(res, f, indent=2, default=lambda x: None if isinstance(x, float) and math.isnan(x) else str(x))

    def f(pair, d=2, s=1.0, u=""):
        m, h = pair
        if math.isnan(m):
            return "n/a"
        return f"{m * s:.{d}f}{u}" if math.isnan(h) else f"{m * s:.{d}f} ± {h * s:.{d}f}{u}"

    L = ["## M12 DFS throughput (3 DataNodes, R = 2, 64 KB chunks, 3 repetitions)\n",
         "| File size | Write (MB/s) | Read (MB/s) |", "|---|---|---|"]
    for size, d in res["throughput"].items():
        L.append(f"| {float(size):g} MB | {f(d['write_MBps'], 1)} | {f(d['read_MBps'], 1)} |")
    L += ["\n## M12 availability under DataNode crashes (2 MB file, 32 chunks, 3 repetitions)\n",
          "| Replication R | Crashed DataNodes | Readable immediately after crash | Dead-node detection (s) | Replication restored | Readable after repair |",
          "|---|---|---|---|---|---|"]
    for key, d in res["availability"].items():
        R = key.split(",")[0].split("=")[1]
        crash = key.split(",")[1].split("=")[1]
        n = len(d["runs"])
        L.append(f"| {R} | {crash} of 3 | {f(d['readable_immediately'], 1, 100, '%')} | "
                 f"{f(d['detect_s'], 2)} | {d['replication_restored']}/{n} runs | "
                 f"{f(d['readable_after'], 1, 100, '%')} |")
    with open(os.path.join(args.out, "m12_tables.md"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print("\n".join(L))
    print(f"done in {round(time.time() - t0)} s")


if __name__ == "__main__":
    main()
