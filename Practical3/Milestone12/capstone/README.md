# Capstone model and M11 micro-benchmarks

This folder holds the parts of the Week 11–12 prototype (`Practical3/theme3`) that the S12 report
still uses. The live system itself is in the parent folder (`telerm/`); everything here is
either a **model** of its policies or a transport micro-benchmark.

| File | What it is |
|---|---|
| `rm_sim.py` | Discrete-event model of the resource manager: baseline (stale RPC polling, no failover), Kafka-view-only, proposed (telemetry view + failover + edge-aware placement + rebalancing). Common random numbers across policies. |
| `rm_experiments.py` | One-factor-at-a-time sweeps over every factor in §5 of the brief (nodes, users, bandwidth, CPU, memory, network load, failure rate, request rate, data volume), paired differences, staleness ablation. |
| `bus.py` | In-memory bus with Kafka semantics, used by the model. |
| `bench_m11.py`, `rpc.py`, `dsm.py` | M11 micro-benchmarks: custom RPC vs REST, version-validated cache, naive vs CAS. |
| `results/` | `rm_tables.md`, `rm_sweeps.json` (model), `m11_tables.md`, `m11_bench.json` (benchmarks). |

```bash
cd capstone
python3 -m unittest discover -s tests -v           # model sanity tests
python3 rm_experiments.py --seeds 10 --out results # ~10 min
python3 bench_m11.py --out results --reps 5        # ~1 min
```

The model's numbers compare policies under assumed capacities and accelerated fault rates; they
do not predict production numbers. The measured behaviour of the real system is in
`../results/m12/`.
