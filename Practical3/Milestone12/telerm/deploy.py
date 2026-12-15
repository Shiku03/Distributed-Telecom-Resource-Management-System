"""S3/S4 deployment: start the TeleRM microservices, locally or as Docker containers.

S4 (--raft): the orchestrator runs as a Raft cluster (replicas orch-o1, orch-o2, orch-o3 from
config.json "s4"); the elected leader registers the alias "orchestrator", so nothing else changes.

One description of the system (config.json) drives both deployments:

  launch_local(cfg, out_dir, policy)   -> every service as a separate OS process on this machine
  make_compose(cfg, policy)            -> docker-compose.yml: every service in its own container,
                                          sites with CPU quotas so they behave like separate machines

Services (S3 service decomposition):
  registry      naming, liveness, routes                     (core tier)
  orchestrator  admission control + placement (old manager)  (core tier)
  telemetry     collects measurements from all nodes          (cloud tier)
  gw-A, gw-B    edge API gateways, the only entry for users   (edge tiers)
  edge-A, edge-B, core-1, cloud-1   compute sites             (their own tiers)

    python -m telerm.deploy compose --policy tier_aware > docker-compose.yml
    python -m telerm.deploy local --policy tier_aware        # start locally, Ctrl+C to stop

S12 (config.json "s12"): adds the event bus ("bus", stand-in for Kafka), the shared state store
("statestore"), the distributed file system ("namenode", "dn-1".."dn-3"), site telemetry on the
bus, telemetry-driven failover in the orchestrator, DFS snapshots, and failure-transparent
gateways. `compose --kafka` adds a real Apache Kafka broker and points every service at it
(KAFKA_BOOTSTRAP=kafka:9092) instead of the stand-in bus.
"""
import argparse
import json
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable


def _svc(cfg):
    return cfg["s3"]


def replicas(cfg):
    return cfg.get("s4", {}).get("raft", {}).get("replicas", [])


def s12_names(cfg, kafka=False):
    s12 = cfg.get("s12")
    if not s12:
        return []
    return ([] if kafka else ["bus"]) + ["statestore", "namenode"] + [d["id"] for d in s12["dfs"]["datanodes"]]


def node_names(cfg, sites=None, raft=False, kafka=False):
    s3 = _svc(cfg)
    site_ids = [s["id"] for s in cfg["sites"] if sites is None or s["id"] in sites]
    orch = [f"orch-{r['id']}" for r in replicas(cfg)] if raft else ["orchestrator"]
    return (["registry", "telemetry"] + s12_names(cfg, kafka) + orch + [g["name"] for g in s3["gateways"]]
            + site_ids)


def location_delay(cfg, a, b):
    """One-way delay between two sites along the shortest path of config.json links."""
    from .resources import Topology
    t = Topology()
    for l in cfg["links"]:
        t.add_link(l["a"], l["b"], l["capacity_mbps"], l["latency_ms"])
    return 0.0 if a == b else t.path(a, b)[1]


def commands(cfg, policy, out_dir, *, host_of, bind, registry_addr, delay_mode, sites=None,
             topology="config.json", raft=False):
    """The command line of every service. host_of(name) = address others use to reach it."""
    s3 = _svc(cfg)
    s12 = cfg.get("s12")
    reg_port = s3["registry"]["port"]
    cmds = {
        "registry": ["-m", "telerm.registry", "--port", str(reg_port), "--bind", bind,
                     "--hb-timeout", str(cfg["manager"]["heartbeat_timeout_s"])],
        "telemetry": ["-m", "telerm.telemetry", "--port", str(s3["telemetry"]["port"]), "--bind", bind,
                      "--host", host_of("telemetry"), "--registry", registry_addr,
                      "--location", s3["telemetry"]["location"], "--out", out_dir],
        "orchestrator": ["-m", "telerm.manager", "--port", str(s3["orchestrator"]["port"]), "--bind", bind,
                         "--host", host_of("orchestrator"), "--registry", registry_addr,
                         "--location", s3["orchestrator"]["location"], "--topology", topology,
                         "--policy", policy, "--out", out_dir],
    }
    if raft:                                   # S4: replicated orchestrator
        rs = replicas(cfg)
        r4 = cfg["s4"]["raft"]
        peers = ",".join(f"{r['id']}={host_of('orch-' + r['id'])}:{r['port']}" for r in rs)
        for r in rs:
            name = f"orch-{r['id']}"
            cmd = ["-m", "telerm.manager", "--port", str(r["port"]), "--bind", bind, "--host", host_of(name),
                   "--registry", registry_addr, "--location", r["location"], "--topology", topology,
                   "--policy", policy, "--out", f"{out_dir}/{name}", "--raft-id", r["id"], "--raft-peers", peers,
                   "--election-ms", r4["election_ms"], "--heartbeat-ms", str(r4["heartbeat_ms"])]
            if s12:
                cmd += ["--telemetry-ms", str(s12["telemetry_ms"]), "--miss-k", str(s12["miss_k"]),
                        "--snapshot-s", str(s12["snapshot_s"]), "--detect-ms", str(s12.get("detect_ms", 200))]
            if delay_mode == "emulate":
                d = {o["id"]: location_delay(cfg, r["location"], o["location"]) for o in rs if o["id"] != r["id"]}
                if any(d.values()):
                    cmd += ["--peer-delay-ms", ",".join(f"{k}={v:g}" for k, v in d.items())]
            cmds[name] = cmd
    for g in s3["gateways"]:
        cmds[g["name"]] = ["-m", "telerm.gateway", "--name", g["name"], "--location", g["location"],
                           "--port", str(g["port"]), "--bind", bind, "--host", host_of(g["name"]),
                           "--registry", registry_addr, "--delay-mode", delay_mode]
        if s12:
            cmds[g["name"]] += ["--retry-s", str(s12["gateway_retry_s"]), "--usage-flush-s",
                                str(s12["usage_flush_s"]), "--usage-mode", s12["usage_mode"]]
    if s12:                                    # S12 services
        d = s12["dfs"]
        cmds["bus"] = ["-m", "telerm.bus", "--port", str(s12["bus"]["port"]), "--bind", bind,
                       "--host", host_of("bus"), "--registry", registry_addr, "--location", s12["bus"]["location"]]
        cmds["statestore"] = ["-m", "telerm.statestore", "--port", str(s12["statestore"]["port"]), "--bind", bind,
                              "--host", host_of("statestore"), "--registry", registry_addr,
                              "--location", s12["statestore"]["location"],
                              "--dump", f"{out_dir}/statestore_final.json"]
        cmds["namenode"] = ["-m", "telerm.dfs", "namenode", "--port", str(d["namenode"]["port"]), "--bind", bind,
                            "--host", host_of("namenode"), "--registry", registry_addr,
                            "--location", d["namenode"]["location"], "--replication", str(d["replication"]),
                            "--dead-after-s", str(d["dead_after_s"]), "--data-dir", f"{out_dir}/dfs/namenode"]
        for dn in d["datanodes"]:
            cmds[dn["id"]] = ["-m", "telerm.dfs", "datanode", "--id", dn["id"], "--port", str(dn["port"]),
                              "--bind", bind, "--host", host_of(dn["id"]), "--registry", registry_addr,
                              "--location", dn["location"], "--data-dir", f"{out_dir}/dfs/{dn['id']}"]
    for s in cfg["sites"]:
        if sites is not None and s["id"] not in sites:
            continue
        cmds[s["id"]] = ["-m", "telerm.site", "--id", s["id"], "--tier", s["tier"], "--port", str(s["port"]),
                         "--bind", bind, "--host", host_of(s["id"]), "--registry", registry_addr,
                         "--cpu", str(s["cpu"]), "--mem", str(s["mem"]), "--bw", str(s["bw"]),
                         "--slots", str(s["slots"]), "--work-kb", str(cfg["job_work_kb"])]
        if s12:
            cmds[s["id"]] += ["--telemetry-ms", str(s12["telemetry_ms"]), "--wal-dir", f"{out_dir}/wal"]
    return cmds


def launch_local(cfg, out_dir, policy, *, delay_mode="none", sites=None, topology=None, quiet=True, raft=False):
    """Start every service as a separate local OS process. Returns {name: Popen}."""
    os.makedirs(os.path.join(out_dir, "logs"), exist_ok=True)
    reg = f"127.0.0.1:{_svc(cfg)['registry']['port']}"
    cmds = commands(cfg, policy, out_dir, host_of=lambda n: "127.0.0.1", bind="127.0.0.1", registry_addr=reg,
                    delay_mode=delay_mode, sites=sites, topology=topology or os.path.join(ROOT, "config.json"),
                    raft=raft)
    procs = {}
    for name in node_names(cfg, sites, raft):
        log = open(os.path.join(out_dir, "logs", f"{name}.log"), "w")
        procs[name] = subprocess.Popen([PY] + cmds[name], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        if name == "registry":
            time.sleep(0.4)
    return procs


def make_compose(cfg, policy="tier_aware", *, sites=None, delay_mode=None, cpus=None, image="telerm:s12", raft=True,
                 kafka=False):
    """docker-compose.yml text. Container names are lower-case node names (edge-A -> edge-a)."""
    s3 = _svc(cfg)
    dk = s3["docker"]
    cpus = {**dk["cpus"], **(cpus or {})}
    delay_mode = delay_mode or s3.get("delay_mode", "emulate")
    hn = lambda n: n.lower()
    reg = f"registry:{s3['registry']['port']}"
    cmds = commands(cfg, "${POLICY:-" + policy + "}", "/app/results/${RUN:-run}", host_of=hn, bind="0.0.0.0",
                    registry_addr=reg, delay_mode=delay_mode, sites=sites, topology="/app/config.json", raft=raft)
    site_ids = {s["id"] for s in cfg["sites"]}
    lines = ["# Generated by: python -m telerm.deploy compose --kafka   (edit config.json, then regenerate)",
             "# TeleRM S12: every microservice and every site in its own container; the orchestrator",
             "# is a 3-replica Raft cluster (orch-o1..o3) whose leader registers the alias 'orchestrator'.",
             "# Sites get CPU quotas (cpus:) so each behaves like a separate, smaller machine.",
             "# S12: state store, DFS (namenode + dn-1..3) and, with --kafka, an Apache Kafka broker that",
             "# carries the node telemetry (KAFKA_BOOTSTRAP=kafka:9092 in every TeleRM container).",
             "#   docker compose up -d --build",
             "#   docker compose run --rm loadgen python m12_run.py live --registry registry:8010",
             "#   docker compose kill cloud-1        # in a second terminal: watch detection and failover",
             "#   docker compose start cloud-1       # repair",
             "name: telerm", "",
             "x-telerm: &telerm",
             "  image: " + image,
             "  build:",
             "    context: .",
             "    args:",
             "      BASE_IMAGE: ${BASE_IMAGE:-python:3.12-slim}",
             "  volumes:",
             "    - ./results:/app/results",
             "  init: true", "",
             "services:"]
    env = ["    environment:", "      KAFKA_BOOTSTRAP: kafka:9092"] if kafka else []
    if kafka:
        lines += ["  kafka:",
                  "    image: apache/kafka:3.9.0",
                  "    hostname: kafka",
                  "    environment:",
                  "      KAFKA_NODE_ID: 1",
                  "      KAFKA_PROCESS_ROLES: broker,controller",
                  "      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092",
                  "      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092",
                  "      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT",
                  "      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER",
                  "      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093",
                  "      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1",
                  "      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1",
                  "      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1",
                  "      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0",
                  "      KAFKA_NUM_PARTITIONS: 3",
                  "    ports: [\"29092:29092\"]",
                  "    healthcheck:",
                  "      test: [\"CMD-SHELL\", \"/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list\"]",
                  "      interval: 5s",
                  "      timeout: 10s",
                  "      retries: 20",
                  ""]
    for name in node_names(cfg, sites, raft, kafka):
        is_site = name in site_ids
        lines += [f"  {hn(name)}:",
                  "    <<: *telerm",
                  f"    hostname: {hn(name)}",
                  "    command: [" + ", ".join(json.dumps(x) for x in ["python"] + cmds[name]) + "]",
                  f"    cpus: {cpus.get('orchestrator' if name.startswith('orch-') else name, 0.25)}",
                  f"    mem_limit: {dk['mem']['site' if is_site else 'service']}"]
        lines += env
        if name != "registry" and kafka:
            lines += ["    depends_on:", "      registry: {condition: service_started}",
                      "      kafka: {condition: service_healthy}"]
        elif name != "registry":
            lines += ["    depends_on: [registry]"]
        lines += [""]
    lines += ["  loadgen:",
              "    <<: *telerm",
              "    profiles: [tools]",
              "    command: [\"python\", \"m12_run.py\", \"--help\"]",
              f"    cpus: {cpus.get('loadgen', 0.5)}",
              "    depends_on: [registry]"] + env + [""]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="TeleRM S3/S4 deployment helper")
    ap.add_argument("what", choices=["compose", "local"])
    ap.add_argument("--config", default=os.path.join(ROOT, "config.json"))
    ap.add_argument("--policy", default="tier_aware")
    ap.add_argument("--out", default=os.path.join(ROOT, "results", "local_s3"))
    ap.add_argument("--delay-mode", default=None, choices=["emulate", "none"])
    ap.add_argument("--no-raft", action="store_true", help="S3 layout: one orchestrator, no Raft")
    ap.add_argument("--kafka", action="store_true", help="S12: compose with a real Kafka broker")
    a = ap.parse_args()
    cfg = json.load(open(a.config))
    raft = not a.no_raft and bool(replicas(cfg))
    if a.what == "compose":
        print(make_compose(cfg, a.policy, delay_mode=a.delay_mode, raft=raft, kafka=a.kafka))
        return
    procs = launch_local(cfg, a.out, a.policy, delay_mode=a.delay_mode or cfg["s3"].get("delay_mode", "emulate"),
                         raft=raft)
    print(f"Started {len(procs)} services: {', '.join(procs)}. Logs in {a.out}/logs. Ctrl+C to stop.")
    try:                                       # S12: a crashed service is a test, not a reason to stop
        dead = set()
        while any(p.poll() is None for p in procs.values()):
            for n, p in procs.items():
                if p.poll() is not None and n not in dead:
                    dead.add(n)
                    print(f"{n} exited (code {p.returncode}); the rest keeps running", flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs.values():
            p.terminate()


if __name__ == "__main__":
    main()
