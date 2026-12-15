# TeleRM S12 image: one image, every service (registry, orchestrator replicas, telemetry, event bus,
# state store, NameNode, DataNodes, gateways, sites, load generator). The container's command picks one.
ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE}
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir "psutil>=5.9" "kafka-python>=2.0.2"
COPY telerm/ telerm/
COPY config.json config_m2.json config_m3.json run_demo.py perf_experiment.py m3_run.py m4_run.py m5_cluster.py m5_run.py m6_run.py m12_run.py ./
