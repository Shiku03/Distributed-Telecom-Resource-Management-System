FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==3.0.13
WORKDIR /demo
COPY kafka_demo.py .
ENV PYTHONUNBUFFERED=1
