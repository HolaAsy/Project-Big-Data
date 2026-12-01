# Satu Dockerfile, dua tahap (multi-stage). docker-compose memilih tahap lewat `target`:
#   target: hadoop -> image NameNode/DataNode
#   target: spark  -> container Spark + Python untuk benchmark

# ---------- Tahap 1: Hadoop (NameNode & DataNode) ----------
# Folder /hadoop-data dibuat dan dimiliki user "hadoop" agar volume Docker yang dipasang di sini
# bisa ditulis HDFS (tanpa "Permission denied") dan datanya tetap ada setelah `docker compose down`.
FROM apache/hadoop:3 AS hadoop
USER root
RUN mkdir -p /hadoop-data/name /hadoop-data/data && chown -R hadoop /hadoop-data
USER hadoop

# ---------- Tahap 2: Spark (mode lokal) + Python ----------
FROM python:3.11-slim-bookworm AS spark
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.3 pyarrow pandas matplotlib psutil
ENV MPLCONFIGDIR=/tmp/mpl \
    PYTHONUNBUFFERED=1
WORKDIR /app