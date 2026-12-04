# CityFlow MapReduce job: PySpark in local mode. Build for linux/arm64 (OKE A1 nodes).
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3

ENV TZ=UTC \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY job.py .
CMD ["python3", "job.py"]
