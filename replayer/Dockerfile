FROM python:3.11-slim

# TLS certificates and time zones
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir confluent-kafka pyarrow

WORKDIR /app
COPY replayer.py /app/replayer.py

USER 65532:65532
CMD ["python", "-u", "/app/replayer.py"]
