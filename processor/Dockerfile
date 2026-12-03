FROM python:3.11-slim

# Install TLS certificates (needed for SASL_SSL to OCI Streaming),
# the Kafka client and the Redis client.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir confluent-kafka redis

WORKDIR /app
COPY zone_processor.py /app/zone_processor.py
USER 65532:65532
CMD ["python", "-u", "/app/zone_processor.py"]
