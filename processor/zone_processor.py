"""CityFlow zone processor (D2).

Reads trip events from the `trips` topic as one member of a consumer group,
counts trips per pickup zone in 1-minute windows of pickup time, writes the
counts to Redis, and logs how long each event waited between being sent by
the replayer and being picked up here.

Authorship
  Core logic, written by Tyler Nguyen (marked CORE LOGIC below):
    - the DEDUP_TTL setting
    - the body of handle_event(): wait time, 1-minute window, and the Redis
      update with the duplicate check in one WATCH/MULTI transaction
    - in main(): event parsing (including skipping unparseable messages),
      the JSON log line, and the offset commit after the Redis update

  AI-assisted boilerplate (see the report's AI disclosure): imports and
  settings, the Kafka and Redis connection setup, SIGTERM handling, and the
  main-loop scaffold.
"""
import json
import os
import signal
import time
from datetime import datetime, timezone

import redis
from confluent_kafka import Consumer, KafkaException

POD = os.environ.get("HOSTNAME", "local")  # Kubernetes sets HOSTNAME to the pod name

# ==================== CORE LOGIC (Tyler Nguyen) ====================
# How long a "this trip was already counted" marker lives in Redis, in seconds.
# Redeliveries after a restart or rebalance arrive within minutes, so a day is
# plenty of margin while still letting old markers expire.
DEDUP_TTL = int(os.environ.get("DEDUP_TTL", "86400"))
# ======================== END CORE LOGIC ===========================

# Redis client. Creating it does not connect yet, so you can import this file
# for a local test and only need Redis once handle_event() runs.
r = redis.Redis(
    host=os.environ.get("REDIS_HOST", "redis"),
    port=int(os.environ.get("REDIS_PORT", "6379")),
    decode_responses=True,
)


def handle_event(event):
    """Count one trip in Redis.

    `event` is one trip as a dict, for example:
        {"run_id": "m1-01", "event_id": "row-000127",
         "pickup_ts": "2025-01-08T13:40:11Z", "pickup_zone": 161,
         "dropoff_zone": 236, "fare_cents": 1450, "sent_at": 1795413322.006}

    Return (window_label, wait_ms, is_duplicate) for the log line.

    If Redis is unreachable, let the exception propagate: the pod crashes,
    Kubernetes restarts it, and because the offset was never committed Kafka
    delivers this event again.
    """
    # ==================== CORE LOGIC (Tyler Nguyen) ====================
    # Wait time: how long since the replayer stamped sent_at.
    # Taken first, before any Redis work, so it measures arrival here.
    wait_ms = (time.time() - float(event["sent_at"])) * 1000.0

    # The 1-minute window, from pickup time (not the current time).
    # "2025-01-08T13:40:11Z" -> "2025-01-08T13:40"
    label = event["pickup_ts"][:16]
    minute = (
        datetime.strptime(label, "%Y-%m-%dT%H:%M")
        .replace(tzinfo=timezone.utc)
        .timestamp()
    )

    # Update Redis, skipping trips that were already counted.
    zone = str(event["pickup_zone"])
    win_key = f"win:{label}"
    marker = f"seen:{event['run_id']}:{event['event_id']}"

    # The marker and the three counters are written in one MULTI/EXEC, so
    # either all of them land or none do. If the marker were set on its own
    # first and the pod died before the counters were written, the
    # redelivered event would be wrongly skipped as a duplicate and the trip
    # would never be counted. WATCH makes the transaction fail if another
    # pod sets the same marker between our check and EXEC.
    with r.pipeline() as pipe:
        try:
            pipe.watch(marker)
            if pipe.exists(marker):
                return label, wait_ms, True  # counted before

            pipe.multi()
            pipe.set(marker, 1, nx=True, ex=DEDUP_TTL)
            pipe.zincrby(win_key, 1, zone)            # win:<label>  zone -> count
            pipe.zadd("windows", {win_key: minute})   # windows      win:<label> -> minute
            pipe.hincrby(f"zone:{zone}", label, 1)    # zone:<zone>  label -> count
            pipe.execute()
        except redis.WatchError:
            # Another consumer set this marker after our check, so it has
            # already counted the trip.
            return label, wait_ms, True

    return label, wait_ms, False
    # ======================== END CORE LOGIC ===========================


def main():
    topic = os.environ["TOPIC"]
    group = os.environ.get("KAFKA_GROUP", "zone-processor")  # same in every replica

    # Same connection settings as the D1 printer.
    consumer = Consumer({
        "bootstrap.servers": os.environ["BOOTSTRAP"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASS"],
        "ssl.ca.location": "/etc/ssl/certs/ca-certificates.crt",
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # we commit ourselves, after Redis is updated
    })
    consumer.subscribe([topic])

    # Kubernetes sends SIGTERM before it kills a pod (scale-down, rollout,
    # delete). Closing the consumer tells Kafka this pod is leaving, so its
    # partitions move to the other replicas right away instead of after a
    # session timeout. This matters once the HPA starts removing pods.
    running = True

    def stop(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)

    print(f"[{POD}] started: topic={topic} group={group}", flush=True)

    while running:
        done = False
        for msg in consumer.consume(num_messages=1000, timeout=0.1):
            if msg.error():
                print(f"[{POD}] kafka error: {msg.error()}", flush=True)
                continue

            done = True

            # ==================== CORE LOGIC (Tyler Nguyen) ====================
            # Parse the event.
            try:
                event = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                # A message that can never be parsed would crash the pod on every
                # restart. Log it and commit past it instead.
                print(json.dumps({
                    "pod": POD,
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "error": f"bad message skipped: {exc}",
                }), flush=True)
                continue
            # ======================== END CORE LOGIC ===========================

            window, wait_ms, duplicate = handle_event(event)

            # ==================== CORE LOGIC (Tyler Nguyen) ====================
            # One JSON log line per event (for E1's p50/p95/p99).
            print(json.dumps({
                "pod": POD,
                "partition": msg.partition(),
                "offset": msg.offset(),
                "run_id": event.get("run_id"),
                "event_id": event.get("event_id"),
                "zone": event["pickup_zone"],
                "window": window,
                "sent_at": event["sent_at"],
                "wait_ms": round(wait_ms, 3),
                "duplicate": duplicate,
            }), flush=True)
            # ======================== END CORE LOGIC ===========================

        # commit the processed batch across all assigned partitions
        if done:
            for part in consumer.commit(asynchronous=False):
                if part.error:
                    raise KafkaException(part.error)

    consumer.close()
    print(f"[{POD}] stopped", flush=True)


if __name__ == "__main__":
    main()
