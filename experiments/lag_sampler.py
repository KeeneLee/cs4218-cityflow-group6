"""Lag sampler for the zone-processor consumer group (E1 and E2).

Every SAMPLE_SECONDS it prints one JSON line with, for each partition of
TOPIC, the end offset (last message written + 1), the offset the group has
committed, and the lag between them.

It never calls subscribe(), so it does not join the consumer group and never
takes partitions away from the processors. It only reads offsets.

AI-assisted boilerplate (Claude): list it in the report's AI disclosure.

Example line (6 partitions):
  {"ts": 1765240000.12, "total_lag": 1840,
   "lag": [300, 310, ...], "end": [5120, ...], "committed": [4820, ...]}

From two lines a and b:
  consumer throughput (events/s) = (sum(b.committed) - sum(a.committed)) / (b.ts - a.ts)
  producer rate (events/s)       = (sum(b.end) - sum(a.end)) / (b.ts - a.ts)
"committed" is null for a partition the group has never committed on.
"""
import json
import os
import time

from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition

TOPIC = os.environ["TOPIC"]
GROUP = os.environ.get("KAFKA_GROUP", "zone-processor")  # the processors' group
INTERVAL = float(os.environ.get("SAMPLE_SECONDS", "2"))
TIMEOUT = 15  # seconds per Kafka request

# Same connection settings as the zone processor.
consumer = Consumer({
    "bootstrap.servers": os.environ["BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_USER"],
    "sasl.password": os.environ["KAFKA_PASS"],
    "ssl.ca.location": "/etc/ssl/certs/ca-certificates.crt",
    "group.id": GROUP,             # needed to look up the group's committed offsets
    "enable.auto.commit": False,   # this client never commits anything
})


def list_partitions():
    topic = consumer.list_topics(TOPIC, timeout=TIMEOUT).topics[TOPIC]
    if topic.error is not None:
        raise RuntimeError(f"topic {TOPIC}: {topic.error}")
    return sorted(topic.partitions)


def sample(partitions):
    ts = time.time()
    committed = consumer.committed(
        [TopicPartition(TOPIC, p) for p in partitions], timeout=TIMEOUT
    )
    committed_by_partition = {}
    for tp in committed:
        if tp.error is not None:
            raise RuntimeError(f"committed offset for partition {tp.partition}: {tp.error}")
        committed_by_partition[tp.partition] = tp.offset

    ends, commits, lags = [], [], []
    for p in partitions:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(TOPIC, p), timeout=TIMEOUT, cached=False
        )
        offset = committed_by_partition.get(p, OFFSET_INVALID)
        # With no commit yet, the processors start at the oldest message
        # (auto.offset.reset=earliest). A commit older than the oldest kept
        # message also restarts at the oldest one.
        start = max(offset, low) if offset >= 0 else low
        ends.append(high)
        commits.append(offset if offset >= 0 else None)
        lags.append(max(high - start, 0))

    return {
        "ts": round(ts, 3),
        "total_lag": sum(lags),
        "lag": lags,
        "end": ends,
        "committed": commits,
    }


def main():
    print(json.dumps({"ts": round(time.time(), 3), "msg": f"lag sampler started: topic={TOPIC} group={GROUP} every {INTERVAL}s"}), flush=True)
    partitions = None
    next_at = time.monotonic()
    while True:
        try:
            if partitions is None:
                partitions = list_partitions()
            print(json.dumps(sample(partitions)), flush=True)
        except Exception as exc:  # keep sampling through brief Kafka errors
            partitions = None  # look the partitions up again next time
            print(json.dumps({"ts": round(time.time(), 3), "error": str(exc)}), flush=True)
        next_at += INTERVAL
        time.sleep(max(0.0, next_at - time.monotonic()))


if __name__ == "__main__":
    main()
