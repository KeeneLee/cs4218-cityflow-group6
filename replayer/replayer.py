import json
import os
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pyarrow.parquet import read_table
from confluent_kafka import Producer

# replay settings
topic = os.environ["TOPIC"]
day = os.environ["DATE"]
rate = int(os.environ["EVENTS_PER_SECOND"])
run_id = os.environ["HOSTNAME"]
new_york = ZoneInfo("America/New_York")

# read one pickup day
urllib.request.urlretrieve(os.environ["INPUT_PAR_URL"], "/tmp/trips.parquet")
start = datetime.fromisoformat(day)
end = start + timedelta(days=1)
trips = read_table(
    "/tmp/trips.parquet",
    columns=["tpep_pickup_datetime", "PULocationID", "DOLocationID", "fare_amount"],
    filters=[
        ("tpep_pickup_datetime", ">=", start),
        ("tpep_pickup_datetime", "<", end),
        ("fare_amount", ">=", 0),
    ],
)
trips = trips.filter(trips["PULocationID"].is_valid())
records = trips.sort_by("tpep_pickup_datetime").to_pylist()

# connect to OCI Streaming
producer = Producer({
    "bootstrap.servers": os.environ["BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_USER"],
    "sasl.password": os.environ["KAFKA_PASS"],
    "ssl.ca.location": "/etc/ssl/certs/ca-certificates.crt",
    "message.timeout.ms": 25000,
    "acks": "all",
})

# replay in pickup order
started = time.monotonic()
for i, row in enumerate(records):
    uparea = row["PULocationID"]
    pickup = row["tpep_pickup_datetime"].replace(tzinfo=new_york)
    recepit = {
        "run_id": run_id,
        "event_id": f"{day}-{i}",
        "pickup_ts": pickup.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "pickup_zone": uparea,
        "dropoff_zone": row["DOLocationID"],
        "fare_cents": round(row["fare_amount"] * 100),
    }

    # wait for the next send time
    delay = started + i / rate - time.monotonic()
    if delay > 0:
        time.sleep(delay)
    recepit["sent_at"] = time.time()
    producer.produce(topic, key=str(uparea), value=json.dumps(recepit))
    producer.poll(0)

producer.flush()
