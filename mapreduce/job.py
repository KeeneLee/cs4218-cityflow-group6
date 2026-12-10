# CityFlow MapReduce job for one day (DATE). It makes two reports.
#
# Steps: download the taxi file, keep only trips on DATE, run for hour and for route,
#       then upload both as JSON to our results bucket.
#
#  DATE: the day to report on
#  INPUT_PAR_URL: link to download the taxi Parquet file
#  RESULTS_PAR_URL: link to upload into our results bucket (ends in /o/)
#
import json
import os
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession

DATE = os.environ["DATE"]
INPUT_URL = os.environ["INPUT_PAR_URL"]
RESULTS_URL = os.environ["RESULTS_PAR_URL"]

# only keep a trip if it on DATE and has a zone and fair that isn't neg
def is_good(row):
    pickup = row["tpep_pickup_datetime"]
    if pickup is None or str(pickup.date()) != DATE:
        return False
    if row["PULocationID"] is None or row["DOLocationID"] is None or row["fare_amount"] is None:
        return False
    return row["fare_amount"] >= 0

# one trip --> key (zone, hour), value (1 trip, its fare)
def map_trip(row):
    zone = int(row["PULocationID"])
    hour = row["tpep_pickup_datetime"].hour
    fare = row["fare_amount"]
    return ((zone, hour), (1, fare))

# combine two values with same key by adding trips and fares
def reduce_trips(a, b):
    return (a[0] + b[0], a[1] + b[1])

# one trip --> key (pickup zone, drop-off zone), value 1
def map_route(row):
    return ((int(row["PULocationID"]), int(row["DOLocationID"])), 1)

# add up the counts for the same route
def add(a, b):
    return a + b

# TLC file uses NY time, replayer sends UTC so convert it
def utc_hour(hour):
    nyc = datetime.fromisoformat(f"{DATE}T{hour:02d}:00").replace(tzinfo=ZoneInfo("America/New_York"))
    return nyc.astimezone(ZoneInfo("UTC")).strftime("%Y-%m-%dT%H:00Z")

# put one JSON report into results bucket
def upload(name, report):
    body = json.dumps(report).encode()
    request = urllib.request.Request(RESULTS_URL + name, data=body, method="PUT")
    with urllib.request.urlopen(request) as response:
        print(f"  uploaded {name}: HTTP {response.status}", flush=True)


def main():
    print("Step 1: downloading taxi file", flush=True)
    urllib.request.urlretrieve(INPUT_URL, "/tmp/trips.parquet")

    spark = (SparkSession.builder.master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    print("Step 2: running map and reduce", flush=True)
    trips = (spark.read.parquet("/tmp/trips.parquet")
             .select("tpep_pickup_datetime", "PULocationID", "DOLocationID", "fare_amount")
             .rdd)
    good = trips.filter(is_good).cache()

    # hourly
    totals = good.map(map_trip).reduceByKey(reduce_trips).collect()
    # routes
    top_routes = good.map(map_route).reduceByKey(add).takeOrdered(10, key=lambda kv: -kv[1])

    print("Step 3: building the reports", flush=True)
    rows = []
    for (zone, hour), (count, fare_sum) in totals:
        rows.append({"zone": zone, "hour": hour, "hour_utc": utc_hour(hour), "trips": count,
                     "avg_fare": round(fare_sum / count, 2)})
    rows.sort(key=lambda r: (r["hour"], -r["trips"]))
    total_trips = sum(r["trips"] for r in rows)
    print(f"  {total_trips} trips on {DATE}, {len(rows)} (zone, hour) rows", flush=True)
    print(f"  first rows: {rows[:3]}", flush=True)

    routes = [{"rank": i + 1, "pickup_zone": pu, "dropoff_zone": do, "trips": n}
              for i, ((pu, do), n) in enumerate(top_routes)]
    print(f"  top route: {routes[0] if routes else None}", flush=True)

    print("Step 4: uploading to results bucket", flush=True)
    upload(f"mapreduce/hourly/{DATE}.json",
           {"date": DATE, "hour_timezone": "America/New_York", "total_trips": total_trips, "rows": rows})
    upload(f"mapreduce/routes/{DATE}.json",
           {"date": DATE, "total_trips": total_trips, "routes": routes})

    spark.stop()


if __name__ == "__main__":
    main()
