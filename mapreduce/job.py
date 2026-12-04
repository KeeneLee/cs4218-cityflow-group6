# CityFlow MapReduce job --> trips and average fare per zone per hour.
import json
import os
import urllib.request

from pyspark.sql import SparkSession

# DATE = the day to report on (same day the replayer sends)
DATE = os.environ["DATE"]
# INPUT_PAR_URL = link to download the taxi Parquet file
INPUT_URL = os.environ["INPUT_PAR_URL"]
# RESULTS_PAR_URL  link to upload into our results bucket (ends in /o/)
RESULTS_URL = os.environ["RESULTS_PAR_URL"]

# only keep a trip if it on DATE and has a zone and fair that isn't neg
def is_good(row):
    pickup = row["tpep_pickup_datetime"]
    if pickup is None or str(pickup.date()) != DATE:
        return False
    if row["PULocationID"] is None or row["fare_amount"] is None:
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

def main():
    print("Step 1: downloading taxi file", flush=True)
    urllib.request.urlretrieve(INPUT_URL, "/tmp/trips.parquet")

    spark = (SparkSession.builder.master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    print("Step 2: running map and reduce", flush=True)
    trips = (spark.read.parquet("/tmp/trips.parquet")
             .select("tpep_pickup_datetime", "PULocationID", "fare_amount")
             .rdd)
    # if trip is good and reduce
    totals = (trips.filter(is_good)
                   .map(map_trip)
                   .reduceByKey(reduce_trips)
                   .collect())

    print("Step 3: building the report", flush=True)
    rows = []
    for (zone, hour), (count, fare_sum) in totals:
        rows.append({"zone": zone, "hour": hour, "trips": count,
                     "avg_fare": round(fare_sum / count, 2)})
    rows.sort(key=lambda r: (r["hour"], -r["trips"]))
    total_trips = sum(r["trips"] for r in rows)
    print(f"  {total_trips} trips on {DATE}, {len(rows)} (zone, hour) rows", flush=True)
    print(f"  first rows: {rows[:3]}", flush=True)

    # upload the result as JSON to our results bucket.
    print("Step 4: uploading to results bucket", flush=True)
    name = f"mapreduce/hourly/{DATE}.json"
    body = json.dumps({"date": DATE, "total_trips": total_trips, "rows": rows}).encode()
    request = urllib.request.Request(RESULTS_URL + name, data=body, method="PUT")
    with urllib.request.urlopen(request) as response:
        print(f"  uploaded {name}: HTTP {response.status}", flush=True)

    spark.stop()

if __name__ == "__main__":
    main()
