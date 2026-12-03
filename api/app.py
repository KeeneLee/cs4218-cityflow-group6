import json
import os
from urllib.request import urlopen

from flask import Flask, jsonify
from redis import Redis


app = Flask(__name__, static_folder=None)
redis = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)


@app.get("/zones/live")
def live_zones():
    # get the top 10 zones in the latest window
    window = None
    zones = []

    for key in redis.zrevrange("windows", 0, 0):
        window = key.removeprefix("win:") + ":00Z"
        counts = redis.zrevrange(key, 0, 9, withscores=True)
        for zone, count in counts:
            zones.append({"pickup_zone": int(zone), "trip_count": int(count)})

    return jsonify({"window_start": window, "zones": zones})


@app.get("/zones/<int:zone_id>")
def zone_windows(zone_id):
    # get this zone's latest 10 recorded windows
    history = redis.hgetall(f"zone:{zone_id}")
    minutes = sorted(history, reverse=True)[:10]

    windows = []
    for minute in minutes:
        windows.append({
            "window_start": minute + ":00Z",
            "trip_count": int(history[minute])
        })

    return jsonify({"pickup_zone": zone_id, "windows": windows})


def read_report(url):
    # read JSON from Object Storage
    with urlopen(url, timeout=5) as response:
        return jsonify(json.load(response))


@app.get("/report/hourly")
def hourly_report():
    # return the hourly report
    return read_report(os.environ["HOURLY_REPORT_URL"])


@app.get("/report/routes")
def routes_report():
    # return the routes report
    return read_report(os.environ["ROUTES_REPORT_URL"])
