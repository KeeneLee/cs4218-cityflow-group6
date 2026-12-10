import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import tarfile

results = Path(__file__).resolve().parent / "results"


def rows(stream):
    for line in stream:
        if line.lstrip().startswith(b"{"):
            yield json.loads(line.decode())


def percentile(values, p):
    i = (len(values) - 1) * p
    left = int(i)
    return round((values[left] + (i-left) * (values[math.ceil(i)] - values[left])) / 1000, 6)


def summarize(archive):
    with tarfile.open(archive) as tar:
        names = tar.getnames()
        prefix = next(n[:-8] for n in names if n.endswith("/meta.env"))
        meta = dict(line.decode().rstrip().split("=", 1) for line in tar.extractfile(prefix+"meta.env"))
        job = meta["REPLAY_JOB"].rsplit("/", 1)[-1]
        trips = {}
        seen = set()
        duplicates = 0
        for name in names:
            if "/logs/" not in name or not name.endswith(".jsonl"):
                continue
            for event in rows(tar.extractfile(name)):
                if not event.get("run_id", "").startswith(job+"-") or "wait_ms" not in event:
                    continue
                seen.add(event["run_id"])
                if event["duplicate"]:
                    duplicates += 1
                else:
                    trips[event["event_id"]] = (event["sent_at"], event["wait_ms"])
        lag = [r for r in rows(tar.extractfile(prefix+"lag.jsonl"))
               if "total_lag" in r and r["ts"] <= float(meta["RUN_END"])]
    start = next(r for r in reversed(lag) if r["ts"] <= float(meta["REPLAY_START"]))
    finish = lag[-1]
    assert finish["ts"] >= float(meta["REPLAY_END"]) and len(seen) == 1
    begin = min(pair[0] for pair in trips.values())
    end = max(pair[0] for pair in trips.values())
    active = [r for r in lag if begin <= r["ts"] <= end]
    c0,c1 = active[0],active[-1]
    throughput = (sum(c1["committed"])-sum(c0["committed"]))/(c1["ts"]-c0["ts"])
    drain = next(r["ts"]-end for r in lag if r["ts"] >= end and
                 r["total_lag"] == 0 and r["end"] == finish["end"])
    delivered = [b-a for a,b in zip(start["end"],finish["end"])]
    committed = [b-a for a,b in zip(start["committed"],finish["committed"])]
    expected = 90000 if meta["PODS"] == "hpa" else 40000
    assert len(trips) == expected == sum(delivered) and delivered == committed
    assert len(delivered) == 6 and start["total_lag"] == finish["total_lag"] == 0
    waits = sorted(pair[1] for pair in trips.values())
    return {
        "archive": archive.relative_to(results).as_posix(), "pods": meta["PODS"],
        "trial": meta["RUN"], "run_id": next(iter(seen)),
        "first_send_utc": datetime.fromtimestamp(begin, timezone.utc).isoformat(timespec="milliseconds"),
        "unique_trips": len(trips),
        "duplicates": duplicates, "end_delta": sum(delivered), "commit_delta": sum(committed),
        "initial_lag": start["total_lag"], "final_lag": finish["total_lag"],
        "send_seconds": round(end-begin, 3), "observed_send_eps": round((len(trips)-1)/(end-begin), 3),
        "active_committed_eps": round(throughput, 3), "peak_lag": max(r["total_lag"] for r in lag),
        "drain_after_send_seconds": round(drain, 3), "p50_seconds": percentile(waits, .50),
        "p95_seconds": percentile(waits, .95), "p99_seconds": percentile(waits, .99)
    }


archives = sorted(results.rglob("*.tar.gz"))
if not archives:
    sys.exit("No archived runs found")
data = sorted((summarize(archive) for archive in archives), key=lambda r: r["first_send_utc"])
writer = csv.DictWriter(sys.stdout, fieldnames=list(data[0]), lineterminator="\n")
writer.writeheader()
writer.writerows(data)
