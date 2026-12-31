"""Simulate an instrumented web service and write its request logs.

The service is simulated, the logging is real: every request emits one log line the way an
instrumented app would. Most lines are structured JSON, a share come from a legacy service as
plain text (unstructured), and a few are corrupt, so the pipeline has to handle all three.

Incidents are injected on purpose (latency spikes and 5xx error bursts). Their event ids are
written to a separate labels file so the anomaly model can be scored against ground truth.

    python -m logpipe.generate_logs --events 1000000 --out data/logs --shards 8
"""
import argparse
import gzip
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

SERVICES = {
    "checkout": ["POST /api/cart", "POST /api/pay", "GET /api/order"],
    "search": ["GET /api/search", "GET /api/suggest"],
    "accounts": ["POST /api/login", "GET /api/profile", "PUT /api/profile"],
    "catalog": ["GET /api/item", "GET /api/category"],
}
LEGACY_SERVICE = "catalog"          # this one still logs plain text
BASE_LATENCY = {"checkout": 180, "search": 90, "accounts": 120, "catalog": 60}
REGIONS = ["us-west1", "us-central1", "us-east1", "europe-west1"]


def _normal_request(rng, service, ts):
    endpoint = rng.choice(SERVICES[service])
    latency = max(5, rng.lognormvariate(0, 0.35) * BASE_LATENCY[service])
    status = rng.choices([200, 201, 304, 400, 404, 500], [80, 6, 6, 4, 3, 1])[0]
    return endpoint, round(latency, 1), status


def generate(events, out_dir, shards, seed=7, incident_rate=0.01, legacy_share=0.15, corrupt_rate=0.002):
    rng = random.Random(seed)
    os.makedirs(out_dir, exist_ok=True)
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    span_s = 14 * 24 * 3600                      # two weeks of traffic
    files = [gzip.open(os.path.join(out_dir, f"logs-{i:05d}.jsonl.gz"), "wt") for i in range(shards)]
    labels = open(os.path.join(out_dir, "..", "incident_labels.txt"), "w")
    counts = {"json": 0, "text": 0, "corrupt": 0, "incident": 0}
    for n in range(events):
        ts = start + timedelta(seconds=rng.random() * span_s)
        service = rng.choice(list(SERVICES))
        endpoint, latency, status = _normal_request(rng, service, ts)
        event_id = uuid.UUID(int=rng.getrandbits(128)).hex
        if rng.random() < incident_rate:          # injected incident
            if rng.random() < 0.5:
                latency = round(latency * rng.uniform(8, 20), 1)
            else:
                status = rng.choice([500, 502, 503])
                latency = round(latency * rng.uniform(3, 6), 1)
            labels.write(event_id + "\n")
            counts["incident"] += 1
        f = files[n % shards]
        if rng.random() < corrupt_rate:
            f.write('{"ts": "' + ts.isoformat() + '", "service": ' + "\n")   # truncated line
            counts["corrupt"] += 1
            continue
        method, path = endpoint.split(" ")
        user = f"u{rng.randint(1, 50000)}"
        nbytes = int(rng.lognormvariate(7, 0.8))
        region = rng.choice(REGIONS)
        if service == LEGACY_SERVICE and rng.random() < legacy_share / 0.25:
            # legacy plain-text format
            f.write(f"{ts.strftime('%Y-%m-%dT%H:%M:%S.%f')}Z {region} {service} {method} {path} "
                    f"status={status} latency_ms={latency} bytes={nbytes} user={user} id={event_id}\n")
            counts["text"] += 1
        else:
            f.write(json.dumps({"ts": ts.isoformat(), "event_id": event_id, "service": service,
                                "region": region, "method": method, "path": path, "status": status,
                                "latency_ms": latency, "bytes": nbytes, "user_id": user}) + "\n")
            counts["json"] += 1
    for f in files:
        f.close()
    labels.close()
    return counts


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=200_000)
    ap.add_argument("--out", default="data/logs")
    ap.add_argument("--shards", type=int, default=4)
    a = ap.parse_args()
    print(generate(a.events, a.out, a.shards))
