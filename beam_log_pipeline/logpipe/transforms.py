"""Pure functions used by the Beam pipeline: parsing, validation, star-schema keys, features.

Kept free of Beam so they are easy to unit test.
"""
import hashlib
import json
import math
import re
from datetime import datetime

TEXT_RE = re.compile(
    r"^(?P<ts>\S+) (?P<region>\S+) (?P<service>\S+) (?P<method>[A-Z]+) (?P<path>\S+) "
    r"status=(?P<status>\d{3}) latency_ms=(?P<latency_ms>[\d.]+) bytes=(?P<bytes>\d+) "
    r"user=(?P<user_id>\S+) id=(?P<event_id>[0-9a-f]+)$")
TEAMS = {"checkout": "payments", "search": "discovery", "accounts": "identity", "catalog": "discovery"}


class BadRecord(Exception):
    pass


def parse_line(line):
    """Return (record, source_format). Raises BadRecord for anything unusable."""
    line = line.strip()
    if not line:
        raise BadRecord("empty line")
    if line.startswith("{"):
        try:
            r = json.loads(line)
        except json.JSONDecodeError as e:
            raise BadRecord(f"invalid json: {e.msg}")
        fmt = "json"
    else:
        m = TEXT_RE.match(line)
        if not m:
            raise BadRecord("unrecognized text format")
        r = m.groupdict()
        fmt = "text"
    return validate(r), fmt


def validate(r):
    required = ["ts", "event_id", "service", "method", "path", "status", "latency_ms"]
    missing = [k for k in required if r.get(k) in (None, "")]
    if missing:
        raise BadRecord(f"missing {','.join(missing)}")
    try:
        ts = datetime.fromisoformat(str(r["ts"]).replace("Z", "+00:00"))
        status = int(r["status"])
        latency = float(r["latency_ms"])
        nbytes = int(r.get("bytes") or 0)
    except (TypeError, ValueError) as e:
        raise BadRecord(f"bad type: {e}")
    if not 100 <= status <= 599:
        raise BadRecord("status out of range")
    if latency < 0:
        raise BadRecord("negative latency")
    return {"event_id": r["event_id"], "ts": ts, "service": r["service"], "region": r.get("region", "unknown"),
            "method": r["method"], "path": r["path"], "status": status, "latency_ms": latency,
            "bytes": nbytes, "user_id": r.get("user_id", "")}


def surrogate_key(*parts):
    """Stable 63-bit surrogate key, the same on every worker and every run."""
    h = hashlib.sha256("|".join(map(str, parts)).encode()).digest()
    return int.from_bytes(h[:8], "big") >> 1


def features(r, baselines=None):
    """Model features.

    v1 used raw log latency, which made the model flag slow-but-normal services (checkout) and miss
    spikes on fast ones (catalog). v2 measures latency against each service's own median, learned
    from training data, so a spike means "slow for this service".
    """
    base = (baselines or {}).get(r["service"])
    lat = math.log1p(r["latency_ms"]) - (math.log1p(base) if base else 0.0)
    return [lat, 1.0 if r["status"] >= 500 else 0.0, math.log1p(r["bytes"]) / 10.0]


def to_fact(r, score, is_anomaly):
    return {
        "event_id": r["event_id"],
        "event_ts": r["ts"].isoformat(),
        "date_key": int(r["ts"].strftime("%Y%m%d")),
        "service_key": surrogate_key(r["service"]),
        "endpoint_key": surrogate_key(r["service"], r["method"], r["path"]),
        "region": r["region"],
        "status_code": r["status"],
        "latency_ms": r["latency_ms"],
        "response_bytes": r["bytes"],
        "user_hash": hashlib.sha256(r["user_id"].encode()).hexdigest()[:16],   # no raw user ids downstream
        "anomaly_score": round(score, 4),
        "is_anomaly": bool(is_anomaly),
    }


def dims(r):
    """Yield (table, row) pairs for the dimension tables this record touches."""
    yield "dim_service", {"service_key": surrogate_key(r["service"]), "service_name": r["service"],
                          "owning_team": TEAMS.get(r["service"], "unknown")}
    yield "dim_endpoint", {"endpoint_key": surrogate_key(r["service"], r["method"], r["path"]),
                           "service_key": surrogate_key(r["service"]), "http_method": r["method"], "path": r["path"]}
    d = r["ts"].date()
    yield "dim_date", {"date_key": int(d.strftime("%Y%m%d")), "date": d.isoformat(),
                       "day_of_week": d.strftime("%A"), "is_weekend": d.weekday() >= 5}
