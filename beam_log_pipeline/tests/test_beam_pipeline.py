import json
from datetime import datetime, timezone

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from logpipe.pipeline import ParseLog, summarize
from logpipe.transforms import BadRecord, dims, features, parse_line, surrogate_key, to_fact

JSON_LINE = json.dumps({"ts": "2026-12-03T10:15:00+00:00", "event_id": "abc123", "service": "checkout",
                        "region": "us-west1", "method": "POST", "path": "/api/pay", "status": 200,
                        "latency_ms": 180.5, "bytes": 1200, "user_id": "u42"})
TEXT_LINE = ("2026-12-03T10:15:00.000000Z us-east1 catalog GET /api/item status=503 latency_ms=950.0 "
             "bytes=800 user=u7 id=deadbeef01")


NGINX_LINE = ('54.36.149.41 - - [22/Jan/2019:03:56:14 +0330] "GET /filter/27|13%20%D9%85,p53 HTTP/1.1" 200 30577 '
              '"-" "Mozilla/5.0 (compatible; AhrefsBot/6.1; +http://ahrefs.com/robot/)" "-"')


def test_parses_real_nginx_combined_format():
    rec, fmt = parse_line(NGINX_LINE)
    assert fmt == "nginx" and rec["status"] == 200 and rec["bytes"] == 30577
    assert rec["service"] == "filter" and rec["path"] == "/filter/{param}" and rec["is_bot"] is True
    assert rec["latency_ms"] is None and rec["ts"].utcoffset().total_seconds() == 3.5 * 3600


def test_nginx_fact_hides_ip_and_has_no_latency():
    rec, _ = parse_line(NGINX_LINE)
    fact = to_fact(rec, 0.1, False)
    assert "54.36.149.41" not in json.dumps(fact) and fact["latency_ms"] is None and fact["is_bot"] is True


def test_parses_structured_json():
    rec, fmt = parse_line(JSON_LINE)
    assert fmt == "json" and rec["status"] == 200 and rec["latency_ms"] == 180.5


def test_parses_unstructured_legacy_text():
    rec, fmt = parse_line(TEXT_LINE)
    assert fmt == "text" and rec["service"] == "catalog" and rec["status"] == 503


@pytest.mark.parametrize("bad", ['{"ts": "2026-12-03", "service": ', "garbage line", "",
                                 JSON_LINE.replace('"status": 200', '"status": 999'),
                                 JSON_LINE.replace('"latency_ms": 180.5', '"latency_ms": -1')])
def test_bad_lines_are_rejected(bad):
    with pytest.raises(BadRecord):
        parse_line(bad)


def test_surrogate_keys_are_stable_and_distinct():
    assert surrogate_key("checkout") == surrogate_key("checkout")
    assert surrogate_key("checkout") != surrogate_key("search")
    assert 0 <= surrogate_key("x") < 2 ** 63


def test_latency_feature_is_relative_to_service_baseline():
    rec, _ = parse_line(JSON_LINE)
    assert abs(features(rec, {"checkout": 180.5})[0]) < 1e-9      # at the median -> 0


def test_fact_row_hides_raw_user_id_and_links_dimensions():
    rec, _ = parse_line(JSON_LINE)
    fact = to_fact(rec, 0.42, False)
    assert "u42" not in json.dumps(fact)
    tables = dict(dims(rec))
    assert fact["service_key"] == tables["dim_service"]["service_key"]
    assert fact["endpoint_key"] == tables["dim_endpoint"]["endpoint_key"]
    assert fact["date_key"] == tables["dim_date"]["date_key"] == 20261203


def test_beam_parse_routes_bad_lines_to_dead_letter():
    with TestPipeline() as p:
        out = (p | beam.Create([JSON_LINE, TEXT_LINE, "garbage"])
                 | beam.ParDo(ParseLog()).with_outputs(ParseLog.DEAD, main="ok"))
        assert_that(out.ok | "ids" >> beam.Map(lambda r: r["event_id"]), equal_to(["abc123", "deadbeef01"]), label="ok")
        assert_that(out[ParseLog.DEAD] | "errs" >> beam.Map(lambda r: r["error"]),
                    equal_to(["unrecognized text format"]), label="dead")


def test_daily_summary_counts_errors_and_p95():
    rows = [{"status_code": 200, "latency_ms": float(i), "is_anomaly": False} for i in range(1, 20)]
    rows.append({"status_code": 503, "latency_ms": 900.0, "is_anomaly": True})
    s = summarize(((20261203, 1), rows))
    assert s["requests"] == 20 and s["errors_5xx"] == 1 and s["anomalies"] == 1
    assert s["error_rate"] == 0.05 and s["p95_latency_ms"] == 900.0


def test_daily_summary_without_latency_reports_none():
    rows = [{"status_code": 200, "latency_ms": None, "is_anomaly": False, "is_bot": True}] * 3
    s = summarize(((20190122, 1), rows))
    assert s["p95_latency_ms"] is None and s["bot_requests"] == 3
