"""Streaming tests with Beam's TestStream: event-time windows, the watermark, late data and dead letter."""
import json

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to

from logpipe.streaming import ParseWithEventTime, service_health

T0 = 1_796_256_000  # 2026-12-03T00:00:00Z, start of a minute


def line(sec, service="checkout", status=200, latency=100.0):
    from datetime import datetime, timezone
    ts = datetime.fromtimestamp(T0 + sec, tz=timezone.utc).isoformat()
    return json.dumps({"ts": ts, "event_id": f"e{sec}{service}{status}", "service": service, "region": "us-west1",
                       "method": "GET", "path": "/api/x", "status": status, "latency_ms": latency,
                       "bytes": 100, "user_id": "u1"})


def streaming_pipeline():
    opts = PipelineOptions()
    opts.view_as(StandardOptions).streaming = True
    return TestPipeline(options=opts)


def summarize(rows):
    return rows | beam.Map(lambda r: (r["service"], r["window_start"][11:16], r["timing"], r["requests"], r["errors_5xx"]))


def test_on_time_window_then_late_update():
    stream = (TestStream()
              .advance_watermark_to(T0)
              .add_elements([line(5), line(20, status=503), line(70)])   # 2 in minute 0, 1 in minute 1
              .advance_watermark_to(T0 + 130)                            # both windows close on time
              .add_elements([line(30, status=500)])                      # late, but within allowed lateness
              .advance_watermark_to_infinity())
    with streaming_pipeline() as p:
        parsed = p | stream | beam.ParDo(ParseWithEventTime()).with_outputs(ParseWithEventTime.DEAD, main="ok")
        out = summarize(service_health(parsed.ok))
        assert_that(out, equal_to([
            ("checkout", "00:00", "on_time", 2, 1),
            ("checkout", "00:01", "on_time", 1, 0),
            ("checkout", "00:00", "late", 3, 2),          # accumulating pane: the late 500 is added, not lost
        ]))


def test_data_later_than_allowed_lateness_is_dropped():
    stream = (TestStream()
              .advance_watermark_to(T0)
              .add_elements([line(5)])
              .advance_watermark_to(T0 + 60 + 300 + 10)                  # past window end + allowed lateness
              .add_elements([line(10)])                                  # too late for minute 0
              .advance_watermark_to_infinity())
    with streaming_pipeline() as p:
        parsed = p | stream | beam.ParDo(ParseWithEventTime()).with_outputs(ParseWithEventTime.DEAD, main="ok")
        assert_that(summarize(service_health(parsed.ok)), equal_to([("checkout", "00:00", "on_time", 1, 0)]))


def test_bad_lines_go_to_dead_letter_and_services_are_separate():
    stream = (TestStream()
              .advance_watermark_to(T0)
              .add_elements([line(5), line(6, service="search"), '{"ts": "broken'])
              .advance_watermark_to_infinity())
    with streaming_pipeline() as p:
        parsed = p | stream | beam.ParDo(ParseWithEventTime()).with_outputs(ParseWithEventTime.DEAD, main="ok")
        assert_that(summarize(service_health(parsed.ok)), equal_to([
            ("checkout", "00:00", "on_time", 1, 0), ("search", "00:00", "on_time", 1, 0)]), label="health")
        assert_that(parsed[ParseWithEventTime.DEAD] | beam.Map(lambda d: d["raw_line"]),
                    equal_to(['{"ts": "broken']), label="dead")
