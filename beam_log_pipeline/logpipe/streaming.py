"""Streaming mode: per-service health in 1-minute event-time windows, with watermarks and late data.

The batch pipeline (pipeline.py) builds the star schema once over a day of logs. This module answers a
different question as the logs arrive: how is each service doing right now? Every request is stamped with
its own event time (when it happened, not when it arrived), grouped into fixed 1-minute windows per service,
and summarized as requests, 5xx errors, error rate and slowest latency.

- An on-time result is emitted when the watermark passes the end of the window.
- Requests that arrive up to ALLOWED_LATENESS_S late update the window again (an extra, accumulating pane),
  so a late log line corrects the number instead of being dropped.
- Requests later than that are dropped by Beam and counted, never silently mixed into the wrong minute.
- Unparseable lines go to a dead-letter output, exactly as in the batch pipeline.

Local replay of a log file (bounded, same windows):
    python -m logpipe.streaming --input "data/logs/*.gz" --output out_stream

Streaming from Pub/Sub on Dataflow (needs a project with billing):
    python -m logpipe.streaming --input_topic projects/$PROJECT/topics/logs --output gs://$BUCKET/health \
        --runner DataflowRunner --project $PROJECT --region us-central1 --temp_location gs://$BUCKET/tmp --streaming
"""
import argparse
import json

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions
from apache_beam.transforms import trigger, window

from logpipe.transforms import BadRecord, parse_line

WINDOW_S = 60
ALLOWED_LATENESS_S = 300


class ParseWithEventTime(beam.DoFn):
    """Parse a line and stamp it with the request's own time; bad lines go to dead letter."""
    DEAD = "dead_letter"

    def process(self, line):
        if isinstance(line, bytes):
            line = line.decode("utf-8", errors="replace")
        try:
            rec, _ = parse_line(line)
        except BadRecord as e:
            yield beam.pvalue.TaggedOutput(self.DEAD, {"raw_line": line[:500], "error": str(e)})
            return
        yield window.TimestampedValue(rec, rec["ts"].timestamp())


class HealthFn(beam.CombineFn):
    """requests, 5xx errors and max latency for one service in one window."""

    def create_accumulator(self):
        return (0, 0, 0.0)

    def add_input(self, acc, rec):
        n, err, worst = acc
        lat = rec.get("latency_ms") or 0.0
        return n + 1, err + (rec["status"] >= 500), max(worst, lat)

    def merge_accumulators(self, accs):
        accs = list(accs)
        return sum(a[0] for a in accs), sum(a[1] for a in accs), max((a[2] for a in accs), default=0.0)

    def extract_output(self, acc):
        n, err, worst = acc
        return {"requests": n, "errors_5xx": err, "error_rate": round(err / n, 4) if n else 0.0,
                "max_latency_ms": worst}


class FormatHealth(beam.DoFn):
    def process(self, kv, win=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        service, stats = kv
        yield {"service": service, "window_start": win.start.to_utc_datetime().isoformat(),
               "timing": {0: "early", 1: "on_time", 2: "late"}.get(pane.timing, "unknown"), **stats}


def service_health(records, streaming=True):
    """records: event-time-stamped parsed requests -> one row per service per window pane.

    streaming=True adds the late-data trigger (on-time pane + accumulating late panes). A bounded replay of
    files has no late data, so it uses plain 1-minute windows and emits exactly one row per service per minute.
    """
    if streaming:
        windowed = records | "Window1m" >> beam.WindowInto(
            window.FixedWindows(WINDOW_S),
            trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
            allowed_lateness=ALLOWED_LATENESS_S,
            accumulation_mode=trigger.AccumulationMode.ACCUMULATING)
    else:
        windowed = records | "Window1m" >> beam.WindowInto(window.FixedWindows(WINDOW_S))
    return (windowed
            | "KeyByService" >> beam.Map(lambda r: (r["service"], r))
            | "Health" >> beam.CombinePerKey(HealthFn())
            | "Format" >> beam.ParDo(FormatHealth()))


def run(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", help="log files to replay (bounded)")
    ap.add_argument("--input_topic", help="Pub/Sub topic to read (unbounded, needs --streaming)")
    ap.add_argument("--output", default="out_stream")
    args, beam_args = ap.parse_known_args(argv)
    opts = PipelineOptions(beam_args)
    opts.view_as(SetupOptions).save_main_session = False
    with beam.Pipeline(options=opts) as p:
        if args.input_topic:
            lines = p | "ReadPubSub" >> beam.io.ReadFromPubSub(topic=args.input_topic)
        else:
            lines = p | "ReadFiles" >> beam.io.ReadFromText(args.input)
        parsed = lines | "Parse" >> beam.ParDo(ParseWithEventTime()).with_outputs(ParseWithEventTime.DEAD, main="ok")
        health = service_health(parsed.ok, streaming=bool(args.input_topic))
        (health | "HealthJson" >> beam.Map(json.dumps)
                | "WriteHealth" >> beam.io.WriteToText(f"{args.output.rstrip('/')}/service_health", file_name_suffix=".jsonl",
                                                        num_shards=1 if not args.input_topic else 0))
        (parsed[ParseWithEventTime.DEAD] | "DeadJson" >> beam.Map(json.dumps)
                | "WriteDead" >> beam.io.WriteToText(f"{args.output.rstrip('/')}/dead_letter", file_name_suffix=".jsonl"))


if __name__ == "__main__":
    run()
