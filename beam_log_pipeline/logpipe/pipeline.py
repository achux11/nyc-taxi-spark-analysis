"""Apache Beam pipeline: raw logs -> parsed, validated, scored -> star schema.

Runs locally (DirectRunner, writes JSON files) or on Google Cloud Dataflow (writes BigQuery).

Local:
    python -m logpipe.pipeline --input "data/logs/*.gz" --model model.joblib --sink local --output out/

Dataflow:
    python -m logpipe.pipeline --runner DataflowRunner --project $PROJECT --region us-central1 \
        --temp_location gs://$BUCKET/tmp --input "gs://$BUCKET/logs/*.gz" --model gs://$BUCKET/model.joblib \
        --sink bigquery --dataset logs_dw --setup_file ./setup.py
"""
import argparse
import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, SetupOptions

from logpipe.transforms import BadRecord, dims, features, parse_line, to_fact

FACT_SCHEMA = ("event_id:STRING,event_ts:TIMESTAMP,date_key:INTEGER,service_key:INTEGER,endpoint_key:INTEGER,"
               "region:STRING,status_code:INTEGER,latency_ms:FLOAT,response_bytes:INTEGER,user_hash:STRING,"
               "anomaly_score:FLOAT,is_anomaly:BOOLEAN")
DIM_SCHEMAS = {
    "dim_service": "service_key:INTEGER,service_name:STRING,owning_team:STRING",
    "dim_endpoint": "endpoint_key:INTEGER,service_key:INTEGER,http_method:STRING,path:STRING",
    "dim_date": "date_key:INTEGER,date:DATE,day_of_week:STRING,is_weekend:BOOLEAN",
}
AGG_SCHEMA = ("date_key:INTEGER,service_key:INTEGER,requests:INTEGER,errors_5xx:INTEGER,"
              "error_rate:FLOAT,p95_latency_ms:FLOAT,anomalies:INTEGER")
DEAD_SCHEMA = "raw_line:STRING,error:STRING"


class ParseLog(beam.DoFn):
    """Parse JSON and plain-text lines; route anything unusable to a dead-letter output."""
    DEAD = "dead_letter"

    def process(self, line):
        try:
            rec, fmt = parse_line(line)
            beam.metrics.Metrics.counter("parse", f"ok_{fmt}").inc()
            yield rec
        except BadRecord as e:
            beam.metrics.Metrics.counter("parse", "dead_letter").inc()
            yield beam.pvalue.TaggedOutput(self.DEAD, {"raw_line": line[:500], "error": str(e)})


class ScoreAnomaly(beam.DoFn):
    """Load the trained model once per worker and score each request inside the pipeline."""

    def __init__(self, model_path):
        self.model_path = model_path
        self.model = None

    def setup(self):
        import joblib
        from apache_beam.io.filesystems import FileSystems
        with FileSystems.open(self.model_path) as f:
            bundle = joblib.load(f)
        self.model, self.baselines, self.threshold = bundle["model"], bundle["baselines"], bundle["threshold"]

    def process(self, batch):
        # Score a batch at once: one model call per few thousand rows instead of one per row.
        scores = -self.model.score_samples([features(r, self.baselines) for r in batch])   # higher = more unusual
        for rec, score in zip(batch, scores):
            is_anom = bool(score > self.threshold)
            if is_anom:
                beam.metrics.Metrics.counter("model", "anomalies").inc()
            yield to_fact(rec, float(score), is_anom)


def p95(values):
    v = sorted(values)
    return v[min(len(v) - 1, int(0.95 * len(v)))] if v else 0.0


def summarize(kv):
    (date_key, service_key), rows = kv
    rows = list(rows)
    errors = sum(r["status_code"] >= 500 for r in rows)
    return {"date_key": date_key, "service_key": service_key, "requests": len(rows), "errors_5xx": errors,
            "error_rate": round(errors / len(rows), 4), "p95_latency_ms": p95([r["latency_ms"] for r in rows]),
            "anomalies": sum(r["is_anomaly"] for r in rows)}


def write(pcoll, name, schema, args):
    if args.sink == "bigquery":
        return pcoll | f"BQ_{name}" >> beam.io.WriteToBigQuery(
            f"{args.dataset}.{name}", schema=schema,
            write_disposition=beam.io.BigQueryDisposition.WRITE_TRUNCATE,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED)
    return (pcoll | f"Json_{name}" >> beam.Map(json.dumps)
            | f"Write_{name}" >> beam.io.WriteToText(f"{args.output.rstrip('/')}/{name}", file_name_suffix=".jsonl"))


def build(p, args):
    parsed = (p | "ReadLogs" >> beam.io.ReadFromText(args.input)
                | "Parse" >> beam.ParDo(ParseLog()).with_outputs(ParseLog.DEAD, main="ok"))
    records = parsed.ok
    facts = (records | "Batch" >> beam.BatchElements(min_batch_size=500, max_batch_size=5000)
                     | "Score" >> beam.ParDo(ScoreAnomaly(args.model)))

    # Dimensions: emit (table, row) pairs, de-duplicate by surrogate key, split per table.
    dim_rows = (records | "Dims" >> beam.FlatMap(dims)
                        | "DimKey" >> beam.Map(lambda tr: ((tr[0], json.dumps(tr[1], sort_keys=True)), None))
                        | "DistinctDims" >> beam.CombinePerKey(lambda _: None)
                        | "DimBack" >> beam.Map(lambda kv: (kv[0][0], json.loads(kv[0][1]))))
    for table, schema in DIM_SCHEMAS.items():
        rows = dim_rows | f"Only_{table}" >> beam.Filter(lambda tr, t=table: tr[0] == t) | f"Row_{table}" >> beam.Values()
        write(rows, table, schema, args)

    write(facts, "fact_request", FACT_SCHEMA, args)
    daily = (facts | "KeyDaily" >> beam.Map(lambda r: ((r["date_key"], r["service_key"]), r))
                   | "GroupDaily" >> beam.GroupByKey()
                   | "Summarize" >> beam.Map(summarize))
    write(daily, "agg_service_daily", AGG_SCHEMA, args)
    write(parsed[ParseLog.DEAD], "dead_letter", DEAD_SCHEMA, args)
    return facts, daily, parsed[ParseLog.DEAD]


def run(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--sink", choices=["local", "bigquery"], default="local")
    ap.add_argument("--output", default="out")
    ap.add_argument("--dataset", default="logs_dw")
    args, beam_args = ap.parse_known_args(argv)
    opts = PipelineOptions(beam_args)
    opts.view_as(SetupOptions).save_main_session = False
    with beam.Pipeline(options=opts) as p:
        build(p, args)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
