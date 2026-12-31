#!/usr/bin/env bash
# Free run (no billing, no card): Cloud Shell + the BigQuery sandbox.
#
#   cd beam_log_pipeline && bash run_free.sh 2>&1 | tee run_log.txt
#
# 1. Downloads the real nginx access log (Harvard Dataverse) and keeps the first LINES lines.
# 2. Trains the anomaly model on them and runs the Beam pipeline with the DirectRunner (Linux, 2 processes).
# 3. Loads every output table into the BigQuery sandbox (free, no billing; tables expire after 60 days)
#    and prints the line-by-line reconciliation and a few queries, so the results can be quoted exactly.
set -uo pipefail

LINES=${LINES:-1000000}
DATASET=${DATASET:-logs_real}
OUT=out_real
PROJECT=$(gcloud config get-value project 2>/dev/null)
echo "== Project ${PROJECT:-none} | $LINES real log lines | BigQuery dataset $DATASET"

echo "== 1/4 Python environment"
python3 -m venv .venv && source .venv/bin/activate
pip install -q --upgrade pip && pip install -q -r requirements.txt || exit 1

echo "== 2/4 Real logs"
python scripts/sample_real_logs.py --lines "$LINES" --out data/real_logs.log || exit 1

echo "== 3/4 Model + Beam pipeline (DirectRunner)"
python -m logpipe.train_model --logs data/real_logs.log --labels none --out model_real.joblib --sample 400000 || exit 1
rm -rf "./$OUT"
START=$(date +%s)
python -m logpipe.pipeline --input data/real_logs.log --model model_real.joblib --sink local --output "$OUT" \
  --direct_running_mode=multi_processing --direct_num_workers=2 || exit 1
echo "pipeline_seconds=$(( $(date +%s) - START ))"
python - <<PY
import glob
count = lambda t: sum(1 for f in glob.glob("$OUT/%s-*.jsonl" % t) for _ in open(f))
for t in ["fact_request", "dead_letter", "dim_service", "dim_endpoint", "dim_date", "agg_service_daily"]:
    print(f"{t:20s} {count(t):,}")
loaded, dead = count("fact_request"), count("dead_letter")
raw = sum(1 for _ in open("data/real_logs.log", "rb"))
print(f"reconciliation: raw={raw:,} loaded={loaded:,} dead_letter={dead:,} matches={raw == loaded + dead}")
PY

echo "== 4/4 BigQuery sandbox"
bq --location=US show "$DATASET" >/dev/null 2>&1 || bq --location=US mk "$DATASET"
for t in fact_request dead_letter dim_service dim_endpoint dim_date agg_service_daily; do
  cat "$OUT"/$t-*.jsonl > "/tmp/$t.jsonl"
  bq --location=US load --replace --source_format=NEWLINE_DELIMITED_JSON --autodetect \
    "$DATASET.$t" "/tmp/$t.jsonl" >/dev/null && echo "loaded $t" || echo "FAILED to load $t"
done
bq query --use_legacy_sql=false --format=pretty \
  "SELECT (SELECT COUNT(*) FROM $DATASET.fact_request) AS loaded, (SELECT COUNT(*) FROM $DATASET.dead_letter) AS dead_letter,
          (SELECT COUNTIF(is_bot) FROM $DATASET.fact_request) AS bot_requests,
          (SELECT COUNTIF(is_anomaly) FROM $DATASET.fact_request) AS anomalies,
          (SELECT COUNT(*) FROM $DATASET.dim_endpoint) AS endpoints, (SELECT COUNT(*) FROM $DATASET.dim_date) AS days"
bq query --use_legacy_sql=false --format=pretty \
  "SELECT s.service_name, SUM(a.requests) AS requests, ROUND(SUM(a.errors_5xx)/SUM(a.requests),4) AS error_rate,
          ROUND(SUM(a.bot_requests)/SUM(a.requests),3) AS bot_share
   FROM $DATASET.agg_service_daily a JOIN $DATASET.dim_service s USING (service_key)
   GROUP BY 1 ORDER BY requests DESC LIMIT 8"
echo "== Done. Send the end of run_log.txt back."
