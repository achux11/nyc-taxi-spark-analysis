#!/usr/bin/env bash
# One-command run on Google Cloud, from Cloud Shell (a Linux terminal in the browser).
#
#   cd beam_log_pipeline && bash run_on_gcp.sh 2>&1 | tee run_log.txt
#
# What it does:
#   1. Enables Dataflow, BigQuery, Cloud Storage and Firestore; creates a bucket, two BigQuery datasets and a
#      Firestore database (skips anything that already exists).
#   2. REAL logs: downloads ~3.3 GB of real nginx access logs (Harvard Dataverse), stages them in Cloud Storage,
#      trains the anomaly model on a sample, and runs the Beam pipeline on Dataflow -> BigQuery logs_real + Firestore.
#   3. SIMULATED logs: generates 5,000,000 lines with injected incidents, trains and evaluates the model against
#      them, and runs the same pipeline on Dataflow -> BigQuery logs_sim.
#   4. Prints row counts, the line-by-line reconciliation and job runtimes, so the results can be quoted exactly.
# Cost: a few dollars of Dataflow time at most, covered by free-trial credits.
set -euo pipefail

PROJECT=$(gcloud config get-value project 2>/dev/null)
REGION=${REGION:-us-central1}
BUCKET=${BUCKET:-${PROJECT}-beam-logs}
SIM_EVENTS=${SIM_EVENTS:-5000000}
[ -n "$PROJECT" ] || { echo "No project set. Run: gcloud config set project YOUR_PROJECT_ID"; exit 1; }
echo "== Project $PROJECT | region $REGION | bucket gs://$BUCKET"

echo "== 1/4 Google Cloud resources"
gcloud services enable dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com \
  firestore.googleapis.com compute.googleapis.com --quiet
gsutil ls -b "gs://$BUCKET" >/dev/null 2>&1 || gsutil mb -l "$REGION" "gs://$BUCKET"
for ds in logs_real logs_sim; do bq --location=US show "$ds" >/dev/null 2>&1 || bq --location=US mk "$ds"; done
gcloud firestore databases describe --database="(default)" >/dev/null 2>&1 || \
  gcloud firestore databases create --location=nam5 --type=firestore-native --quiet

python3 -m venv .venv && source .venv/bin/activate
pip install -q --upgrade pip && pip install -q -r requirements.txt
mkdir -p data

DF_OPTS=(--runner DataflowRunner --project "$PROJECT" --region "$REGION" --temp_location "gs://$BUCKET/tmp"
         --setup_file ./setup.py --machine_type e2-standard-2 --max_num_workers 6 --sink bigquery)

echo "== 2/4 REAL logs (Harvard Dataverse, zanbil.ir nginx access log)"
python scripts/fetch_real_logs.py --bucket "$BUCKET" --sample-lines 400000
python -m logpipe.train_model --logs "data/real_sample.log" --labels none --out model_real.joblib --sample 400000
gsutil -q cp model_real.joblib "gs://$BUCKET/"
python -m logpipe.pipeline "${DF_OPTS[@]}" --job_name "beam-logs-real-$(date +%s)" \
  --input "gs://$BUCKET/real/access.log" --model "gs://$BUCKET/model_real.joblib" --dataset logs_real \
  --firestore_collection service_health --firestore_project "$PROJECT"

echo "== 3/4 SIMULATED logs ($SIM_EVENTS lines with injected incidents)"
python -m logpipe.generate_logs --events "$SIM_EVENTS" --out data/logs --shards 32
python -m logpipe.train_model --logs "data/logs/*.gz" --labels data/incident_labels.txt --out model_sim.joblib --sample 400000
gsutil -q -m cp data/logs/*.gz "gs://$BUCKET/sim/" && gsutil -q cp model_sim.joblib "gs://$BUCKET/"
python -m logpipe.pipeline "${DF_OPTS[@]}" --job_name "beam-logs-sim-$(date +%s)" \
  --input "gs://$BUCKET/sim/*.gz" --model "gs://$BUCKET/model_sim.joblib" --dataset logs_sim

echo "== 4/4 Results"
cat data/real_source.json; echo; cat model_real_eval.json; echo; cat model_sim_eval.json; echo
for ds in logs_real logs_sim; do
  echo "-- $ds: rows loaded, rows dead-lettered, total"
  bq query --use_legacy_sql=false --format=pretty \
    "SELECT (SELECT COUNT(*) FROM $ds.fact_request) AS loaded, (SELECT COUNT(*) FROM $ds.dead_letter) AS dead_letter,
            (SELECT COUNT(*) FROM $ds.fact_request) + (SELECT COUNT(*) FROM $ds.dead_letter) AS total,
            (SELECT COUNTIF(is_bot) FROM $ds.fact_request) AS bot_requests,
            (SELECT COUNTIF(is_anomaly) FROM $ds.fact_request) AS anomalies,
            (SELECT COUNT(*) FROM $ds.dim_service) AS services, (SELECT COUNT(*) FROM $ds.dim_endpoint) AS endpoints,
            (SELECT COUNT(*) FROM $ds.dim_date) AS days"
done
echo "-- logs_real: busiest sections"
bq query --use_legacy_sql=false --format=pretty \
  "SELECT s.service_name, SUM(a.requests) AS requests, ROUND(SUM(a.errors_5xx)/SUM(a.requests),4) AS error_rate,
          ROUND(SUM(a.bot_requests)/SUM(a.requests),3) AS bot_share
   FROM logs_real.agg_service_daily a JOIN logs_real.dim_service s USING (service_key)
   GROUP BY 1 ORDER BY requests DESC LIMIT 8"
echo "-- Firestore documents written"
python - <<PY
from google.cloud import firestore
print(sum(1 for _ in firestore.Client(project="$PROJECT").collection("service_health").stream()))
PY
echo "-- Dataflow jobs"
gcloud dataflow jobs list --region "$REGION" --limit 2 --format="table(name,state,creationTime,currentStateTime)"
echo "== Done. Send run_log.txt back."
