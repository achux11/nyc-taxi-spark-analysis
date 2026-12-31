# Part 2: Log Analytics Pipeline (Apache Beam → BigQuery Star Schema, In-Pipeline Anomaly Detection)

*Part of [nyc-taxi-spark-analysis](../README.md). Part 1 processes taxi trips with Spark; this part builds a batch pipeline with Apache Beam for Google Cloud Dataflow.*

An **Apache Beam** pipeline that turns raw application logs into a **dimensional data model** (star schema), scores
every request with a **machine learning model inside the pipeline**, and runs either locally or on **Google Cloud
Dataflow** writing to **BigQuery**.

It runs on two kinds of input:

| Input | What it is | Why |
|---|---|---|
| **Real logs** | ~3.3 GB of nginx access logs from an e-commerce site ([Zaker 2019, Harvard Dataverse](https://doi.org/10.7910/DVN/3QBYB5)) | Real traffic: messy URLs, bots, real error patterns |
| **Simulated logs** | An instrumented service (`generate_logs.py`) writing JSON, legacy plain-text and corrupt lines, with injected incidents | Ground truth, so the anomaly model can be scored for precision and recall |

```mermaid
flowchart LR
    A[Instrumented service<br/>JSON + legacy text logs] --> B[ReadFromText<br/>gz shards]
    B --> C{Parse + validate}
    C -->|bad lines| D[dead_letter<br/>with reason]
    C -->|ok| E[BatchElements]
    E --> F[Score with<br/>IsolationForest]
    F --> G[fact_request]
    C --> H[dim_service<br/>dim_endpoint<br/>dim_date]
    G --> I[agg_service_daily]
```

## What it does

| Step | Detail |
|---|---|
| **Instrumented logging** | The simulated service emits one log line per request: structured JSON, plus a legacy service that still logs **unstructured plain text**, plus ~0.2% corrupt lines |
| **Parse and validate** | One `DoFn` handles three formats (JSON, legacy text, nginx combined log), checks types and ranges, flags bots by user agent, and sends anything unusable to a **dead-letter table with the reason** instead of dropping it |
| **Dimensional model** | Star schema: `fact_request` (one row per request) joined to `dim_service`, `dim_endpoint`, `dim_date` through **stable hashed surrogate keys**, identical on every worker and every run |
| **ML in the pipeline** | An IsolationForest model is loaded **once per worker** (`DoFn.setup`) and scores requests in **batches** (`BatchElements`) |
| **Rollups** | `agg_service_daily`: requests, 5xx error rate, p95 latency, bot requests and anomalies per service per day, built with a **`CombineFn`** so no worker ever holds a whole day of rows (a `GroupByKey` version would break on hot keys at millions of rows) |
| **NoSQL serving layer** | The daily rollup is also written to **Firestore** documents, so an app or alerting job can read a service's health in milliseconds without querying the warehouse |
| **Privacy** | Raw user ids and IP addresses are hashed before they reach the warehouse |
| **BigQuery** | `fact_request` is partitioned by day and clustered by service and status (`sql/star_schema.sql`) |

## Results (1,000,000 log lines, loaded into BigQuery)

Run with `bash run_free.sh`: Beam DirectRunner, then every table loaded into the BigQuery sandbox.

| Check | Result |
|---|---|
| Lines read | 1,000,000 (848,294 JSON, 149,690 plain text, 2,016 corrupt; 9,979 in injected incidents) |
| Loaded to `fact_request` | **997,984** |
| Routed to `dead_letter` | **2,016**, all with a reason (`invalid json`) |
| Reconciliation | 997,984 + 2,016 = 1,000,000, **no line silently lost**, confirmed with SQL in BigQuery |
| Runtime (DirectRunner, 2 processes, laptop) | 62 seconds |
| Tables in BigQuery | `fact_request`, `dead_letter`, `dim_service` (4), `dim_endpoint` (10), `dim_date` (14), `agg_service_daily` (56) |

### Anomaly model: the failure and the fix

The incidents (latency spikes and 5xx bursts) were injected on purpose, so the model can be scored against ground truth.
It trains on 200,000 rows and is evaluated on 200,000 held-out rows it never sees (1,954 incident requests).

| Version | Precision | Recall | F1 |
|---|---|---|---|
| v1: raw latency | 40.0% | 50.5% | 0.45 |
| v2: latency relative to each service's median + alert threshold tuned for F1 on a validation split | 45.4% | **94.3%** | **0.61** |

On an earlier 200,000-line run, the F1-tuned threshold landed elsewhere (v2: 87.7% precision, 51.4% recall, F1 0.65).
F1 improved by a similar amount both times, but the precision/recall split depends on where the threshold falls, so a
production alert would fix the threshold to the cost of a missed incident vs. a false page rather than tune it on F1.

**What went wrong in v1:** checkout is naturally ~3x slower than catalog, so raw latency made the model flag normal
checkout traffic and miss spikes on fast services. Measuring latency against each service's own median (learned on
training rows only) fixed most false alarms. The threshold is chosen on a validation split, never on the test rows.

**Known limit:** at this threshold, fewer than half of the flagged requests are real incidents (45.4% precision).
Many incidents are 5xx bursts with only moderately higher latency, which look like normal 5xx errors one request at a
time. Time-window features (errors per service per minute) are the natural next step to raise precision.

## Streaming mode: per-service health in 1-minute windows (`logpipe/streaming.py`)

The batch pipeline builds the star schema once over a day of logs. The streaming mode answers "how is each service
doing right now?" as logs arrive. Every request is stamped with its own event time, grouped into fixed 1-minute windows
per service, and summarized as requests, 5xx errors, error rate and slowest latency.

| Behavior | How |
|---|---|
| On-time result | emitted when the watermark passes the end of the minute |
| Late data | lines up to 5 minutes late update the minute again (accumulating late pane), so the number is corrected, not lost |
| Very late data | dropped by Beam after the allowed lateness, never mixed into the wrong minute |
| Bad lines | dead-letter output, as in the batch pipeline |
| Source | Pub/Sub on Dataflow (`--input_topic`), or a replay of log files for local runs |

3 tests use Beam's `TestStream` to control the watermark: on-time panes, a late 500 error updating its minute,
data past the allowed lateness being dropped, and dead-letter routing.

Local replay of 1,000,000 simulated lines (DirectRunner, 2 processes): **80,640 per-service-minute rows in 30 seconds**
(4 services x 14 days x 1,440 minutes), and 997,984 requests + 2,016 dead-lettered lines = 1,000,000.

```bash
python -m logpipe.streaming --input "data/logs/*.gz" --output out_stream
```

> Note: the simulator spreads incidents evenly over time, so these windows do not raise the anomaly model's precision.
> Real incidents cluster in time; per-minute error rates are the feature to add once logs with real bursts are available.

## Run it

```bash
cd beam_log_pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m logpipe.generate_logs --events 200000 --out data/logs --shards 4
python -m logpipe.train_model --logs "data/logs/*.gz" --labels data/incident_labels.txt --out model.joblib
python -m logpipe.pipeline --input "data/logs/*.gz" --model model.joblib --sink local --output out
pytest -q                                   # 18 tests
```

## Free run: no billing (Cloud Shell + BigQuery sandbox)

Runs the pipeline without a billing account: Cloud Shell (a free Linux VM) generates 1,000,000 simulated log lines,
the Beam DirectRunner processes them, and every output table is loaded into the free BigQuery sandbox
(tables expire after 60 days). The script prints the model's precision and recall and the line-by-line reconciliation.

```bash
git clone https://github.com/achux11/nyc-taxi-spark-analysis && cd nyc-taxi-spark-analysis/beam_log_pipeline
bash run_free.sh 2>&1 | tee run_log.txt          # EVENTS=2000000 bash run_free.sh for more
```

## Run it on Google Cloud (Dataflow + BigQuery + Firestore)

One command from **Cloud Shell** (a Linux terminal in the browser) does everything: creates the resources, downloads
the real logs, trains both models, runs both Dataflow jobs and prints the results:

```bash
git clone https://github.com/achux11/nyc-taxi-spark-analysis && cd nyc-taxi-spark-analysis/beam_log_pipeline
bash run_on_gcp.sh 2>&1 | tee run_log.txt
```

Or step by step, inside `beam_log_pipeline/`:

```bash
export PROJECT=$(gcloud config get-value project) REGION=us-central1 BUCKET=$PROJECT-logs
gcloud services enable dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com
gsutil mb -l $REGION gs://$BUCKET
bq mk --location=US logs_dw

python -m logpipe.generate_logs --events 5000000 --out data/logs --shards 32
python -m logpipe.train_model --sample 400000
gsutil -m cp data/logs/*.gz gs://$BUCKET/logs/ && gsutil cp model.joblib gs://$BUCKET/

python -m logpipe.pipeline --runner DataflowRunner --project $PROJECT --region $REGION \
  --temp_location gs://$BUCKET/tmp --input "gs://$BUCKET/logs/*.gz" --model gs://$BUCKET/model.joblib \
  --sink bigquery --dataset logs_dw --setup_file ./setup.py --max_num_workers 4
```

Then run the queries in `sql/exploratory_queries.sql` in the BigQuery console.

## Exploratory queries (`sql/exploratory_queries.sql`)

1. Which services break most often (daily 5xx rate and p95 latency by team)
2. Slowest endpoints (`APPROX_QUANTILES` on the fact table)
3. Weekday vs weekend error rates
4. Hours with anomaly clusters worth investigating
5. Data quality: share of raw lines that failed parsing, and why

## Tests (`tests/test_beam_pipeline.py`)

18 pytest tests: all three log formats parse (including real nginx lines), 5 kinds of bad lines are rejected, surrogate keys are stable, fact rows link
to their dimensions and never contain raw user ids, the Beam `ParDo` routes bad lines to dead letter
(`TestPipeline` + `assert_that`), and the daily rollup computes error rate, p95 and bot counts correctly, with or without latency.

## Project layout

```
logpipe/generate_logs.py   simulated instrumented service (JSON + legacy text + corrupt lines, injected incidents)
logpipe/transforms.py      parsing, validation, surrogate keys, features, fact and dimension rows
logpipe/train_model.py     IsolationForest training, v1 vs v2 evaluation, F1-tuned threshold
logpipe/pipeline.py        Apache Beam pipeline (DirectRunner or DataflowRunner; local files, BigQuery, Firestore)
scripts/fetch_real_logs.py downloads the real access log from Harvard Dataverse and stages it in Cloud Storage
run_on_gcp.sh              one-command Google Cloud run
sql/star_schema.sql        BigQuery DDL: partitioned, clustered fact table + dimensions
sql/exploratory_queries.sql
tests/test_beam_pipeline.py
```

**Author:** Achintya Vamshi Nudurupati · [GitHub @achux11](https://github.com/achux11) · [LinkedIn](https://linkedin.com/in/achintya11)
