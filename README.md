# NYC Taxi Demand & Pricing (PySpark) + Apache Beam Log Pipeline

[![CI](https://github.com/achux11/nyc-taxi-spark-analysis/actions/workflows/ci.yml/badge.svg)](https://github.com/achux11/nyc-taxi-spark-analysis/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/docs/3.5.3/api/python/)
[![Apache Beam](https://img.shields.io/badge/Apache%20Beam-2.x-F26B00)](https://beam.apache.org/)
[![BigQuery](https://img.shields.io/badge/BigQuery-star%20schema-4285F4?logo=googlecloud&logoColor=white)](beam_log_pipeline/sql/star_schema.sql)
[![Tableau](https://img.shields.io/badge/Tableau-Dashboard-E97627?logo=tableau&logoColor=white)](https://public.tableau.com/app/profile/achintya.vamshi.nudurupati1091/viz/NYCTaxiDemandPricing/NYCTaxiDemandPricing)

Two distributed data pipelines in one repo: **Part 1** answers business questions about New York taxi demand with
**Apache Spark**, and **Part 2** turns raw application logs into a **BigQuery star schema** with **Apache Beam**,
scoring every request with a machine learning model inside the pipeline.

## At a glance

| | Part 1: NYC Taxi Demand (Spark) | Part 2: Log Analytics Pipeline (Beam) |
|---|---|---|
| **Question** | Does rain bring more taxi riders? What drives fares and tips? | Can raw, messy logs become a clean warehouse model with anomalies flagged? |
| **Data** | 6 months of real NYC TLC trips (~300 MB Parquet), zones, NOAA weather | 1,000,000 log lines from a simulated instrumented service: JSON, plain text and corrupt lines |
| **Stack** | PySpark, Spark SQL, Spark MLlib, Tableau | Apache Beam, BigQuery, Google Cloud Dataflow, scikit-learn |
| **Key result** | Heavy-rain days had **12% more trips** (125K vs. 112K) | **Every line reconciled in BigQuery** (997,984 loaded + 2,016 dead-lettered); anomaly F1 **0.45 → 0.61** |
| **Read more** | [Part 1 below](#part-1-nyc-taxi-demand--pricing-spark) | [beam_log_pipeline/README.md](beam_log_pipeline/README.md) |

> 📊 **[Open the interactive Tableau dashboard →](https://public.tableau.com/app/profile/achintya.vamshi.nudurupati1091/viz/NYCTaxiDemandPricing/NYCTaxiDemandPricing)**

**Contents:** [Part 1](#part-1-nyc-taxi-demand--pricing-spark) · [Data](#data) · [Pipeline](#pipeline) · [Run it](#run-it) · [Forecast](#demand-forecast-per-zone-spark-mllib) · [Findings](#findings) · [Part 2](#part-2-log-analytics-pipeline-apache-beam) · [Project structure](#project-structure) · [Limitations](#limitations)

---

# Part 1: NYC Taxi Demand & Pricing (Spark)

**Does rain bring more taxi riders?** This part joins NYC taxi trip records with zone and weather data in
**Apache Spark**, answers three business questions, and presents the results in a **Tableau dashboard**:

1. **Does rain change taxi demand?**
2. **Does trip speed change what a rider pays, borough by borough?**
3. **Does the day's temperature change how much riders tip?**

> **About this part:** it started as my Big Data course project at UT Dallas, built with Hive and Spark. The original
> code was lost, so I rebuilt it from scratch in PySpark in **November 2026**. It answers the same three questions on
> public data, and anyone can rerun it.

## Data

| Dataset | Source | What it adds |
|---|---|---|
| Yellow taxi trips | [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (monthly Parquet) | Pickup/dropoff time, distance, location, fare, tip, total |
| Taxi zone lookup | TLC `taxi_zone_lookup.csv` | Maps each location ID to a zone and borough |
| Daily weather | [NOAA GHCN-Daily](https://www.ncei.noaa.gov/pub/data/ghcn/daily/), Central Park (USW00094728) | Daily high/low temperature, rainfall, snow, wind |

Trips are joined to zones on the pickup location ID, and to weather on the pickup date.

## Pipeline

```mermaid
flowchart LR
    A[Trips<br/>Parquet] --> C[Clean]
    C --> V[(Spark SQL views)]
    Z[Zone lookup<br/>CSV] --> V
    W[GHCN weather<br/>long format] --> P[Pivot to one row per day] --> V
    V --> Q1[Q1 Rain vs demand]
    V --> Q2[Q2 Speed vs cost by borough]
    V --> Q3[Q3 Temperature vs tips]
    Q1 & Q2 & Q3 --> R[results/*.csv + summary.md]
```

**Cleaning rules** (`src/taxi_analysis/clean.py`). Raw TLC data has duplicates and impossible values, so each trip must pass all of these:

| Rule | Why |
|---|---|
| Drop exact duplicate rows | Same trip recorded twice |
| Drop rows missing time, distance, location or fare | Can't be analyzed |
| Pickup inside the chosen date range | Monthly files contain stray trips from other years |
| Distance between 0 and 100 miles | Zero or huge distances are recording errors |
| Duration between 1 and 180 minutes | Removes zero-length and stuck-meter trips |
| Fare and total above $0, tip not negative | Refunds and voids |
| Speed at most 80 mph | Impossible speeds mean a bad time or distance |

**Analysis** (`src/taxi_analysis/analysis.py`) is written in **Spark SQL** over temporary views:
- **Q1:** daily trip counts joined to daily rainfall, grouped into no / light (< 2.5 mm) / moderate (< 10 mm) / heavy rain, plus the correlation between trips and rainfall. Weekday averages are shown separately, because weekends change demand on their own.
- **Q2:** per pickup borough, the correlation of trip speed with total amount paid, compared with the correlation of distance with total amount paid.
- **Q3:** daily average tip % on **card trips only** (TLC data doesn't record cash tips), correlated with the daily high temperature.

## Run it

**Easiest:** open [`notebooks/run_in_colab.ipynb`](notebooks/run_in_colab.ipynb) in Google Colab and run all cells.

**Locally** (needs Java 8, 11 or 17):
```bash
pip install -r requirements.txt
python download_data.py --year 2023 --months 1-6      # about 300 MB
python run_analysis.py --start 2023-01-01 --end 2023-07-01
pytest -q                                              # tests use small hand-made data
```
Results are written to `results/`: one CSV and one chart per question, plus a `summary.md`.

## Demand forecast per zone (Spark MLlib)

`run_forecast.py` forecasts **daily trips for each pickup zone** with an **MLlib** pipeline
(`StringIndexer → OneHotEncoder → VectorAssembler → GBTRegressor`) using the zone, day of week, weather and the
zone's own recent history (yesterday, same day last week, two weeks ago, average of the previous 7 days). It is
compared with the usual **"same day last week"** forecast.

The model predicts **today's trips relative to the zone's 7-day average**, so busy and quiet zones share one scale.
Tree depth is chosen on a **validation window**, and the final **test window is scored once**.

**Result on real data (Apr–Jun 2023, 9.8M trips, 81 zones, last 3 weeks held out):**

| Forecast | Error on test weeks (WAPE) |
|---|---|
| Spark MLlib gradient-boosted trees (depth 6, picked on validation) | 12.9% |
| Same day last week | **10.0%** |

**The simple baseline won, so it is the one to use.** A first version that predicted raw trip counts also lost
(13.2% vs. 11.4%). Taxi demand repeats weekly, and with only ~5 weeks of training history after holding out
validation and test weeks, the trees could not beat "same day last week". More history (a full year, to learn
seasonality and holidays) is the next thing to try before adding model complexity.

```bash
python run_forecast.py --start 2023-01-01 --end 2023-07-01      # writes results/demand_forecast.json
```

Metric: **WAPE** (share of trips the forecast gets wrong). Zones averaging fewer than 20 trips a day are left out,
because percentage errors on tiny zones are meaningless.

## Findings

From the original course version (Hive + Spark on the TLC trip data, zone lookup and NOAA weather), visualized in **Tableau Public**:

[![NYC Taxi Demand & Pricing dashboard in Tableau](https://public.tableau.com/static/images/NY/NYCTaxiDemandPricing/NYCTaxiDemandPricing/1.png)](https://public.tableau.com/app/profile/achintya.vamshi.nudurupati1091/viz/NYCTaxiDemandPricing/NYCTaxiDemandPricing)

*Click the image to open the interactive dashboard.*

**Rain vs. demand:** demand rose with rainfall, from about **112K** trips on an average dry day to **125K** on heavy-rain days, about **12% more**. Correlation between daily trips and rainfall: 0.16.

**Speed vs. cost:** the correlation is close to zero in every borough. Fares follow distance and the fare rules, not traffic speed.

**Temperature vs. tips:** correlation of 0.005. Tipping stays the same whatever the weather.

**Recommendations:** use rain forecasts to send more taxis to busy zones before storms, and consider rain-based dynamic pricing. Don't forecast tips from temperature; trip and zone patterns matter far more.

*A run of this rebuilt version saves the results as CSVs and charts in `results/`, ready to load into Tableau. Its numbers can differ slightly from the course version, since the months and cleaning rules may not match exactly.*

---

# Part 2: Log Analytics Pipeline (Apache Beam)

An **Apache Beam** pipeline that turns raw application logs into a **star schema** for **BigQuery** and scores every
request with an anomaly-detection model **inside the pipeline**. It runs locally or on **Google Cloud Dataflow**.
Full details, results and run commands: **[beam_log_pipeline/README.md](beam_log_pipeline/README.md)**.

```mermaid
flowchart LR
    A[Instrumented service<br/>JSON + text logs] --> B[Parse + validate]
    B -->|bad lines| D[dead_letter<br/>with reason]
    B -->|ok| E[Batch + score<br/>IsolationForest]
    E --> F[fact_request]
    B --> G[dim_service · dim_endpoint · dim_date]
    F --> H[agg_service_daily]
```

| Result (1,000,000 log lines) | Value |
|---|---|
| Loaded to `fact_request` | 997,984 |
| Sent to `dead_letter` with a reason | 2,016 |
| Lines lost | **0** (997,984 + 2,016 = 1,000,000, checked with SQL in BigQuery) |
| Runtime (DirectRunner, 2 processes, laptop) | 62 seconds |
| Anomaly model, v1 → v2 (held-out data) | F1 0.45 → **0.61**, recall 51% → **94%** |
| Streaming mode | 1-minute event-time windows, watermark, late-data updates; 1,000,000 lines -> 80,640 service-minute rows in 30 s |
| Tests | 18 pytest tests, including Beam `TestPipeline`, `TestStream` and real nginx lines |

> The service producing the logs is simulated; the logging, pipeline, data model, model and tests are real.

---

## Project structure

```
download_data.py            # get trips, zones and weather
run_analysis.py             # clean, answer Q1-Q3, write results/
src/taxi_analysis/
    load.py                 # read Parquet/CSV, pivot GHCN weather
    clean.py                # cleaning rules
    analysis.py             # Spark SQL for the three questions
    charts.py               # PNG charts for each question
run_forecast.py             # MLlib demand forecast per zone
src/taxi_analysis/forecast.py  # features, MLlib pipeline, WAPE vs. same-day-last-week
tests/test_pipeline.py      # cleaning and analysis tests on small data
tests/test_forecast.py      # forecast tests on small hand-made data
notebooks/run_in_colab.ipynb
beam_log_pipeline/          # Part 2: Apache Beam log pipeline -> BigQuery star schema (own README and tests)
```

## Limitations

- Correlation is not cause. Rainy days also differ in season and day of week.
- Weather comes from one station (Central Park) for the whole city.
- Tip analysis covers card trips only.
- Part 2's log data comes from a simulated service, and the request-level model catches only about half of the injected
  5xx bursts; time-window features (errors per service per minute) are the next step.

## Part 3: Scala data audit (`scala_audit/`)

The Python cleaning step drops bad rows. The Scala audit does the opposite: it keeps **every** raw trip,
labels the first rule each bad row breaks (missing field, outside the month, bad distance, bad duration,
non-positive fare, negative tip, impossible speed), and refuses to finish unless
**raw = passed + rejected**. Rejected rows are written out with their reason, so nothing disappears silently.

```bash
cd scala_audit
sbt test package          # 3 ScalaTest tests on small hand-made trips
spark-submit --class taxiaudit.RunAudit target/scala-2.12/taxi-data-audit_2.12-1.0.0.jar \
  ../data/trips/yellow_2023-04.parquet 2023-04-01 2023-05-01 out/
```

## Releasing

1. Every change goes in through CI: all three jobs (Python, Beam, Scala) must pass on `main`.
2. Add the change to `CHANGELOG.md` under a new version, using Semantic Versioning.
3. Tag and publish the release:

```bash
git tag -a v1.1.0 -m "v1.1.0: Scala data audit"
git push origin v1.1.0
gh release create v1.1.0 --title "v1.1.0" --notes-from-tag
```
