-- Star schema for request logs (BigQuery). The pipeline creates these tables; this file documents the model.
-- Grain of the fact table: one row per HTTP request.

CREATE TABLE IF NOT EXISTS logs_dw.dim_service (
  service_key  INT64 NOT NULL,   -- stable surrogate key (hash of service name)
  service_name STRING,
  owning_team  STRING
);

CREATE TABLE IF NOT EXISTS logs_dw.dim_endpoint (
  endpoint_key INT64 NOT NULL,   -- hash of service + method + path
  service_key  INT64,
  http_method  STRING,
  path         STRING
);

CREATE TABLE IF NOT EXISTS logs_dw.dim_date (
  date_key    INT64 NOT NULL,    -- YYYYMMDD
  date        DATE,
  day_of_week STRING,
  is_weekend  BOOL
);

CREATE TABLE IF NOT EXISTS logs_dw.fact_request (
  event_id       STRING,
  event_ts       TIMESTAMP,
  date_key       INT64,          -- -> dim_date
  service_key    INT64,          -- -> dim_service
  endpoint_key   INT64,          -- -> dim_endpoint
  region         STRING,
  status_code    INT64,
  latency_ms     FLOAT64,        -- NULL for real access logs, which do not record latency
  response_bytes INT64,
  user_hash      STRING,         -- hashed, raw user ids and IPs never reach the warehouse
  is_bot         BOOL,           -- crawler / script user agent (real access logs)
  anomaly_score  FLOAT64,        -- from the model scored inside the pipeline
  is_anomaly     BOOL
)
PARTITION BY DATE(event_ts)
CLUSTER BY service_key, status_code;

-- Pre-aggregated daily rollup written by the same pipeline run.
CREATE TABLE IF NOT EXISTS logs_dw.agg_service_daily (
  date_key INT64, service_key INT64, requests INT64, errors_5xx INT64,
  error_rate FLOAT64, p95_latency_ms FLOAT64, bot_requests INT64, anomalies INT64
);

-- Lines that could not be parsed, kept with the reason instead of silently dropped.
CREATE TABLE IF NOT EXISTS logs_dw.dead_letter (raw_line STRING, error STRING);
