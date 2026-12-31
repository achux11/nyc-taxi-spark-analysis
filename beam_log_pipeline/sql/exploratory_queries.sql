-- 1. Which services break most often? Daily 5xx rate and p95 latency by team.
SELECT s.owning_team, s.service_name, d.date,
       a.requests, a.error_rate, a.p95_latency_ms, a.anomalies
FROM logs_dw.agg_service_daily a
JOIN logs_dw.dim_service s USING (service_key)
JOIN logs_dw.dim_date d USING (date_key)
ORDER BY a.error_rate DESC
LIMIT 20;

-- 2. Slowest endpoints, using the fact table directly.
SELECT e.http_method, e.path, s.service_name,
       COUNT(*) AS requests,
       APPROX_QUANTILES(f.latency_ms, 100)[OFFSET(95)] AS p95_latency_ms
FROM logs_dw.fact_request f
JOIN logs_dw.dim_endpoint e USING (endpoint_key)
JOIN logs_dw.dim_service s ON s.service_key = f.service_key
GROUP BY 1, 2, 3
ORDER BY p95_latency_ms DESC;

-- 3. Weekday vs weekend error rates.
SELECT d.is_weekend, COUNTIF(f.status_code >= 500) / COUNT(*) AS error_rate
FROM logs_dw.fact_request f
JOIN logs_dw.dim_date d USING (date_key)
GROUP BY 1;

-- 4. Hours with clusters of anomalies (possible incidents to investigate).
SELECT TIMESTAMP_TRUNC(event_ts, HOUR) AS hour, s.service_name, COUNTIF(is_anomaly) AS anomalies
FROM logs_dw.fact_request f
JOIN logs_dw.dim_service s USING (service_key)
GROUP BY 1, 2
HAVING anomalies >= 5
ORDER BY anomalies DESC;

-- 5. Data quality: what share of raw lines failed parsing, and why?
SELECT error, COUNT(*) AS lines FROM logs_dw.dead_letter GROUP BY 1 ORDER BY 2 DESC;
