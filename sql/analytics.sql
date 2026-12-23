-- Named queries, loaded by src/warehouse.py. The gold_* queries run in the pipeline;
-- the dash_* queries run in the dashboard, where {where} holds the active filters.

-- name: gold_hourly_metrics
INSERT INTO gold.hourly_metrics
SELECT date_trunc('hour', event_timestamp) AS event_hour, service_id, region, authentication_type,
       count(*), count(*) FILTER (status = 'FAILURE'), sum(response_time_ms)
FROM silver.events
WHERE date_trunc('hour', event_timestamp) IN (SELECT event_hour FROM meta.dirty_hours)
GROUP BY ALL;

-- name: gold_hourly_failures
INSERT INTO gold.hourly_failures
SELECT date_trunc('hour', event_timestamp) AS event_hour, service_id, region, authentication_type,
       failure_reason, count(*)
FROM silver.events
WHERE status = 'FAILURE'
  AND date_trunc('hour', event_timestamp) IN (SELECT event_hour FROM meta.dirty_hours)
GROUP BY ALL;

-- name: gold_hourly_health
INSERT INTO gold.hourly_health
WITH e AS (
    SELECT date_trunc('hour', event_timestamp) AS event_hour, *
    FROM silver.events
    WHERE date_trunc('hour', event_timestamp) IN (SELECT event_hour FROM meta.dirty_hours)
), sliced AS (
    SELECT event_hour, 'overall' AS dimension, 'all' AS dimension_value, status, response_time_ms FROM e
    UNION ALL SELECT event_hour, 'service_id', service_id, status, response_time_ms FROM e
    UNION ALL SELECT event_hour, 'region', region, status, response_time_ms FROM e
    UNION ALL SELECT event_hour, 'authentication_type', authentication_type, status, response_time_ms FROM e
)
SELECT event_hour, dimension, dimension_value,
       count(*), count(*) FILTER (status = 'FAILURE'), avg((status = 'FAILURE')::INT),
       avg(response_time_ms), quantile_cont(response_time_ms, 0.5), quantile_cont(response_time_ms, 0.95)
FROM sliced
GROUP BY ALL;

-- name: dash_totals
SELECT coalesce(sum(events), 0) AS events, coalesce(sum(failures), 0) AS failures,
       sum(response_time_sum) / sum(events) AS avg_ms
FROM hourly_metrics WHERE {where};

-- name: dash_p95
SELECT quantile_cont(response_time_ms, 0.95) AS p95_ms FROM events WHERE {where};

-- name: dash_volume
SELECT event_hour, sum(events - failures) AS "Successful", sum(failures) AS "Failed"
FROM hourly_metrics WHERE {where} GROUP BY 1 ORDER BY 1;

-- name: dash_hour_profile
SELECT hour(event_hour) AS hour, sum(events) / count(DISTINCT event_hour::DATE) AS events
FROM hourly_metrics WHERE {where} GROUP BY 1 ORDER BY 1;

-- name: dash_reasons
SELECT failure_reason, sum(failures) AS failures
FROM hourly_failures WHERE {where} GROUP BY 1 ORDER BY 2;

-- name: dash_breakdown
SELECT {column} AS slice, count(*) AS events,
       100.0 * avg((status = 'FAILURE')::INT) AS failure_pct,
       avg(response_time_ms) AS avg_ms, quantile_cont(response_time_ms, 0.95) AS p95_ms
FROM events WHERE {where} GROUP BY 1 ORDER BY 2;

-- name: dash_service_heatmap
SELECT event_hour, service_id, sum(events) AS events, 100.0 * sum(failures) / sum(events) AS failure_pct
FROM hourly_metrics WHERE {where} GROUP BY 1, 2 ORDER BY 1, 2;

-- name: dash_latency
SELECT event_hour, avg(response_time_ms) AS "Average", quantile_cont(response_time_ms, 0.95) AS "95th percentile"
FROM events WHERE {where} GROUP BY 1 ORDER BY 1;
