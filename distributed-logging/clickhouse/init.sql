CREATE DATABASE IF NOT EXISTS observability;

-- 1. Raw Enriched Logs Table (Replaces Elasticsearch)
CREATE TABLE IF NOT EXISTS observability.logs (
    timestamp DateTime64(3, 'UTC'),
    service LowCardinality(String),
    level LowCardinality(String),
    correlation_id String,
    status_code UInt16,
    status_class LowCardinality(String),
    latency_ms UInt32,
    message String,
    user_password String,
    region LowCardinality(String),
    environment LowCardinality(String),
    agent_host String,
    INDEX idx_corr correlation_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_msg message TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 1
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (service, timestamp);

-- 2. Real-Time Materialized View (Replaces Flink Windowing + TimescaleDB)
CREATE MATERIALIZED VIEW IF NOT EXISTS observability.service_metrics_mv
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMMDD(window_end)
ORDER BY (service, window_end)
AS SELECT
    service,
    toStartOfInterval(timestamp, INTERVAL 10 SECOND) AS window_end,
    count() AS total_logs,
    countIf(level = 'ERROR') AS error_count,
    sum(latency_ms) AS total_latency_ms
FROM observability.logs
GROUP BY service, window_end;