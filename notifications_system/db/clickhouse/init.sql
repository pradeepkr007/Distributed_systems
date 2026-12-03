-- ClickHouse Initialization Schema
-- Grounded in Notification-System-Mock-OpenAI.md (Sections 9.6 & 19.4)

CREATE DATABASE IF NOT EXISTS notifications_analytics;

CREATE TABLE IF NOT EXISTS notifications_analytics.delivery_events
(
    event_id String,
    tenant_id String,
    campaign_id String,
    notification_id String,
    delivery_id String,
    user_id String,
    modality LowCardinality(String),
    event_type LowCardinality(String),
    event_time DateTime64(3),
    priority UInt8,
    provider_id LowCardinality(String),
    error_code String DEFAULT ''
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (tenant_id, campaign_id, event_time, delivery_id, event_id);

CREATE TABLE IF NOT EXISTS notifications_analytics.campaign_metrics
(
    tenant_id String,
    campaign_id String,
    event_date Date,
    modality LowCardinality(String),
    priority UInt8,
    total_jobs UInt64,
    dispatched_jobs UInt64,
    provider_accepted_jobs UInt64,
    delivered_jobs UInt64,
    read_jobs UInt64,
    failed_jobs UInt64,
    expired_jobs UInt64,
    suppressed_jobs UInt64,
    retry_count UInt64,
    updated_at DateTime
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (tenant_id, campaign_id, event_date, modality, priority);
