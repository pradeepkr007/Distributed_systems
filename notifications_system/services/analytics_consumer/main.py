import logging
import time
from datetime import datetime, timezone

from shared import config
from shared.db import ch_insert_rows, ch_query, get_db_conn, init_pg_pool
from shared.kafka_client import create_consumer, ensure_topics
from shared.lifecycle import log_lifecycle

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("analytics-consumer")


def wait_for_clickhouse():
    for attempt in range(30):
        try:
            ch_query("SELECT 1")
            logger.info("ClickHouse connection verified.")
            return
        except Exception as exc:
            logger.warning("Waiting for ClickHouse (%s/30): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not connect to ClickHouse")


def _to_ch_datetime(iso_str: str) -> str:
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _to_ch_date(iso_str: str) -> str:
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d")


def main():
    init_pg_pool()
    wait_for_clickhouse()
    ensure_topics()
    consumer = create_consumer([config.TOPIC_DELIVERY_EVENTS], group_id="clickhouse-analytics-group")
    logger.info("Analytics Consumer started, streaming delivery-events -> ClickHouse.")

    for msg in consumer:
        tracking_id = "unknown"
        try:
            evt = msg.value
            event_id = evt.get("event_id", "")
            event_type = evt.get("event_type", "")
            event_time = evt.get("event_time") or datetime.now(timezone.utc).isoformat()
            tenant_id = evt.get("tenant_id", "tenant-101")
            campaign_id = evt.get("campaign_id") or "ad-hoc"
            notification_id = evt.get("notification_id", "")
            tracking_id = evt.get("tracking_id") or notification_id or "unknown"
            delivery_id = evt.get("delivery_id", "")
            user_id = evt.get("user_id", "")
            modality = evt.get("modality", "EMAIL")
            priority = int(evt.get("priority", 1))
            provider_id = evt.get("provider_id") or ""
            error_code = evt.get("error_code") or ""

            # Idempotent deduplication before incrementing SummingMergeTree counters
            with get_db_conn(commit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO processed_events (event_id, consumer_name) VALUES (%s, 'clickhouse-analytics') ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                        (event_id,),
                    )
                    if not cur.fetchone():
                        log_lifecycle(
                            logger,
                            "analytics_duplicate_event_ignored",
                            tracking_id,
                            event_id=event_id,
                            event_type=event_type,
                            delivery_id=delivery_id,
                        )
                        consumer.commit()
                        continue

            ch_event_row = {
                "event_id": event_id,
                "tenant_id": tenant_id,
                "campaign_id": campaign_id,
                "notification_id": notification_id,
                "delivery_id": delivery_id,
                "user_id": user_id,
                "modality": modality,
                "event_type": event_type,
                "event_time": _to_ch_datetime(event_time),
                "priority": priority,
                "provider_id": provider_id,
                "error_code": error_code,
            }
            ch_insert_rows("delivery_events", [ch_event_row])

            metric_row = {
                "tenant_id": tenant_id,
                "campaign_id": campaign_id,
                "event_date": _to_ch_date(event_time),
                "modality": modality,
                "priority": priority,
                "total_jobs": 1 if event_type == "DeliveryCreated" else 0,
                "dispatched_jobs": 1 if event_type == "DeliveryDispatched" else 0,
                "provider_accepted_jobs": 1 if event_type == "ProviderAccepted" else 0,
                "delivered_jobs": 1 if event_type == "DeliverySucceeded" else 0,
                "read_jobs": 1 if event_type == "NotificationRead" else 0,
                "failed_jobs": 1 if event_type == "DeliveryFailed" else 0,
                "expired_jobs": 1 if event_type == "DeliveryExpired" else 0,
                "suppressed_jobs": 1 if event_type == "DeliverySuppressed" else 0,
                "retry_count": 1 if event_type == "DeliveryRetryScheduled" else 0,
                "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }
            ch_insert_rows("campaign_metrics", [metric_row])
            consumer.commit()
            log_lifecycle(
                logger,
                "analytics_event_persisted",
                tracking_id,
                event_id=event_id,
                event_type=event_type,
                delivery_id=delivery_id,
                modality=modality,
            )
        except Exception as exc:
            log_lifecycle(
                logger,
                "analytics_event_processing_failed",
                tracking_id,
                level=logging.ERROR,
                error=str(exc),
            )
            logger.error("Analytics consumer error: %s", exc, exc_info=True)
            time.sleep(1)


if __name__ == "__main__":
    main()
