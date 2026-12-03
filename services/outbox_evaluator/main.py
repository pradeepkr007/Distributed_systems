import json
import logging
import threading
import time
import uuid
from datetime import datetime, timezone

from shared import config
from shared.db import get_db_conn, get_redis, init_pg_pool
from shared.dnd import evaluate_dnd
from shared.kafka_client import create_consumer, create_producer, ensure_topics
from shared.lifecycle import log_lifecycle

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("outbox-evaluator")


def _render_template(text: str, variables: dict) -> str:
    result = text or ""
    for k, v in (variables or {}).items():
        result = result.replace(f"{{{{{k}}}}}", str(v))
    return result


def outbox_relay_loop(producer):
    logger.info("Outbox Relay loop started.")
    while True:
        tracking_id = "unknown"
        try:
            with get_db_conn(commit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT event_id, aggregate_id, partition_key, payload
                        FROM outbox_events
                        WHERE status = 'PENDING'
                        ORDER BY created_at ASC
                        LIMIT 50
                        FOR UPDATE SKIP LOCKED
                        """
                    )
                    rows = cur.fetchall()
                    published_events = []
                    for row in rows:
                        payload = row["payload"]
                        if isinstance(payload, str):
                            payload = json.loads(payload)
                        data = payload.get("data", {})
                        tracking_id = data.get("tracking_id") or data.get("notification_id") or row["aggregate_id"]
                        producer.send(
                            config.TOPIC_NOTIFICATION_CREATED,
                            key=row["partition_key"],
                            value=row["payload"],
                        )
                        cur.execute(
                            "UPDATE outbox_events SET status='PUBLISHED', published_at=NOW() WHERE event_id=%s",
                            (row["event_id"],),
                        )
                        published_events.append((tracking_id, row["event_id"], row["aggregate_id"]))
                    if rows:
                        producer.flush()
                        for tracking_id, event_id, aggregate_id in published_events:
                            log_lifecycle(
                                logger,
                                "outbox_published",
                                tracking_id,
                                outbox_event_id=event_id,
                                aggregate_id=aggregate_id,
                            )
                        logger.info("Relayed %d outbox event(s) to Kafka.", len(rows))
        except Exception as exc:
            log_lifecycle(
                logger,
                "outbox_relay_failed",
                tracking_id,
                level=logging.ERROR,
                error=str(exc),
            )
            logger.error("Outbox relay error: %s", exc)
        time.sleep(0.5)


def _get_user_and_prefs(cur, r, tenant_id: str, user_id: str):
    cur.execute("SELECT * FROM users WHERE tenant_id=%s AND user_id=%s", (tenant_id, user_id))
    user = cur.fetchone()
    if not user:
        return None, None, []

    cache_key = f"pref:{tenant_id}:{user_id}"
    cached = r.get(cache_key)
    if cached:
        prefs = json.loads(cached)
    else:
        cur.execute("SELECT categories, version FROM user_preferences WHERE tenant_id=%s AND user_id=%s", (tenant_id, user_id))
        pref_row = cur.fetchone()
        prefs = {"categories": pref_row["categories"], "version": pref_row["version"]} if pref_row else {"categories": {}, "version": 1}
        r.setex(cache_key, 120, json.dumps(prefs))

    cur.execute("SELECT * FROM user_dnd_schedule WHERE tenant_id=%s AND user_id=%s AND enabled=TRUE", (tenant_id, user_id))
    dnd = cur.fetchall()
    return user, prefs, dnd


def _emit_lifecycle_event(producer, event_type: str, tenant_id: str, campaign_id: str, notification_id: str, delivery_id: str, user_id: str, modality: str, priority: int, provider_id: str = "", error_code: str = ""):
    log_lifecycle(
        logger,
        "delivery_event_enqueued",
        notification_id,
        delivery_event=event_type,
        delivery_id=delivery_id,
        modality=modality,
        provider_id=provider_id,
        error_code=error_code or None,
    )
    producer.send(
        config.TOPIC_DELIVERY_EVENTS,
        key=delivery_id,
        value={
            "event_id": f"evt-{uuid.uuid4().hex[:12]}",
            "event_type": event_type,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "tenant_id": tenant_id,
            "campaign_id": campaign_id or "",
            "notification_id": notification_id,
            "tracking_id": notification_id,
            "delivery_id": delivery_id,
            "user_id": user_id,
            "modality": modality,
            "priority": priority,
            "provider_id": provider_id,
            "error_code": error_code,
        },
    )


def expansion_consumer_loop(producer):
    logger.info("Expansion & Preference Evaluator consumer started.")
    consumer = create_consumer([config.TOPIC_NOTIFICATION_CREATED], group_id="outbox-evaluator-group")
    r = get_redis()

    for msg in consumer:
        tracking_id = "unknown"
        try:
            event = msg.value
            event_id = event.get("id")
            data = event.get("data", {})
            tenant_id = data["tenant_id"]
            notification_id = data["notification_id"]
            tracking_id = data.get("tracking_id") or notification_id
            campaign_id = data.get("campaign_id", "")
            priority = int(data.get("priority", 1))
            category = data.get("category", "TRANSACTIONAL")
            recipients = data.get("recipients", [])
            allowed_modalities = data.get("allowed_modalities", ["EMAIL", "SMS", "IN_APP"])
            scheduled_at = datetime.fromisoformat(data["scheduled_at"].replace("Z", "+00:00"))
            expires_at = datetime.fromisoformat(data["expires_at"].replace("Z", "+00:00"))
            max_retries = int(data.get("max_retries", 3))
            retry_policy = data.get("retry_policy", {})
            content = data.get("content", {})
            now = datetime.now(timezone.utc)
            base_time = max(now, scheduled_at)
            log_lifecycle(
                logger,
                "notification_expansion_started",
                tracking_id,
                recipient_count=len(recipients),
                modality_count=len(allowed_modalities),
                event_id=event_id,
            )

            with get_db_conn(commit=True) as conn:
                with conn.cursor() as cur:
                    if event_id:
                        cur.execute(
                            "INSERT INTO processed_events (event_id, consumer_name) VALUES (%s, 'expansion-evaluator') ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                            (event_id,),
                        )
                        if not cur.fetchone():
                            log_lifecycle(
                                logger,
                                "notification_expansion_duplicate_ignored",
                                tracking_id,
                                event_id=event_id,
                            )
                            consumer.commit()
                            continue

                    cur.execute("UPDATE notifications SET status='PROCESSING' WHERE notification_id=%s", (notification_id,))

                    # Load template if specified
                    tmpl = None
                    if content.get("template_id"):
                        cur.execute("SELECT * FROM templates WHERE template_id=%s", (content["template_id"],))
                        tmpl = cur.fetchone()

                    # Load active providers by modality
                    cur.execute("SELECT * FROM channel_providers WHERE enabled=TRUE")
                    providers_by_mod = {p["modality"]: p["provider_id"] for p in cur.fetchall()}

                    for user_id in recipients:
                        user, prefs, dnd_schedules = _get_user_and_prefs(cur, r, tenant_id, user_id)
                        if not user:
                            log_lifecycle(
                                logger,
                                "recipient_skipped_unknown_user",
                                tracking_id,
                                level=logging.WARNING,
                                user_id=user_id,
                            )
                            continue

                        variables = {**(content.get("variables") or {}), "user_name": user["full_name"]}
                        subject = _render_template(content.get("subject") or (tmpl["subject_template"] if tmpl else "Notification"), variables)
                        body = _render_template(content.get("body") or (tmpl["body_template"] if tmpl else ""), variables)

                        cat_prefs = (prefs.get("categories") or {}).get(category, {})
                        pref_version = prefs.get("version", 1)

                        for modality in allowed_modalities:
                            # Deterministic UUIDv5 delivery_id (Section 16.3)
                            delivery_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{notification_id}:{user_id}:{modality}"))
                            provider_id = providers_by_mod.get(modality, "")

                            # Check user preference (SECURITY bypasses marketing-style opt-out only if not explicitly disabled, here we respect explicit false)
                            pref_enabled = cat_prefs.get(modality, True)
                            if not pref_enabled:
                                cur.execute(
                                    """
                                    INSERT INTO deliveries (
                                        delivery_id, notification_id, tenant_id, campaign_id, user_id,
                                        modality, provider_id, priority, status, max_retries, retry_policy,
                                        preference_version, subject, body, expires_at, last_error
                                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SUPPRESSED',%s,%s::jsonb,%s,%s,%s,%s,'USER_PREFERENCE_DISABLED')
                                    ON CONFLICT (delivery_id) DO NOTHING
                                    """,
                                    (delivery_id, notification_id, tenant_id, campaign_id or None, user_id, modality, provider_id, priority, max_retries, json.dumps(retry_policy), pref_version, subject, body, expires_at),
                                )
                                _emit_lifecycle_event(producer, "DeliverySuppressed", tenant_id, campaign_id, notification_id, delivery_id, user_id, modality, priority, provider_id, "USER_PREFERENCE_DISABLED")
                                continue

                            # Contact check
                            contact = user["email"] if modality == "EMAIL" else (user["phone"] if modality == "SMS" else user_id)
                            if modality in ("EMAIL", "SMS") and not contact:
                                cur.execute(
                                    """
                                    INSERT INTO deliveries (
                                        delivery_id, notification_id, tenant_id, campaign_id, user_id,
                                        modality, provider_id, priority, status, max_retries, retry_policy,
                                        preference_version, subject, body, expires_at, last_error
                                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SUPPRESSED',%s,%s::jsonb,%s,%s,%s,%s,'CONTACT_UNAVAILABLE')
                                    ON CONFLICT (delivery_id) DO NOTHING
                                    """,
                                    (delivery_id, notification_id, tenant_id, campaign_id or None, user_id, modality, provider_id, priority, max_retries, json.dumps(retry_policy), pref_version, subject, body, expires_at),
                                )
                                _emit_lifecycle_event(producer, "DeliverySuppressed", tenant_id, campaign_id, notification_id, delivery_id, user_id, modality, priority, provider_id, "CONTACT_UNAVAILABLE")
                                continue

                            # DND check
                            dnd_active, eligible_time = evaluate_dnd(dnd_schedules, modality, category, base_time)
                            if eligible_time >= expires_at:
                                status = "EXPIRED"
                                err_reason = "EXPIRES_DURING_DND" if dnd_active else "ALREADY_EXPIRED"
                                cur.execute(
                                    """
                                    INSERT INTO deliveries (
                                        delivery_id, notification_id, tenant_id, campaign_id, user_id,
                                        modality, provider_id, priority, status, max_retries, retry_policy,
                                        preference_version, subject, body, recipient_contact, expires_at, last_error
                                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'EXPIRED',%s,%s::jsonb,%s,%s,%s,%s,%s,%s)
                                    ON CONFLICT (delivery_id) DO NOTHING
                                    """,
                                    (delivery_id, notification_id, tenant_id, campaign_id or None, user_id, modality, provider_id, priority, max_retries, json.dumps(retry_policy), pref_version, subject, body, contact, expires_at, err_reason),
                                )
                                _emit_lifecycle_event(producer, "DeliveryExpired", tenant_id, campaign_id, notification_id, delivery_id, user_id, modality, priority, provider_id, err_reason)
                                continue

                            # Schedule eligible delivery
                            cur.execute(
                                """
                                INSERT INTO deliveries (
                                    delivery_id, notification_id, tenant_id, campaign_id, user_id,
                                    modality, provider_id, priority, status, max_retries, retry_policy,
                                    preference_version, subject, body, recipient_contact, next_attempt_at, expires_at
                                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'SCHEDULED',%s,%s::jsonb,%s,%s,%s,%s,%s,%s)
                                ON CONFLICT (delivery_id) DO NOTHING
                                """,
                                (delivery_id, notification_id, tenant_id, campaign_id or None, user_id, modality, provider_id, priority, max_retries, json.dumps(retry_policy), pref_version, subject, body, contact, eligible_time, expires_at),
                            )
                            _emit_lifecycle_event(producer, "DeliveryCreated", tenant_id, campaign_id, notification_id, delivery_id, user_id, modality, priority, provider_id)
                            r.zadd(f"sched:P{priority}", {delivery_id: eligible_time.timestamp()})

            producer.flush()
            consumer.commit()
            log_lifecycle(
                logger,
                "notification_expansion_completed",
                tracking_id,
                recipient_count=len(recipients),
                event_id=event_id,
            )
        except Exception as exc:
            log_lifecycle(
                logger,
                "notification_expansion_failed",
                tracking_id,
                level=logging.ERROR,
                error=str(exc),
            )
            logger.error("Error expanding notification: %s", exc, exc_info=True)
            time.sleep(1)


def main():
    init_pg_pool()
    ensure_topics()
    producer = create_producer()

    t1 = threading.Thread(target=outbox_relay_loop, args=(producer,), daemon=True)
    t1.start()
    expansion_consumer_loop(producer)


if __name__ == "__main__":
    main()
