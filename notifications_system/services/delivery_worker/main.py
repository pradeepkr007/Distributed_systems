import logging
import os
import random
import socket
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from shared import config
from shared.adapters import DeliveryMessage, ModalityRouter
from shared.db import get_db_conn, get_redis, init_pg_pool
from shared.kafka_client import create_producer, ensure_topics
from shared.lifecycle import log_lifecycle

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("delivery-worker")

WORKER_ID = f"{socket.gethostname()}-{os.getpid()}"
WEIGHTED_SCHEDULE = ["P0"] * 10 + ["P1"] * 5 + ["P2"] * 3 + ["P3"] * 2
CB_FAILURE_THRESHOLD = 3
CB_COOLDOWN_SECONDS = 15

router = ModalityRouter()


def _emit_event(producer, event_type: str, d: dict, error_code: str = ""):
    tracking_id = d["notification_id"]
    log_lifecycle(
        logger,
        "delivery_event_enqueued",
        tracking_id,
        delivery_event=event_type,
        delivery_id=d["delivery_id"],
        modality=d["modality"],
        provider_id=d.get("provider_id") or None,
        attempt=d.get("attempt_count"),
        error_code=error_code or None,
    )
    producer.send(
        config.TOPIC_DELIVERY_EVENTS,
        key=d["delivery_id"],
        value={
            "event_id": f"evt-{uuid.uuid4().hex[:12]}",
            "event_type": event_type,
            "event_time": datetime.now(timezone.utc).isoformat(),
            "tenant_id": d["tenant_id"],
            "campaign_id": d.get("campaign_id") or "",
            "notification_id": d["notification_id"],
            "tracking_id": tracking_id,
            "delivery_id": d["delivery_id"],
            "user_id": d["user_id"],
            "modality": d["modality"],
            "priority": d["priority"],
            "provider_id": d.get("provider_id") or "",
            "error_code": error_code,
        },
    )


def _cb_allows(r, provider_id: str) -> bool:
    state = r.get(f"cb:state:{provider_id}") or "CLOSED"
    if state == "CLOSED":
        return True
    if state == "OPEN":
        opened_at = float(r.get(f"cb:opened_at:{provider_id}") or 0)
        if time.time() - opened_at >= CB_COOLDOWN_SECONDS:
            r.set(f"cb:state:{provider_id}", "HALF_OPEN")
            logger.info("Circuit breaker HALF_OPEN for %s", provider_id)
            return True
        return False
    return True  # HALF_OPEN allows probe


def _cb_record_success(r, provider_id: str):
    r.delete(f"cb:failures:{provider_id}")
    r.set(f"cb:state:{provider_id}", "CLOSED")


def _cb_record_failure(r, provider_id: str):
    fails = r.incr(f"cb:failures:{provider_id}")
    if fails >= CB_FAILURE_THRESHOLD:
        r.set(f"cb:state:{provider_id}", "OPEN")
        r.set(f"cb:opened_at:{provider_id}", str(time.time()))
        logger.warning("Circuit breaker OPENED for %s after %d failures", provider_id, fails)


def _update_parent_notification_status(cur, notification_id: str):
    cur.execute(
        """
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN status IN ('DELIVERED','READ','SUPPRESSED') THEN 1 ELSE 0 END) AS ok_done,
            SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed,
            SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END) AS expired,
            SUM(CASE WHEN status IN ('PENDING','SCHEDULED','QUEUED','IN_PROGRESS','RETRY_WAIT','PROVIDER_ACCEPTED') THEN 1 ELSE 0 END) AS active
        FROM deliveries WHERE notification_id=%s
        """,
        (notification_id,),
    )
    row = cur.fetchone()
    if not row or row["total"] == 0 or row["active"] > 0:
        return
    if row["failed"] == 0 and row["expired"] == 0:
        new_status = "COMPLETED"
    elif row["ok_done"] > 0:
        new_status = "PARTIALLY_COMPLETED"
    elif row["expired"] == row["total"]:
        new_status = "EXPIRED"
    else:
        new_status = "FAILED"
    cur.execute("UPDATE notifications SET status=%s WHERE notification_id=%s", (new_status, notification_id))
    log_lifecycle(logger, "notification_terminal_status", notification_id, status=new_status)


def _handle_retry_or_fail(cur, r, producer, d: dict, err_code: str, err_msg: str, retryable: bool, attempt_num: int):
    now = datetime.now(timezone.utc)
    policy = d.get("retry_policy") or {}
    max_attempts = int(policy.get("max_attempts") or d.get("max_retries") or 3)

    if retryable and attempt_num < max_attempts:
        d0 = int(policy.get("initial_delay_seconds", 5))
        mult = int(policy.get("multiplier", 2))
        dmax = int(policy.get("max_delay_seconds", 60))
        base_delay = min(dmax, d0 * (mult ** (attempt_num - 1)))
        jitter = random.uniform(0.8, 1.2)
        delay_sec = max(1.0, base_delay * jitter)
        next_at = now + timedelta(seconds=delay_sec)

        if next_at >= d["expires_at"]:
            cur.execute(
                "UPDATE deliveries SET status='EXPIRED', last_error=%s, version=version+1 WHERE delivery_id=%s",
                (f"EXPIRED_BEFORE_RETRY:{err_code}", d["delivery_id"]),
            )
            _emit_event(producer, "DeliveryExpired", d, err_code)
            _update_parent_notification_status(cur, d["notification_id"])
            return

        cur.execute(
            """
            UPDATE deliveries
            SET status='RETRY_WAIT', next_attempt_at=%s, last_error=%s, lease_owner=NULL, lease_expires_at=NULL, version=version+1
            WHERE delivery_id=%s
            """,
            (next_at, err_code, d["delivery_id"]),
        )
        r.zadd(f"sched:P{d['priority']}", {d["delivery_id"]: next_at.timestamp()})
        _emit_event(producer, "DeliveryRetryScheduled", d, err_code)
        logger.info("Scheduled retry #%d for %s in %.1fs (%s)", attempt_num + 1, d["delivery_id"], delay_sec, err_code)
    else:
        cur.execute(
            """
            UPDATE deliveries
            SET status='FAILED', last_error=%s, lease_owner=NULL, lease_expires_at=NULL, version=version+1
            WHERE delivery_id=%s
            """,
            (err_code, d["delivery_id"]),
        )
        _emit_event(producer, "DeliveryFailed", d, err_code)
        producer.send(
            config.TOPIC_DELIVERY_DLQ,
            key=d["delivery_id"],
            value={"delivery_id": d["delivery_id"], "notification_id": d["notification_id"], "tracking_id": d["notification_id"], "user_id": d["user_id"], "modality": d["modality"], "error_code": err_code, "error_message": err_msg},
        )
        log_lifecycle(
            logger,
            "delivery_published_to_dlq",
            d["notification_id"],
            delivery_id=d["delivery_id"],
            modality=d["modality"],
            error_code=err_code,
        )
        _update_parent_notification_status(cur, d["notification_id"])


def process_delivery(delivery_id: str, r, producer):
    now = datetime.now(timezone.utc)
    lease_until = now + timedelta(seconds=30)

    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE deliveries
                SET status='IN_PROGRESS', lease_owner=%s, lease_expires_at=%s, attempt_count=attempt_count+1, version=version+1
                WHERE delivery_id=%s AND status IN ('SCHEDULED','QUEUED','RETRY_WAIT')
                RETURNING *
                """,
                (WORKER_ID, lease_until, delivery_id),
            )
            d = cur.fetchone()
            if not d:
                return
            log_lifecycle(
                logger,
                "delivery_claimed",
                d["notification_id"],
                delivery_id=delivery_id,
                modality=d["modality"],
                attempt=d["attempt_count"],
                worker_id=WORKER_ID,
            )

            # 1. Check Expiry immediately before provider call
            if now >= d["expires_at"]:
                cur.execute("UPDATE deliveries SET status='EXPIRED', last_error='EXPIRED_IN_QUEUE', version=version+1 WHERE delivery_id=%s", (delivery_id,))
                _emit_event(producer, "DeliveryExpired", d, "EXPIRED_IN_QUEUE")
                _update_parent_notification_status(cur, d["notification_id"])
                producer.flush()
                return

            # 2. Check Campaign Cancellation / Pause
            if d.get("campaign_id"):
                cur.execute("SELECT status FROM campaigns WHERE campaign_id=%s", (d["campaign_id"],))
                camp = cur.fetchone()
                if camp and camp["status"] == "CANCELLED":
                    cur.execute("UPDATE deliveries SET status='SUPPRESSED', last_error='CAMPAIGN_CANCELLED', version=version+1 WHERE delivery_id=%s", (delivery_id,))
                    _emit_event(producer, "DeliverySuppressed", d, "CAMPAIGN_CANCELLED")
                    _update_parent_notification_status(cur, d["notification_id"])
                    producer.flush()
                    return
                if camp and camp["status"] == "PAUSED":
                    next_at = now + timedelta(seconds=5)
                    cur.execute("UPDATE deliveries SET status='SCHEDULED', attempt_count=attempt_count-1, next_attempt_at=%s, version=version+1 WHERE delivery_id=%s", (next_at, delivery_id))
                    r.zadd(f"sched:P{d['priority']}", {delivery_id: next_at.timestamp()})
                    log_lifecycle(
                        logger,
                        "delivery_deferred_campaign_paused",
                        d["notification_id"],
                        delivery_id=delivery_id,
                        campaign_id=d["campaign_id"],
                    )
                    return

            # 3. Revalidate user preferences (Section 27 Q2)
            cur.execute("SELECT notification_type, category FROM notifications WHERE notification_id=%s", (d["notification_id"],))
            notif = cur.fetchone()
            category = notif["category"] if notif else "TRANSACTIONAL"
            cur.execute("SELECT categories, version FROM user_preferences WHERE tenant_id=%s AND user_id=%s", (d["tenant_id"], d["user_id"]))
            pref_row = cur.fetchone()
            if pref_row and pref_row["version"] != d["preference_version"]:
                allowed_now = (pref_row["categories"] or {}).get(category, {}).get(d["modality"], True)
                if not allowed_now:
                    cur.execute("UPDATE deliveries SET status='SUPPRESSED', last_error='PREFERENCE_REVOKED', version=version+1 WHERE delivery_id=%s", (delivery_id,))
                    _emit_event(producer, "DeliverySuppressed", d, "PREFERENCE_REVOKED")
                    _update_parent_notification_status(cur, d["notification_id"])
                    producer.flush()
                    return

            # 4. Lookup provider endpoint
            cur.execute("SELECT * FROM channel_providers WHERE modality=%s AND enabled=TRUE LIMIT 1", (d["modality"],))
            prov = cur.fetchone()
            if not prov:
                _handle_retry_or_fail(cur, r, producer, d, "NO_ACTIVE_PROVIDER", "No enabled provider", True, d["attempt_count"])
                producer.flush()
                return

            provider_id = prov["provider_id"]
            if not _cb_allows(r, provider_id):
                # Circuit breaker is OPEN — reschedule without incrementing attempt_count
                next_at = now + timedelta(seconds=5)
                cur.execute(
                    "UPDATE deliveries SET status='RETRY_WAIT', attempt_count=attempt_count-1, next_attempt_at=%s, last_error='CIRCUIT_OPEN', version=version+1 WHERE delivery_id=%s",
                    (next_at, delivery_id),
                )
                r.zadd(f"sched:P{d['priority']}", {delivery_id: next_at.timestamp()})
                log_lifecycle(
                    logger,
                    "delivery_deferred_circuit_open",
                    d["notification_id"],
                    delivery_id=delivery_id,
                    provider_id=provider_id,
                )
                return

            attempt_num = d["attempt_count"]
            idem_key = f"{d['notification_id']}:{d['user_id']}:{d['modality']}"
            cur.execute(
                """
                INSERT INTO delivery_attempts (delivery_id, attempt_number, provider_id, started_at, status, idempotency_key)
                VALUES (%s,%s,%s,%s,'IN_PROGRESS',%s)
                ON CONFLICT (delivery_id, attempt_number) DO NOTHING
                """,
                (delivery_id, attempt_num, provider_id, now, idem_key),
            )
            _emit_event(producer, "DeliveryDispatched", d)

            # 5. Route via ModalityRouter
            msg = DeliveryMessage(
                delivery_id=delivery_id,
                notification_id=d["notification_id"],
                tenant_id=d["tenant_id"],
                user_id=d["user_id"],
                modality=d["modality"],
                recipient_contact=d.get("recipient_contact") or d["user_id"],
                subject=d.get("subject") or "Notification",
                body=d.get("body") or "",
                priority=d["priority"],
                idempotency_key=idem_key,
                provider_id=provider_id,
                endpoint=prov["endpoint"],
                timeout_ms=prov["timeout_ms"],
            )
            log_lifecycle(
                logger,
                "provider_dispatch_started",
                d["notification_id"],
                delivery_id=delivery_id,
                modality=d["modality"],
                provider_id=provider_id,
                attempt=attempt_num,
            )

            try:
                res = router.route(msg)
                if "permanent_error" in res:
                    err = res["permanent_error"]
                    log_lifecycle(
                        logger,
                        "provider_dispatch_rejected",
                        d["notification_id"],
                        level=logging.WARNING,
                        delivery_id=delivery_id,
                        provider_id=provider_id,
                        attempt=attempt_num,
                        error_code=err,
                    )
                    cur.execute(
                        "UPDATE delivery_attempts SET completed_at=NOW(), status='FAILED', provider_error_code=%s, error_message=%s WHERE delivery_id=%s AND attempt_number=%s",
                        (err, err, delivery_id, attempt_num),
                    )
                    _handle_retry_or_fail(cur, r, producer, d, err, err, False, attempt_num)
                else:
                    code = res["http_status"]
                    body = res.get("body", {})
                    log_lifecycle(
                        logger,
                        "provider_response_received",
                        d["notification_id"],
                        level=logging.INFO if 200 <= code < 400 else logging.WARNING,
                        delivery_id=delivery_id,
                        provider_id=provider_id,
                        attempt=attempt_num,
                        http_status=code,
                    )
                    if 200 <= code < 300:
                        _cb_record_success(r, provider_id)
                        p_msg_id = body.get("provider_message_id", f"pmsg-{uuid.uuid4().hex[:8]}")
                        new_status = "DELIVERED" if d["modality"] == "IN_APP" else "PROVIDER_ACCEPTED"
                        cur.execute(
                            "UPDATE delivery_attempts SET completed_at=NOW(), status='SUCCESS', provider_response_code=%s WHERE delivery_id=%s AND attempt_number=%s",
                            (str(code), delivery_id, attempt_num),
                        )
                        cur.execute(
                            """
                            UPDATE deliveries
                            SET status=%s, provider_id=%s, provider_message_id=%s,
                                delivered_at=CASE WHEN %s='DELIVERED' THEN NOW() ELSE delivered_at END,
                                lease_owner=NULL, lease_expires_at=NULL, version=version+1
                            WHERE delivery_id=%s
                            """,
                            (new_status, provider_id, p_msg_id, new_status, delivery_id),
                        )
                        _emit_event(producer, "DeliverySucceeded" if new_status == "DELIVERED" else "ProviderAccepted", d)
                        _update_parent_notification_status(cur, d["notification_id"])
                    elif code in (429, 500, 502, 503, 504):
                        _cb_record_failure(r, provider_id)
                        err_code = f"HTTP_{code}"
                        cur.execute(
                            "UPDATE delivery_attempts SET completed_at=NOW(), status='FAILED', provider_response_code=%s, provider_error_code=%s WHERE delivery_id=%s AND attempt_number=%s",
                            (str(code), err_code, delivery_id, attempt_num),
                        )
                        _handle_retry_or_fail(cur, r, producer, d, err_code, str(body), True, attempt_num)
                    else:
                        err_code = body.get("error", f"HTTP_{code}")
                        cur.execute(
                            "UPDATE delivery_attempts SET completed_at=NOW(), status='FAILED', provider_response_code=%s, provider_error_code=%s WHERE delivery_id=%s AND attempt_number=%s",
                            (str(code), err_code, delivery_id, attempt_num),
                        )
                        _handle_retry_or_fail(cur, r, producer, d, err_code, str(body), False, attempt_num)
            except Exception as exc:
                log_lifecycle(
                    logger,
                    "provider_dispatch_exception",
                    d["notification_id"],
                    level=logging.ERROR,
                    delivery_id=delivery_id,
                    provider_id=provider_id,
                    attempt=attempt_num,
                    error=str(exc),
                )
                _cb_record_failure(r, provider_id)
                cur.execute(
                    "UPDATE delivery_attempts SET completed_at=NOW(), status='FAILED', provider_error_code='PROVIDER_TIMEOUT', error_message=%s WHERE delivery_id=%s AND attempt_number=%s",
                    (str(exc), delivery_id, attempt_num),
                )
                _handle_retry_or_fail(cur, r, producer, d, "PROVIDER_TIMEOUT", str(exc), True, attempt_num)

            producer.flush()


def expiry_and_lease_sweeper(r, producer):
    logger.info("Expiry & Lease Recovery sweeper started.")
    while True:
        try:
            with get_db_conn(commit=True) as conn:
                with conn.cursor() as cur:
                    # Expire overdue jobs
                    cur.execute(
                        """
                        UPDATE deliveries
                        SET status='EXPIRED', last_error='TTL_EXPIRED', version=version+1
                        WHERE status IN ('PENDING','SCHEDULED','QUEUED','RETRY_WAIT') AND expires_at <= NOW()
                        RETURNING *
                        """
                    )
                    for d in cur.fetchall():
                        r.zrem(f"sched:P{d['priority']}", d["delivery_id"])
                        _emit_event(producer, "DeliveryExpired", d, "TTL_EXPIRED")
                        _update_parent_notification_status(cur, d["notification_id"])

                    # Reclaim crashed worker leases
                    cur.execute(
                        """
                        UPDATE deliveries
                        SET status='SCHEDULED', lease_owner=NULL, lease_expires_at=NULL, version=version+1
                        WHERE status='IN_PROGRESS' AND lease_expires_at <= NOW()
                        RETURNING delivery_id, notification_id, priority
                        """
                    )
                    for d in cur.fetchall():
                        r.zadd(f"sched:P{d['priority']}", {d["delivery_id"]: time.time()})
                        log_lifecycle(
                            logger,
                            "delivery_lease_recovered",
                            d["notification_id"],
                            delivery_id=d["delivery_id"],
                            priority=d["priority"],
                        )
                    producer.flush()
        except Exception as exc:
            logger.error("Sweeper error: %s", exc)
        time.sleep(5)


def scheduler_loop(r, producer):
    logger.info("Weighted Fair Priority Scheduler started (worker=%s).", WORKER_ID)
    idx = 0
    while True:
        found = False
        try:
            now_ts = time.time()
            # Probe weighted priority queues
            for _ in range(len(WEIGHTED_SCHEDULE)):
                prio = WEIGHTED_SCHEDULE[idx % len(WEIGHTED_SCHEDULE)]
                idx += 1
                zkey = f"sched:{prio}"
                due = r.zrangebyscore(zkey, "-inf", now_ts, start=0, num=1)
                if due:
                    delivery_id = due[0]
                    if r.zrem(zkey, delivery_id) > 0:
                        found = True
                        process_delivery(delivery_id, r, producer)
                        break
        except Exception as exc:
            logger.error("Scheduler loop error: %s", exc, exc_info=True)
        if not found:
            time.sleep(0.25)


def main():
    init_pg_pool()
    ensure_topics()
    producer = create_producer()
    r = get_redis()

    t = threading.Thread(target=expiry_and_lease_sweeper, args=(r, producer), daemon=True)
    t.start()
    scheduler_loop(r, producer)


if __name__ == "__main__":
    main()
