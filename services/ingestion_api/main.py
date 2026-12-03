import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from shared import config
from shared.db import get_db_conn, get_redis, init_pg_pool
from shared.kafka_client import create_producer, ensure_topics
from shared.lifecycle import log_lifecycle

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("ingestion-api")

app = FastAPI(title="Notification Ingestion & Control Plane API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

producer = None


@app.middleware("http")
async def log_api_requests(request: Request, call_next):
    started_at = time.perf_counter()
    body = await request.body()

    async def receive_replayed_request():
        return {"type": "http.request", "body": body, "more_body": False}

    request._receive = receive_replayed_request
    request_body = body.decode("utf-8", errors="replace") if body else ""

    try:
        response = await call_next(request)
    except Exception:
        duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
        logger.exception(
            "API request failed method=%s path=%s client=%s duration_ms=%s request_body=%s",
            request.method,
            request.url.path,
            request.client.host if request.client else "unknown",
            duration_ms,
            request_body,
        )
        raise

    duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
    if request_body:
        log_method = logger.warning if response.status_code >= 400 else logger.info
        log_method(
            "API request method=%s path=%s status=%s client=%s duration_ms=%s request_body=%s",
            request.method,
            request.url.path,
            response.status_code,
            request.client.host if request.client else "unknown",
            duration_ms,
            request_body,
        )
    return response


@app.on_event("startup")
def startup():
    global producer
    init_pg_pool()
    ensure_topics()
    producer = create_producer()
    logger.info("Ingestion API ready.")


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_dt(val: Optional[str], default: datetime) -> datetime:
    if not val:
        return default
    return datetime.fromisoformat(val.replace("Z", "+00:00"))


class RecipientRef(BaseModel):
    user_id: str


class ContentSpec(BaseModel):
    template_id: Optional[str] = "order-confirmation-v2"
    template_version: Optional[int] = 1
    subject: Optional[str] = None
    body: Optional[str] = None
    variables: dict[str, Any] = Field(default_factory=dict)


class RetryPolicySpec(BaseModel):
    max_attempts: int = 3
    initial_delay_seconds: int = 5
    multiplier: int = 2
    max_delay_seconds: int = 60
    jitter_percentage: int = 20


class CreateNotificationRequest(BaseModel):
    tenant_id: str = "tenant-101"
    idempotency_key: Optional[str] = None
    notification_type: str = "TRANSACTIONAL"
    category: str = "ORDER_UPDATE"
    priority: str = "P1"
    recipients: list[RecipientRef]
    content: ContentSpec
    allowed_modalities: list[str] = Field(default_factory=lambda: ["EMAIL", "SMS", "IN_APP"])
    scheduled_at: Optional[str] = None
    expires_at: Optional[str] = None
    retry_policy: RetryPolicySpec = Field(default_factory=RetryPolicySpec)


class CreateCampaignRequest(BaseModel):
    tenant_id: str = "tenant-101"
    campaign_name: str
    priority: str = "P3"
    category: str = "MARKETING"
    audience: dict[str, Any] = Field(default_factory=lambda: {"type": "SEGMENT", "segment_id": "active-customers"})
    content: ContentSpec
    allowed_modalities: list[str] = Field(default_factory=lambda: ["EMAIL", "IN_APP"])
    scheduled_at: Optional[str] = None
    expires_at: Optional[str] = None
    retry_policy: RetryPolicySpec = Field(default_factory=RetryPolicySpec)
    throttling: dict[str, Any] = Field(default_factory=lambda: {"max_deliveries_per_second": 1000})
    auto_launch: bool = True


class UpdatePreferencesRequest(BaseModel):
    version: int
    categories: dict[str, dict[str, bool]]


class DndScheduleItem(BaseModel):
    days: list[str]
    start_time: str
    end_time: str
    modalities: list[str] = Field(default_factory=lambda: ["EMAIL", "SMS", "IN_APP"])


class UpdateDndRequest(BaseModel):
    timezone: str = "UTC"
    enabled: bool = True
    schedules: list[DndScheduleItem]


class CreateUserRequest(BaseModel):
    user_id: str
    tenant_id: str = "tenant-101"
    full_name: str
    email: Optional[str] = None
    phone: Optional[str] = None
    timezone: str = "UTC"
    segment: str = "active-customers"


class DeliveryAckRequest(BaseModel):
    user_id: str
    device_id: str = "web-browser"
    event_type: str  # DELIVERED or READ
    event_id: str
    event_time: Optional[str] = None


class BulkReadRequest(BaseModel):
    device_id: str = "web-browser"
    notification_ids: list[str]
    read_at: Optional[str] = None


class ProviderWebhookRequest(BaseModel):
    provider_message_id: str
    event_id: str
    event_type: str  # DELIVERED or FAILED
    event_time: Optional[str] = None
    recipient: Optional[str] = None
    error_code: Optional[str] = None
    metadata: dict[str, Any] = Field(default_factory=dict)


@app.get("/health")
def health():
    return {"status": "ok", "service": "ingestion-api"}


def _insert_notification_and_outbox(req: CreateNotificationRequest, recipient_type: str):
    now = _utc_now()
    notif_id = f"notif-{uuid.uuid4().hex[:12]}"
    idem_key = req.idempotency_key or f"auto-{uuid.uuid4().hex[:12]}"
    priority_num = config.PRIORITY_MAP.get(req.priority.upper(), 1)
    scheduled_at = _parse_dt(req.scheduled_at, now)
    expires_at = _parse_dt(req.expires_at, now + timedelta(hours=2))
    recipient_ids = [r.user_id for r in req.recipients]

    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT notification_id, status, created_at FROM notifications WHERE tenant_id=%s AND idempotency_key=%s",
                (req.tenant_id, idem_key),
            )
            existing = cur.fetchone()
            if existing:
                log_lifecycle(
                    logger,
                    "notification_idempotent_replay",
                    existing["notification_id"],
                    tenant_id=req.tenant_id,
                    idempotency_key=idem_key,
                )
                logger.info(
                    "Notification idempotent replay tenant_id=%s idempotency_key=%s notification_id=%s",
                    req.tenant_id,
                    idem_key,
                    existing["notification_id"],
                )
                return {
                    "notification_id": existing["notification_id"],
                    "tracking_id": existing["notification_id"],
                    "status": existing["status"],
                    "created_at": existing["created_at"].isoformat(),
                    "status_url": f"/api/v1/notifications/{existing['notification_id']}",
                    "idempotent_replay": True,
                }

            log_lifecycle(
                logger,
                "notification_creation_started",
                notif_id,
                tenant_id=req.tenant_id,
                recipient_type=recipient_type,
                recipient_count=len(recipient_ids),
            )
            cur.execute(
                """
                INSERT INTO notifications (
                    notification_id, tenant_id, idempotency_key, notification_type, category,
                    priority, template_id, template_version, payload, recipient_type,
                    recipients, allowed_modalities, created_at, scheduled_at, expires_at,
                    max_retries, retry_policy, status
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s::jsonb,%s::jsonb,%s,%s,%s,%s,%s::jsonb,'ACCEPTED')
                """,
                (
                    notif_id,
                    req.tenant_id,
                    idem_key,
                    req.notification_type,
                    req.category,
                    priority_num,
                    req.content.template_id,
                    req.content.template_version or 1,
                    json.dumps(req.content.model_dump()),
                    recipient_type,
                    json.dumps(recipient_ids),
                    json.dumps(req.allowed_modalities),
                    now,
                    scheduled_at,
                    expires_at,
                    req.retry_policy.max_attempts,
                    json.dumps(req.retry_policy.model_dump()),
                ),
            )

            outbox_payload = {
                "specversion": "1.0",
                "id": f"evt-{uuid.uuid4().hex[:12]}",
                "source": "notification-ingestion",
                "type": "notification.created.v1",
                "subject": f"notification/{notif_id}",
                "time": now.isoformat(),
                "data": {
                    "tenant_id": req.tenant_id,
                    "notification_id": notif_id,
                    "tracking_id": notif_id,
                    "campaign_id": "",
                    "priority": priority_num,
                    "category": req.category,
                    "recipient_type": recipient_type,
                    "recipients": recipient_ids,
                    "allowed_modalities": req.allowed_modalities,
                    "scheduled_at": scheduled_at.isoformat(),
                    "expires_at": expires_at.isoformat(),
                    "max_retries": req.retry_policy.max_attempts,
                    "retry_policy": req.retry_policy.model_dump(),
                    "content": req.content.model_dump(),
                },
            }

            cur.execute(
                """
                INSERT INTO outbox_events (
                    aggregate_type, aggregate_id, event_type, partition_key, payload, status
                ) VALUES ('NOTIFICATION', %s, 'notification.created.v1', %s, %s::jsonb, 'PENDING')
                """,
                (notif_id, notif_id, json.dumps(outbox_payload)),
            )

    log_lifecycle(
        logger,
        "notification_accepted_outbox_persisted",
        notif_id,
        tenant_id=req.tenant_id,
        recipient_type=recipient_type,
        recipient_count=len(recipient_ids),
        priority=req.priority,
    )
    return {
        "notification_id": notif_id,
        "tracking_id": notif_id,
        "status": "ACCEPTED",
        "recipient_count": len(recipient_ids),
        "created_at": now.isoformat(),
        "status_url": f"/api/v1/notifications/{notif_id}",
    }


@app.post("/api/v1/notifications", status_code=202)
def create_notification(req: CreateNotificationRequest):
    if not req.recipients:
        logger.warning("Notification rejected: no recipients tenant_id=%s", req.tenant_id)
        raise HTTPException(status_code=400, detail="At least one recipient is required")
    rtype = "INDIVIDUAL" if len(req.recipients) == 1 else "MULTICAST"
    return _insert_notification_and_outbox(req, rtype)


@app.post("/api/v1/notifications/multicast", status_code=202)
def create_multicast(req: CreateNotificationRequest):
    if not req.recipients:
        logger.warning("Multicast rejected: no recipients tenant_id=%s", req.tenant_id)
        raise HTTPException(status_code=400, detail="At least one recipient is required")
    logger.info("Multicast creation started tenant_id=%s recipient_count=%d", req.tenant_id, len(req.recipients))
    return _insert_notification_and_outbox(req, "MULTICAST")


@app.get("/api/v1/notifications")
def list_notifications(limit: int = 30):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT n.*,
                       n.notification_id AS tracking_id,
                       COALESCE(
                           NULLIF(n.payload->>'subject', ''),
                           (SELECT t.subject_template FROM templates t WHERE t.template_id=n.template_id),
                           'Notification'
                       ) AS subject,
                       COALESCE(COUNT(d.delivery_id), 0) AS delivery_jobs,
                       COALESCE(SUM(CASE WHEN d.status='DELIVERED' OR d.status='READ' THEN 1 ELSE 0 END), 0) AS delivered,
                       COALESCE(SUM(CASE WHEN d.status='READ' THEN 1 ELSE 0 END), 0) AS read_count,
                       COALESCE(SUM(CASE WHEN d.status='FAILED' THEN 1 ELSE 0 END), 0) AS failed,
                       COALESCE(SUM(CASE WHEN d.status='EXPIRED' THEN 1 ELSE 0 END), 0) AS expired,
                       COALESCE(SUM(CASE WHEN d.status='SUPPRESSED' THEN 1 ELSE 0 END), 0) AS suppressed
                FROM notifications n
                LEFT JOIN deliveries d ON n.notification_id = d.notification_id
                GROUP BY n.notification_id
                ORDER BY n.created_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            items = cur.fetchall()
            logger.debug("Listed notifications limit=%d result_count=%d", limit, len(items))
            return {"items": items}


@app.get("/api/v1/notifications/{notification_id}")
def get_notification_status(notification_id: str):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM notifications WHERE notification_id=%s", (notification_id,))
            notif = cur.fetchone()
            if not notif:
                logger.warning("Notification not found notification_id=%s", notification_id)
                raise HTTPException(status_code=404, detail="Notification not found")

            cur.execute(
                """
                SELECT
                    COUNT(*) AS delivery_jobs,
                    COALESCE(SUM(CASE WHEN status IN ('DELIVERED','READ') THEN 1 ELSE 0 END), 0) AS delivered,
                    COALESCE(SUM(CASE WHEN status = 'READ' THEN 1 ELSE 0 END), 0) AS read_count,
                    COALESCE(SUM(CASE WHEN status IN ('PENDING','SCHEDULED','QUEUED','IN_PROGRESS','RETRY_WAIT','PROVIDER_ACCEPTED') THEN 1 ELSE 0 END), 0) AS pending,
                    COALESCE(SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 0) AS failed,
                    COALESCE(SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END), 0) AS expired,
                    COALESCE(SUM(CASE WHEN status = 'SUPPRESSED' THEN 1 ELSE 0 END), 0) AS suppressed
                FROM deliveries WHERE notification_id=%s
                """,
                (notification_id,),
            )
            counts = cur.fetchone()
            logger.debug("Notification status queried notification_id=%s status=%s", notification_id, notif["status"])
            return {
                "notification_id": notification_id,
                "tracking_id": notification_id,
                "status": notif["status"],
                "priority": config.PRIORITY_REVERSE.get(notif["priority"], "P1"),
                "category": notif["category"],
                "created_at": notif["created_at"],
                "expires_at": notif["expires_at"],
                "counts": counts,
            }


@app.get("/api/v1/notifications/{notification_id}/deliveries")
def get_notification_deliveries(
    notification_id: str,
    status: Optional[str] = None,
    modality: Optional[str] = None,
    page_size: int = Query(50, le=200),
    cursor: Optional[str] = None,
):
    clauses = ["notification_id = %s"]
    params: list[Any] = [notification_id]
    if status:
        clauses.append("status = %s")
        params.append(status)
    if modality:
        clauses.append("modality = %s")
        params.append(modality)
    if cursor:
        clauses.append("delivery_id > %s")
        params.append(cursor)
    params.append(page_size)

    sql = f"""
        SELECT delivery_id, user_id, modality, status, attempt_count, last_error, provider_message_id, delivered_at, read_at
        FROM deliveries
        WHERE {' AND '.join(clauses)}
        ORDER BY delivery_id ASC
        LIMIT %s
    """
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            items = cur.fetchall()
            next_cursor = items[-1]["delivery_id"] if len(items) == page_size else None
            logger.debug(
                "Notification deliveries queried notification_id=%s status=%s modality=%s result_count=%d",
                notification_id,
                status,
                modality,
                len(items),
            )
            return {
                "notification_id": notification_id,
                "tracking_id": notification_id,
                "items": items,
                "next_cursor": next_cursor,
            }


# --- Campaigns ---
@app.post("/api/v1/campaigns", status_code=202)
def create_campaign(req: CreateCampaignRequest):
    now = _utc_now()
    campaign_id = f"campaign-{uuid.uuid4().hex[:10]}"
    priority_num = config.PRIORITY_MAP.get(req.priority.upper(), 3)
    scheduled_at = _parse_dt(req.scheduled_at, now)
    expires_at = _parse_dt(req.expires_at, now + timedelta(hours=24))
    initial_status = "RUNNING" if req.auto_launch else "CREATED"

    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO campaigns (
                    campaign_id, tenant_id, campaign_name, priority, category, template_id,
                    variables, allowed_modalities, audience, status, scheduled_at, expires_at,
                    retry_policy, throttling
                ) VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb,%s,%s,%s,%s::jsonb,%s::jsonb)
                """,
                (
                    campaign_id,
                    req.tenant_id,
                    req.campaign_name,
                    priority_num,
                    req.category,
                    req.content.template_id,
                    json.dumps(req.content.model_dump()),
                    json.dumps(req.allowed_modalities),
                    json.dumps(req.audience),
                    initial_status,
                    scheduled_at,
                    expires_at,
                    json.dumps(req.retry_policy.model_dump()),
                    json.dumps(req.throttling),
                ),
            )
            tracking_id = None
            if req.auto_launch:
                tracking_id = _enqueue_campaign_outbox(cur, campaign_id, req.tenant_id, priority_num, req.category, req.allowed_modalities, req.audience, req.content.model_dump(), scheduled_at, expires_at, req.retry_policy.model_dump(), now)

    if tracking_id:
        log_lifecycle(
            logger,
            "campaign_notification_accepted",
            tracking_id,
            tenant_id=req.tenant_id,
            campaign_id=campaign_id,
            status=initial_status,
        )
    logger.info(
        "Campaign created tenant_id=%s campaign_id=%s status=%s auto_launch=%s",
        req.tenant_id,
        campaign_id,
        initial_status,
        req.auto_launch,
    )
    return {
        "campaign_id": campaign_id,
        "tracking_id": tracking_id,
        "notification_id": tracking_id,
        "status": initial_status,
        "status_url": f"/api/v1/campaigns/{campaign_id}",
    }


def _enqueue_campaign_outbox(cur, campaign_id, tenant_id, priority_num, category, allowed_modalities, audience, content, scheduled_at, expires_at, retry_policy, now):
    notif_id = f"notif-{uuid.uuid4().hex[:12]}"
    # Resolve audience segment from users table
    seg = audience.get("segment_id")
    if audience.get("type") == "USER_IDS" and audience.get("user_ids"):
        recipient_ids = audience["user_ids"]
    elif seg and seg != "ALL":
        cur.execute("SELECT user_id FROM users WHERE tenant_id=%s AND segment=%s", (tenant_id, seg))
        recipient_ids = [r["user_id"] for r in cur.fetchall()]
    else:
        cur.execute("SELECT user_id FROM users WHERE tenant_id=%s", (tenant_id,))
        recipient_ids = [r["user_id"] for r in cur.fetchall()]

    cur.execute(
        """
        INSERT INTO notifications (
            notification_id, tenant_id, campaign_id, idempotency_key, notification_type, category,
            priority, template_id, payload, recipient_type, recipients, allowed_modalities,
            created_at, scheduled_at, expires_at, max_retries, retry_policy, status
        ) VALUES (%s,%s,%s,%s,'BULK',%s,%s,%s,%s::jsonb,'BULK',%s::jsonb,%s::jsonb,%s,%s,%s,%s,%s::jsonb,'ACCEPTED')
        """,
        (
            notif_id, tenant_id, campaign_id, f"camp-{campaign_id}", category,
            priority_num, content.get("template_id"), json.dumps(content),
            json.dumps(recipient_ids), json.dumps(allowed_modalities),
            now, scheduled_at, expires_at, retry_policy.get("max_attempts", 3), json.dumps(retry_policy)
        ),
    )

    outbox_payload = {
        "specversion": "1.0",
        "id": f"evt-{uuid.uuid4().hex[:12]}",
        "source": "campaign-orchestrator",
        "type": "notification.created.v1",
        "subject": f"campaign/{campaign_id}",
        "time": now.isoformat(),
        "data": {
            "tenant_id": tenant_id,
            "notification_id": notif_id,
            "tracking_id": notif_id,
            "campaign_id": campaign_id,
            "priority": priority_num,
            "category": category,
            "recipient_type": "BULK",
            "recipients": recipient_ids,
            "allowed_modalities": allowed_modalities,
            "scheduled_at": scheduled_at.isoformat(),
            "expires_at": expires_at.isoformat(),
            "max_retries": retry_policy.get("max_attempts", 3),
            "retry_policy": retry_policy,
            "content": content,
        },
    }
    cur.execute(
        """
        INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, partition_key, payload, status)
        VALUES ('CAMPAIGN', %s, 'notification.created.v1', %s, %s::jsonb, 'PENDING')
        """,
        (campaign_id, campaign_id, json.dumps(outbox_payload)),
    )
    return notif_id


@app.get("/api/v1/campaigns")
def list_campaigns():
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM campaigns ORDER BY created_at DESC LIMIT 30")
            items = cur.fetchall()
            logger.debug("Listed campaigns result_count=%d", len(items))
            return {"items": items}


def _log_campaign_transition(cur, campaign_id: str, status: str):
    cur.execute(
        "SELECT notification_id FROM notifications WHERE campaign_id=%s ORDER BY created_at DESC LIMIT 1",
        (campaign_id,),
    )
    row = cur.fetchone()
    if row:
        log_lifecycle(
            logger,
            "campaign_status_changed",
            row["notification_id"],
            campaign_id=campaign_id,
            status=status,
        )


@app.post("/api/v1/campaigns/{campaign_id}/pause")
def pause_campaign(campaign_id: str):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE campaigns SET status='PAUSED', updated_at=NOW() WHERE campaign_id=%s", (campaign_id,))
            _log_campaign_transition(cur, campaign_id, "PAUSED")
    logger.info("Campaign paused campaign_id=%s", campaign_id)
    return {"campaign_id": campaign_id, "status": "PAUSED"}


@app.post("/api/v1/campaigns/{campaign_id}/resume")
def resume_campaign(campaign_id: str):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE campaigns SET status='RUNNING', updated_at=NOW() WHERE campaign_id=%s", (campaign_id,))
            _log_campaign_transition(cur, campaign_id, "RUNNING")
    logger.info("Campaign resumed campaign_id=%s", campaign_id)
    return {"campaign_id": campaign_id, "status": "RUNNING"}


@app.post("/api/v1/campaigns/{campaign_id}/cancel")
def cancel_campaign(campaign_id: str):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE campaigns SET status='CANCELLED', updated_at=NOW() WHERE campaign_id=%s", (campaign_id,))
            _log_campaign_transition(cur, campaign_id, "CANCELLED")
    logger.info("Campaign cancelled campaign_id=%s", campaign_id)
    return {"campaign_id": campaign_id, "status": "CANCELLED"}


@app.get("/api/v1/campaigns/{campaign_id}/failures")
def get_campaign_failures(campaign_id: str):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT delivery_id, user_id, modality, status, last_error AS reason, attempt_count
                FROM deliveries
                WHERE campaign_id=%s AND status IN ('FAILED', 'EXPIRED')
                ORDER BY created_at DESC
                LIMIT 100
                """,
                (campaign_id,),
            )
            items = cur.fetchall()
            logger.debug("Campaign failures queried campaign_id=%s result_count=%d", campaign_id, len(items))
            return {"campaign_id": campaign_id, "total_failed": len(items), "items": items}


# --- Users, Preferences & DND ---
@app.get("/api/v1/users")
def list_users():
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT u.*, up.categories AS preferences, up.version AS pref_version
                FROM users u
                LEFT JOIN user_preferences up ON u.tenant_id = up.tenant_id AND u.user_id = up.user_id
                ORDER BY u.user_id ASC
                """
            )
            users = cur.fetchall()
            for u in users:
                cur.execute("SELECT * FROM user_dnd_schedule WHERE tenant_id=%s AND user_id=%s", (u["tenant_id"], u["user_id"]))
                u["dnd_schedules"] = cur.fetchall()
            logger.debug("Listed users tenant_scope result_count=%d", len(users))
            return {"items": users}


@app.post("/api/v1/users", status_code=201)
def create_user(req: CreateUserRequest):
    default_prefs = {
        "SECURITY": {"EMAIL": True, "SMS": True, "IN_APP": True},
        "TRANSACTIONAL": {"EMAIL": True, "SMS": True, "IN_APP": True},
        "ORDER_UPDATE": {"EMAIL": True, "SMS": True, "IN_APP": True},
        "MARKETING": {"EMAIL": True, "SMS": False, "IN_APP": True},
    }
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (user_id, tenant_id, full_name, email, phone, timezone, segment)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (user_id) DO UPDATE SET full_name=EXCLUDED.full_name, email=EXCLUDED.email, phone=EXCLUDED.phone, timezone=EXCLUDED.timezone
                """,
                (req.user_id, req.tenant_id, req.full_name, req.email, req.phone, req.timezone, req.segment),
            )
            cur.execute(
                """
                INSERT INTO user_preferences (tenant_id, user_id, categories, version)
                VALUES (%s,%s,%s::jsonb,1)
                ON CONFLICT (tenant_id, user_id) DO NOTHING
                """,
                (req.tenant_id, req.user_id, json.dumps(default_prefs)),
            )
    logger.info("User created or updated tenant_id=%s user_id=%s", req.tenant_id, req.user_id)
    return {"user_id": req.user_id, "status": "CREATED"}


@app.get("/api/v1/users/{user_id}/preferences")
def get_preferences(user_id: str, tenant_id: str = "tenant-101"):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM user_preferences WHERE tenant_id=%s AND user_id=%s", (tenant_id, user_id))
            row = cur.fetchone()
            if not row:
                logger.warning("Preferences not found tenant_id=%s user_id=%s", tenant_id, user_id)
                raise HTTPException(status_code=404, detail="Preferences not found")
            logger.debug("Preferences queried tenant_id=%s user_id=%s", tenant_id, user_id)
            return row


@app.put("/api/v1/users/{user_id}/preferences")
def update_preferences(user_id: str, req: UpdatePreferencesRequest, tenant_id: str = "tenant-101"):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE user_preferences
                SET categories = %s::jsonb, version = version + 1, updated_at = NOW()
                WHERE tenant_id = %s AND user_id = %s AND version = %s
                RETURNING version
                """,
                (json.dumps(req.categories), tenant_id, user_id, req.version),
            )
            row = cur.fetchone()
            if not row:
                logger.warning(
                    "Preference update conflict tenant_id=%s user_id=%s requested_version=%d",
                    tenant_id,
                    user_id,
                    req.version,
                )
                raise HTTPException(status_code=409, detail="Optimistic lock conflict: preference version mismatch")
    try:
        get_redis().delete(f"pref:{tenant_id}:{user_id}")
    except Exception as exc:
        logger.warning(
            "Preference cache invalidation failed tenant_id=%s user_id=%s error=%s",
            tenant_id,
            user_id,
            exc,
        )
    logger.info(
        "Preferences updated tenant_id=%s user_id=%s version=%d",
        tenant_id,
        user_id,
        row["version"],
    )
    return {"user_id": user_id, "version": row["version"], "status": "UPDATED"}


@app.get("/api/v1/users/{user_id}/dnd")
def get_dnd(user_id: str, tenant_id: str = "tenant-101"):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM user_dnd_schedule WHERE tenant_id=%s AND user_id=%s", (tenant_id, user_id))
            schedules = cur.fetchall()
            logger.debug("DND schedules queried tenant_id=%s user_id=%s result_count=%d", tenant_id, user_id, len(schedules))
            return {"user_id": user_id, "schedules": schedules}


@app.put("/api/v1/users/{user_id}/dnd")
def update_dnd(user_id: str, req: UpdateDndRequest, tenant_id: str = "tenant-101"):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM user_dnd_schedule WHERE tenant_id=%s AND user_id=%s", (tenant_id, user_id))
            for s in req.schedules:
                cur.execute(
                    """
                    INSERT INTO user_dnd_schedule (tenant_id, user_id, timezone, days_of_week, start_time, end_time, modalities, enabled)
                    VALUES (%s,%s,%s,%s::jsonb,%s,%s,%s::jsonb,%s)
                    """,
                    (tenant_id, user_id, req.timezone, json.dumps(s.days), s.start_time, s.end_time, json.dumps(s.modalities), req.enabled),
                )
    logger.info(
        "DND schedules updated tenant_id=%s user_id=%s enabled=%s schedule_count=%d",
        tenant_id,
        user_id,
        req.enabled,
        len(req.schedules),
    )
    return {"user_id": user_id, "status": "UPDATED"}


# --- Acknowledgements & Webhooks ---
@app.post("/api/v1/deliveries/{delivery_id}/acknowledgements")
def acknowledge_delivery(delivery_id: str, req: DeliveryAckRequest):
    now = _utc_now()
    event_type = req.event_type.upper()
    if event_type not in ("DELIVERED", "READ"):
        logger.warning(
            "Invalid delivery acknowledgement delivery_id=%s event_type=%s",
            delivery_id,
            req.event_type,
        )
        raise HTTPException(status_code=400, detail="event_type must be DELIVERED or READ")

    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO processed_events (event_id, consumer_name) VALUES (%s, 'ack-api') ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                (req.event_id,),
            )
            if not cur.fetchone():
                cur.execute("SELECT notification_id FROM deliveries WHERE delivery_id=%s", (delivery_id,))
                existing_delivery = cur.fetchone()
                log_lifecycle(
                    logger,
                    "acknowledgement_duplicate_ignored",
                    existing_delivery["notification_id"] if existing_delivery else "unknown",
                    delivery_id=delivery_id,
                    event_id=req.event_id,
                )
                logger.info(
                    "Duplicate acknowledgement ignored delivery_id=%s event_id=%s",
                    delivery_id,
                    req.event_id,
                )
                return {"delivery_id": delivery_id, "acknowledgement_status": "DUPLICATE_IGNORED"}

            cur.execute("SELECT * FROM deliveries WHERE delivery_id=%s", (delivery_id,))
            d = cur.fetchone()
            if not d:
                logger.warning("Delivery not found for acknowledgement delivery_id=%s", delivery_id)
                raise HTTPException(status_code=404, detail="Delivery not found")

            if event_type == "DELIVERED":
                cur.execute(
                    "UPDATE deliveries SET status='DELIVERED', delivered_at=COALESCE(delivered_at, %s), version=version+1 WHERE delivery_id=%s AND status NOT IN ('READ','FAILED','EXPIRED')",
                    (now, delivery_id),
                )
                cur.execute(
                    "UPDATE inapp_inbox SET status='DELIVERED', delivered_at=COALESCE(delivered_at, %s) WHERE delivery_id=%s",
                    (now, delivery_id),
                )
                kafka_evt = "DeliverySucceeded"
            else:
                cur.execute(
                    "UPDATE deliveries SET status='READ', delivered_at=COALESCE(delivered_at, %s), read_at=COALESCE(read_at, %s), version=version+1 WHERE delivery_id=%s",
                    (now, now, delivery_id),
                )
                cur.execute(
                    "UPDATE inapp_inbox SET status='READ', read_at=COALESCE(read_at, %s) WHERE delivery_id=%s",
                    (now, delivery_id),
                )
                kafka_evt = "NotificationRead"

            producer.send(
                config.TOPIC_DELIVERY_EVENTS,
                key=delivery_id,
                value={
                    "event_id": req.event_id,
                    "event_type": kafka_evt,
                    "event_time": now.isoformat(),
                    "tenant_id": d["tenant_id"],
                    "campaign_id": d["campaign_id"] or "",
                    "notification_id": d["notification_id"],
                    "tracking_id": d["notification_id"],
                    "delivery_id": delivery_id,
                    "user_id": d["user_id"],
                    "modality": d["modality"],
                    "priority": d["priority"],
                    "provider_id": d["provider_id"] or "inapp-provider-01",
                    "error_code": "",
                },
            )
            producer.flush()

    log_lifecycle(
        logger,
        "delivery_acknowledgement_recorded",
        d["notification_id"],
        delivery_id=delivery_id,
        event_type=event_type,
        event_id=req.event_id,
    )
    return {"delivery_id": delivery_id, "acknowledgement_status": "RECORDED"}


@app.post("/api/v1/users/{user_id}/notifications/read")
def bulk_read_notifications(user_id: str, req: BulkReadRequest):
    now = _utc_now()
    updated = 0
    lifecycle_updates = []
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            for nid in req.notification_ids:
                cur.execute(
                    "UPDATE deliveries SET status='READ', read_at=COALESCE(read_at, %s), version=version+1 WHERE user_id=%s AND notification_id=%s AND modality='IN_APP' AND status != 'READ' RETURNING delivery_id, tenant_id, campaign_id, priority, provider_id",
                    (now, user_id, nid),
                )
                rows = cur.fetchall()
                for r in rows:
                    updated += 1
                    lifecycle_updates.append((nid, r["delivery_id"]))
                    cur.execute("UPDATE inapp_inbox SET status='READ', read_at=COALESCE(read_at, %s) WHERE delivery_id=%s", (now, r["delivery_id"]))
                    producer.send(
                        config.TOPIC_DELIVERY_EVENTS,
                        key=r["delivery_id"],
                        value={
                            "event_id": f"read-{r['delivery_id']}",
                            "event_type": "NotificationRead",
                            "event_time": now.isoformat(),
                            "tenant_id": r["tenant_id"],
                            "campaign_id": r["campaign_id"] or "",
                            "notification_id": nid,
                            "tracking_id": nid,
                            "delivery_id": r["delivery_id"],
                            "user_id": user_id,
                            "modality": "IN_APP",
                            "priority": r["priority"],
                            "provider_id": r["provider_id"] or "inapp-provider-01",
                            "error_code": "",
                        },
                    )
            producer.flush()
    for tracking_id, read_delivery_id in lifecycle_updates:
        log_lifecycle(
            logger,
            "notification_read",
            tracking_id,
            delivery_id=read_delivery_id,
            source="bulk_acknowledgement",
        )
    logger.info("Bulk read recorded user_id=%s notification_count=%d updated_count=%d", user_id, len(req.notification_ids), updated)
    return {"updated_count": updated, "status": "RECORDED"}


@app.post("/api/v1/webhooks/providers/{provider_id}/events")
def provider_webhook(provider_id: str, req: ProviderWebhookRequest):
    now = _utc_now()
    delivery_id = req.metadata.get("delivery_id")
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO processed_events (event_id, consumer_name) VALUES (%s, 'webhook-api') ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                (req.event_id,),
            )
            if not cur.fetchone():
                log_lifecycle(
                    logger,
                    "provider_webhook_duplicate_ignored",
                    req.metadata.get("tracking_id", "unknown"),
                    provider_id=provider_id,
                    event_id=req.event_id,
                )
                logger.info("Duplicate provider webhook ignored provider_id=%s event_id=%s", provider_id, req.event_id)
                return {"status": "DUPLICATE_IGNORED"}

            if not delivery_id:
                cur.execute("SELECT delivery_id FROM deliveries WHERE provider_message_id=%s", (req.provider_message_id,))
                row = cur.fetchone()
                if row:
                    delivery_id = row["delivery_id"]

            if not delivery_id:
                logger.warning(
                    "Provider webhook delivery not found provider_id=%s provider_message_id=%s event_id=%s",
                    provider_id,
                    req.provider_message_id,
                    req.event_id,
                )
                raise HTTPException(status_code=404, detail="Delivery not found for webhook")

            cur.execute("SELECT * FROM deliveries WHERE delivery_id=%s", (delivery_id,))
            d = cur.fetchone()
            if not d:
                logger.warning("Provider webhook delivery not found delivery_id=%s", delivery_id)
                raise HTTPException(status_code=404, detail="Delivery not found")

            evt_upper = req.event_type.upper()
            if evt_upper == "DELIVERED":
                cur.execute(
                    "UPDATE deliveries SET status='DELIVERED', delivered_at=COALESCE(delivered_at,%s), version=version+1 WHERE delivery_id=%s AND status IN ('PROVIDER_ACCEPTED','IN_PROGRESS','QUEUED')",
                    (now, delivery_id),
                )
                kafka_evt = "DeliverySucceeded"
            else:
                cur.execute(
                    "UPDATE deliveries SET status='FAILED', last_error=%s, version=version+1 WHERE delivery_id=%s AND status NOT IN ('DELIVERED','READ')",
                    (req.error_code or "PROVIDER_BOUNCE", delivery_id),
                )
                kafka_evt = "DeliveryFailed"

            producer.send(
                config.TOPIC_DELIVERY_EVENTS,
                key=delivery_id,
                value={
                    "event_id": req.event_id,
                    "event_type": kafka_evt,
                    "event_time": now.isoformat(),
                    "tenant_id": d["tenant_id"],
                    "campaign_id": d["campaign_id"] or "",
                    "notification_id": d["notification_id"],
                    "tracking_id": d["notification_id"],
                    "delivery_id": delivery_id,
                    "user_id": d["user_id"],
                    "modality": d["modality"],
                    "priority": d["priority"],
                    "provider_id": provider_id,
                    "error_code": req.error_code or "",
                },
            )
            producer.flush()
    log_lifecycle(
        logger,
        "provider_webhook_processed",
        d["notification_id"],
        provider_id=provider_id,
        delivery_id=delivery_id,
        event_type=req.event_type,
        event_id=req.event_id,
    )
    return {"status": "ACCEPTED", "delivery_id": delivery_id}


# --- Templates & Providers ---
@app.get("/api/v1/templates")
def list_templates():
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM templates ORDER BY template_id ASC")
            items = cur.fetchall()
            logger.debug("Listed templates result_count=%d", len(items))
            return {"items": items}


@app.get("/api/v1/admin/providers")
def list_providers():
    r = get_redis()
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM channel_providers ORDER BY modality ASC")
            items = cur.fetchall()
            for p in items:
                p["circuit_state"] = r.get(f"cb:state:{p['provider_id']}") or "CLOSED"
            logger.debug("Listed providers result_count=%d", len(items))
            return {"items": items}


@app.put("/api/v1/admin/providers/{provider_id}/toggle")
def toggle_provider(provider_id: str, enabled: bool = True):
    with get_db_conn(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE channel_providers SET enabled=%s, updated_at=NOW() WHERE provider_id=%s", (enabled, provider_id))
    logger.info("Channel provider state changed provider_id=%s enabled=%s", provider_id, enabled)
    return {"provider_id": provider_id, "enabled": enabled}
