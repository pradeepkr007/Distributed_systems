import logging
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from shared import config
from shared.db import get_db_conn, init_pg_pool
from shared.lifecycle import log_lifecycle

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
RECEIVER_MODE = os.getenv("RECEIVER_MODE", "EMAIL").upper()
PORT = int(os.getenv("PORT", "8091"))
logger = logging.getLogger(f"receiver-{RECEIVER_MODE.lower()}")

app = FastAPI(title=f"{RECEIVER_MODE} Receiver Container")

# In-memory store for Email/SMS provider simulation + idempotency dedup
MESSAGES: list[dict] = []
IDEM_MAP: dict[str, str] = {}
SIM_CONFIG = {
    "fail_mode": "NONE",  # NONE | HTTP_503 | HTTP_429 | TIMEOUT
    "auto_webhook": True,
}


@app.on_event("startup")
def startup():
    if RECEIVER_MODE == "IN_APP":
        init_pg_pool()
    logger.info("%s receiver started on port %s", RECEIVER_MODE, PORT)


class IncomingDelivery(BaseModel):
    delivery_id: str
    notification_id: str
    tracking_id: Optional[str] = None
    tenant_id: str
    user_id: str
    modality: str
    recipient: str
    subject: str
    body: str
    priority: int
    idempotency_key: str
    provider_id: str


def _send_webhook_async(provider_id: str, p_msg_id: str, delivery_id: str, recipient: str, event_type: str = "DELIVERED", error_code: str = "", tracking_id: Optional[str] = None):
    def _run():
        time.sleep(1.2)
        try:
            resp = httpx.post(
                f"{config.INGESTION_API_URL}/api/v1/webhooks/providers/{provider_id}/events",
                json={
                    "provider_message_id": p_msg_id,
                    "event_id": f"wh-{uuid.uuid4().hex[:12]}",
                    "event_type": event_type,
                    "event_time": datetime.now(timezone.utc).isoformat(),
                    "recipient": recipient,
                    "error_code": error_code,
                    "metadata": {"delivery_id": delivery_id, "tracking_id": tracking_id or "unknown"},
                },
                timeout=5.0,
            )
            log_lifecycle(
                logger,
                "provider_webhook_callback_sent" if resp.status_code < 400 else "provider_webhook_callback_rejected",
                tracking_id or "unknown",
                level=logging.INFO if resp.status_code < 400 else logging.WARNING,
                delivery_id=delivery_id,
                provider_id=provider_id,
                event_type=event_type,
                http_status=resp.status_code,
            )
        except Exception as exc:
            log_lifecycle(
                logger,
                "provider_webhook_callback_failed",
                tracking_id or "unknown",
                level=logging.ERROR,
                delivery_id=delivery_id,
                provider_id=provider_id,
                event_type=event_type,
                error=str(exc),
            )
            logger.warning("Webhook callback failed: %s", exc)

    threading.Thread(target=_run, daemon=True).start()


@app.get("/health")
def health():
    return {"status": "ok", "mode": RECEIVER_MODE}


@app.post("/api/send")
def receive_delivery(req: IncomingDelivery, response: Response):
    tracking_id = req.tracking_id or req.notification_id
    log_lifecycle(
        logger,
        "receiver_delivery_received",
        tracking_id,
        delivery_id=req.delivery_id,
        receiver_mode=RECEIVER_MODE,
        modality=req.modality,
        provider_id=req.provider_id,
    )
    if SIM_CONFIG["fail_mode"] == "HTTP_503":
        response.status_code = 503
        log_lifecycle(logger, "receiver_simulated_failure", tracking_id, level=logging.WARNING, delivery_id=req.delivery_id, http_status=503)
        return {"error": "SIMULATED_PROVIDER_UNAVAILABLE"}
    if SIM_CONFIG["fail_mode"] == "HTTP_429":
        response.status_code = 429
        log_lifecycle(logger, "receiver_simulated_failure", tracking_id, level=logging.WARNING, delivery_id=req.delivery_id, http_status=429)
        return {"error": "SIMULATED_RATE_LIMIT"}
    if SIM_CONFIG["fail_mode"] == "TIMEOUT":
        time.sleep(5.0)
        response.status_code = 504
        log_lifecycle(logger, "receiver_simulated_failure", tracking_id, level=logging.WARNING, delivery_id=req.delivery_id, http_status=504)
        return {"error": "SIMULATED_TIMEOUT"}

    if RECEIVER_MODE == "IN_APP":
        with get_db_conn(commit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO inapp_inbox (delivery_id, notification_id, tenant_id, user_id, title, body, priority, status, delivered_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,'DELIVERED',NOW())
                    ON CONFLICT (delivery_id) DO NOTHING
                    """,
                    (req.delivery_id, req.notification_id, req.tenant_id, req.user_id, req.subject, req.body, req.priority),
                )
        log_lifecycle(logger, "inapp_delivery_stored", tracking_id, delivery_id=req.delivery_id)
        return {"provider_message_id": f"inapp-{req.delivery_id[:10]}", "status": "DELIVERED"}

    # EMAIL or SMS provider simulation with idempotency key deduplication
    if req.idempotency_key in IDEM_MAP:
        log_lifecycle(
            logger,
            "receiver_delivery_deduplicated",
            tracking_id,
            delivery_id=req.delivery_id,
            provider_message_id=IDEM_MAP[req.idempotency_key],
        )
        return {"provider_message_id": IDEM_MAP[req.idempotency_key], "status": "ACCEPTED", "deduplicated": True}

    p_msg_id = f"{RECEIVER_MODE.lower()}-{uuid.uuid4().hex[:10]}"
    IDEM_MAP[req.idempotency_key] = p_msg_id
    record = {
        "provider_message_id": p_msg_id,
        "delivery_id": req.delivery_id,
        "notification_id": req.notification_id,
        "user_id": req.user_id,
        "recipient": req.recipient,
        "subject": req.subject,
        "body": req.body,
        "priority": f"P{req.priority}",
        "provider_id": req.provider_id,
        "received_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "webhook_status": "AUTO_SENT" if SIM_CONFIG["auto_webhook"] else "PENDING_MANUAL",
    }
    MESSAGES.insert(0, record)
    if len(MESSAGES) > 200:
        MESSAGES.pop()

    if SIM_CONFIG["auto_webhook"]:
        _send_webhook_async(req.provider_id, p_msg_id, req.delivery_id, req.recipient, "DELIVERED", tracking_id=tracking_id)

    log_lifecycle(
        logger,
        "receiver_delivery_accepted",
        tracking_id,
        delivery_id=req.delivery_id,
        provider_id=req.provider_id,
        provider_message_id=p_msg_id,
        webhook_mode="automatic" if SIM_CONFIG["auto_webhook"] else "manual",
    )
    return {"provider_message_id": p_msg_id, "status": "ACCEPTED"}


@app.post("/api/sim/config")
def update_sim_config(fail_mode: str = "NONE", auto_webhook: bool = True):
    SIM_CONFIG["fail_mode"] = fail_mode
    SIM_CONFIG["auto_webhook"] = auto_webhook
    return SIM_CONFIG


@app.get("/api/messages")
def list_messages(user_id: Optional[str] = None):
    if RECEIVER_MODE == "IN_APP":
        with get_db_conn() as conn:
            with conn.cursor() as cur:
                if user_id:
                    cur.execute("SELECT * FROM inapp_inbox WHERE user_id=%s ORDER BY created_at DESC LIMIT 100", (user_id,))
                else:
                    cur.execute("SELECT * FROM inapp_inbox ORDER BY created_at DESC LIMIT 100")
                return {"items": cur.fetchall(), "sim": SIM_CONFIG}
    items = [m for m in MESSAGES if not user_id or m["user_id"] == user_id]
    return {"items": items, "sim": SIM_CONFIG}


@app.post("/api/inapp/ack")
def ack_inapp(delivery_id: str, user_id: str, event_type: str = "READ"):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT notification_id FROM inapp_inbox WHERE delivery_id=%s", (delivery_id,))
            row = cur.fetchone()
    tracking_id = row["notification_id"] if row else "unknown"
    resp = httpx.post(
        f"{config.INGESTION_API_URL}/api/v1/deliveries/{delivery_id}/acknowledgements",
        json={
            "user_id": user_id,
            "device_id": "inapp-web-container",
            "event_type": event_type,
            "event_id": f"ack-{uuid.uuid4().hex[:10]}",
        },
        timeout=5.0,
    )
    if resp.status_code >= 400:
        log_lifecycle(
            logger,
            "inapp_acknowledgement_rejected",
            tracking_id,
            level=logging.WARNING,
            delivery_id=delivery_id,
            http_status=resp.status_code,
        )
        raise HTTPException(status_code=resp.status_code, detail=resp.text)
    log_lifecycle(
        logger,
        "inapp_acknowledgement_submitted",
        tracking_id,
        delivery_id=delivery_id,
        event_type=event_type,
    )
    return resp.json()


@app.post("/api/webhook/manual")
def trigger_manual_webhook(delivery_id: str, provider_id: str, p_msg_id: str, recipient: str, event_type: str = "DELIVERED"):
    matching_message = next((m for m in MESSAGES if m["delivery_id"] == delivery_id), None)
    tracking_id = matching_message["notification_id"] if matching_message else "unknown"
    _send_webhook_async(
        provider_id,
        p_msg_id,
        delivery_id,
        recipient,
        event_type,
        "SIMULATED_BOUNCE" if event_type == "FAILED" else "",
        tracking_id=tracking_id,
    )
    for m in MESSAGES:
        if m["delivery_id"] == delivery_id:
            m["webhook_status"] = f"MANUAL_{event_type}"
    log_lifecycle(
        logger,
        "manual_provider_webhook_triggered",
        tracking_id,
        delivery_id=delivery_id,
        provider_id=provider_id,
        event_type=event_type,
    )
    return {"status": "DISPATCHED"}


@app.get("/", response_class=HTMLResponse)
def index():
    title = f"{RECEIVER_MODE} Receiver Container"
    badge_color = "#2563eb" if RECEIVER_MODE == "EMAIL" else ("#7c3aed" if RECEIVER_MODE == "SMS" else "#059669")
    is_inapp = "true" if RECEIVER_MODE == "IN_APP" else "false"
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>{title}</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background:#0f172a; color:#e2e8f0; margin:0; padding:24px; }}
    .header {{ display:flex; justify-content:space-between; align-items:center; margin-bottom:20px; border-bottom:1px solid #334155; padding-bottom:16px; }}
    .badge {{ background:{badge_color}; color:white; padding:6px 12px; border-radius:999px; font-weight:600; font-size:13px; }}
    .controls {{ background:#1e293b; padding:16px; border-radius:10px; margin-bottom:20px; display:flex; gap:12px; align-items:center; flex-wrap:wrap; }}
    select, button {{ background:#334155; color:#f8fafc; border:1px solid #475569; padding:8px 12px; border-radius:6px; cursor:pointer; font-size:13px; }}
    button:hover {{ background:#475569; }}
    button.primary {{ background:{badge_color}; border-color:{badge_color}; }}
    .card {{ background:#1e293b; border:1px solid #334155; border-radius:10px; padding:16px; margin-bottom:12px; }}
    .meta {{ font-size:12px; color:#94a3b8; margin-bottom:6px; display:flex; gap:14px; flex-wrap:wrap; }}
    .subj {{ font-weight:600; font-size:15px; color:#f8fafc; margin-bottom:6px; }}
    .body {{ font-size:14px; color:#cbd5e1; }}
  </style>
</head>
<body>
  <div class="header">
    <div>
      <h2 style="margin:0;">{title}</h2>
      <div style="font-size:13px; color:#94a3b8; margin-top:4px;">Simulated {RECEIVER_MODE} endpoint &amp; user inbox</div>
    </div>
    <span class="badge">{RECEIVER_MODE}</span>
  </div>

  <div class="controls">
    <label>Filter User:
      <select id="userFilter" onchange="loadMessages()">
        <option value="">All Users</option>
        <option value="user-5001">user-5001 (Aarav)</option>
        <option value="user-5002">user-5002 (Maya)</option>
        <option value="user-5003">user-5003 (Liam)</option>
        <option value="user-5004">user-5004 (Sofia)</option>
        <option value="user-5005">user-5005 (Kenji)</option>
        <option value="user-5006">user-5006 (Priya)</option>
        <option value="user-5007">user-5007 (Noah)</option>
        <option value="user-5008">user-5008 (Elena)</option>
      </select>
    </label>
    <span id="simControls" style="display:flex; gap:10px; align-items:center;">
      <label>Failure Mode:
        <select id="failMode">
          <option value="NONE">Healthy (200 OK)</option>
          <option value="HTTP_503">Simulate Outage (503)</option>
          <option value="HTTP_429">Simulate Rate Limit (429)</option>
          <option value="TIMEOUT">Simulate Timeout (5s / 504)</option>
        </select>
      </label>
      <label><input type="checkbox" id="autoWebhook" checked /> Auto-send Delivery Webhook</label>
      <button class="primary" onclick="saveSim()">Apply Provider Sim</button>
    </span>
    <button onclick="loadMessages()">Refresh</button>
  </div>

  <div id="list"></div>

  <script>
    const IS_INAPP = {is_inapp};
    if (IS_INAPP) document.getElementById('simControls').style.display = 'none';

    async function saveSim() {{
      const fm = document.getElementById('failMode').value;
      const aw = document.getElementById('autoWebhook').checked;
      await fetch(`/api/sim/config?fail_mode=${{fm}}&auto_webhook=${{aw}}`, {{ method: 'POST' }});
      alert('Provider simulation updated: ' + fm);
    }}

    async function ackInApp(deliveryId, userId, evtType) {{
      await fetch(`/api/inapp/ack?delivery_id=${{deliveryId}}&user_id=${{userId}}&event_type=${{evtType}}`, {{ method: 'POST' }});
      loadMessages();
    }}

    async function sendWebhook(deliveryId, providerId, pMsgId, recipient, evtType) {{
      await fetch(`/api/webhook/manual?delivery_id=${{deliveryId}}&provider_id=${{providerId}}&p_msg_id=${{pMsgId}}&recipient=${{encodeURIComponent(recipient)}}&event_type=${{evtType}}`, {{ method: 'POST' }});
      loadMessages();
    }}

    async function loadMessages() {{
      const u = document.getElementById('userFilter').value;
      const res = await fetch('/api/messages' + (u ? '?user_id=' + u : ''));
      const data = await res.json();
      const el = document.getElementById('list');
      if (!data.items.length) {{
        el.innerHTML = '<div class="card">No messages received yet. Send a notification from the Admin Portal (port 8080).</div>';
        return;
      }}
      el.innerHTML = data.items.map(m => `
        <div class="card">
          <div class="meta">
            <span><strong>User:</strong> ${{m.user_id}}</span>
            <span><strong>Delivery:</strong> ${{m.delivery_id}}</span>
            <span><strong>Priority:</strong> ${{m.priority}}</span>
            ${{IS_INAPP
              ? `<span><strong>Status:</strong> ${{m.status}}</span><span><strong>Created:</strong> ${{m.created_at}}</span>`
              : `<span><strong>To:</strong> ${{m.recipient}}</span><span><strong>Webhook:</strong> ${{m.webhook_status}}</span><span><strong>At:</strong> ${{m.received_at}}</span>`
            }}
          </div>
          <div class="subj">${{m.title || m.subject}}</div>
          <div class="body">${{m.body}}</div>
          <div style="margin-top:10px; display:flex; gap:8px;">
            ${{IS_INAPP && m.status !== 'READ'
              ? `<button class="primary" onclick="ackInApp('${{m.delivery_id}}','${{m.user_id}}','READ')">Mark READ</button>`
              : ''}}
            ${{!IS_INAPP
              ? `<button onclick="sendWebhook('${{m.delivery_id}}','${{m.provider_id}}','${{m.provider_message_id}}','${{m.recipient}}','DELIVERED')">Send DELIVERED Webhook</button>
                 <button onclick="sendWebhook('${{m.delivery_id}}','${{m.provider_id}}','${{m.provider_message_id}}','${{m.recipient}}','FAILED')">Send BOUNCE/FAIL Webhook</button>`
              : ''}}
          </div>
        </div>
      `).join('');
    }}

    loadMessages();
    setInterval(loadMessages, 3000);
  </script>
</body>
</html>"""
