import logging
from datetime import datetime, timezone
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse

from shared.db import ch_query, get_db_conn, get_redis, init_pg_pool
from shared.lifecycle import ensure_lifecycle_log_table

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("monitoring-dashboard")

app = FastAPI(title="Notification Monitoring Dashboard")


@app.on_event("startup")
def startup():
    init_pg_pool()
    ensure_lifecycle_log_table()
    logger.info("Monitoring Dashboard started on port 8085")


@app.get("/health")
def health():
    return {"status": "ok", "service": "monitoring-dashboard"}


@app.get("/api/metrics")
def get_metrics():
    r = get_redis()
    queue_depths = {f"P{p}": r.zcard(f"sched:P{p}") for p in range(4)}

    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM notifications")
            total_notifs = cur.fetchone()["cnt"]

            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_jobs,
                    COALESCE(SUM(CASE WHEN status IN ('DELIVERED','READ') THEN 1 ELSE 0 END), 0) AS delivered,
                    COALESCE(SUM(CASE WHEN status = 'READ' THEN 1 ELSE 0 END), 0) AS read_count,
                    COALESCE(SUM(CASE WHEN status = 'PROVIDER_ACCEPTED' THEN 1 ELSE 0 END), 0) AS provider_accepted,
                    COALESCE(SUM(CASE WHEN status = 'RETRY_WAIT' THEN 1 ELSE 0 END), 0) AS retry_wait,
                    COALESCE(SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END), 0) AS failed,
                    COALESCE(SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END), 0) AS expired,
                    COALESCE(SUM(CASE WHEN status = 'SUPPRESSED' THEN 1 ELSE 0 END), 0) AS suppressed
                FROM deliveries
                """
            )
            op_summary = cur.fetchone()

            cur.execute("SELECT provider_id, modality, enabled FROM channel_providers ORDER BY modality")
            providers = cur.fetchall()
            for p in providers:
                p["circuit_state"] = r.get(f"cb:state:{p['provider_id']}") or "CLOSED"

            cur.execute(
                """
                SELECT delivery_id, notification_id, campaign_id, user_id, modality, status, attempt_count, last_error
                FROM deliveries
                WHERE status IN ('FAILED', 'EXPIRED', 'RETRY_WAIT')
                ORDER BY created_at DESC
                LIMIT 25
                """
            )
            failures = cur.fetchall()

    ch_modality = []
    ch_recent_events = []
    ch_status = "ok"
    try:
        ch_modality = ch_query(
            """
            SELECT
                modality,
                sum(total_jobs) AS total_jobs,
                sum(dispatched_jobs) AS dispatched_jobs,
                sum(delivered_jobs) AS delivered_jobs,
                sum(read_jobs) AS read_jobs,
                sum(failed_jobs) AS failed_jobs,
                sum(expired_jobs) AS expired_jobs,
                sum(suppressed_jobs) AS suppressed_jobs,
                sum(retry_count) AS retries
            FROM campaign_metrics
            GROUP BY modality
            ORDER BY modality
            """
        )
        ch_recent_events = ch_query(
            """
            SELECT event_time, event_type, modality, priority, user_id, delivery_id, provider_id, error_code
            FROM delivery_events
            ORDER BY event_time DESC
            LIMIT 30
            """
        )
    except Exception as exc:
        ch_status = f"unavailable ({exc})"

    return {
        "total_notifications": total_notifs,
        "operational_summary": op_summary,
        "queue_depths": queue_depths,
        "providers": providers,
        "failures": failures,
        "clickhouse_status": ch_status,
        "clickhouse_by_modality": ch_modality,
        "clickhouse_recent_events": ch_recent_events,
    }


@app.get("/api/lifecycle/notifications")
def get_lifecycle_notifications(limit: int = Query(100, ge=1, le=500)):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    n.notification_id AS tracking_id,
                    n.created_at,
                    COALESCE(
                        NULLIF(n.payload->>'subject', ''),
                        (SELECT t.subject_template
                         FROM templates t
                         WHERE t.template_id = n.template_id),
                        'Notification'
                    ) AS subject
                FROM notifications n
                ORDER BY n.created_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            notifications = cur.fetchall()
    return {"notifications": notifications}


@app.get("/api/lifecycle/notifications/{tracking_id}/logs")
def get_notification_lifecycle_logs(tracking_id: str):
    with get_db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT created_at, service_name, event_name, details
                FROM notification_lifecycle_logs
                WHERE tracking_id = %s
                ORDER BY created_at, log_id
                """,
                (tracking_id,),
            )
            lifecycle_logs = [
                {
                    "timestamp": row["created_at"].isoformat(),
                    "service": row["service_name"],
                    "event": row["event_name"],
                    "details": row["details"],
                    "source": "lifecycle",
                }
                for row in cur.fetchall()
            ]

    clickhouse_status = "ok"
    try:
        delivery_events = ch_query(
            """
            SELECT DISTINCT event_id, event_time, event_type, delivery_id,
                   user_id, modality, provider_id, error_code
            FROM delivery_events
            WHERE notification_id = {tracking_id:String}
            ORDER BY event_time, event_id
            """,
            {"param_tracking_id": tracking_id},
        )
    except Exception as exc:
        clickhouse_status = f"unavailable ({exc})"
        logger.warning(
            "Unable to load ClickHouse lifecycle events tracking_id=%s: %s",
            tracking_id,
            exc,
        )
        delivery_events = []

    lifecycle_logs.extend(
        {
            "timestamp": event["event_time"],
            "service": "analytics",
            "event": event["event_type"],
            "details": {
                "delivery_id": event["delivery_id"],
                "user_id": event["user_id"],
                "modality": event["modality"],
                "provider_id": event["provider_id"],
                "error_code": event["error_code"],
            },
            "source": "ClickHouse",
        }
        for event in delivery_events
    )

    def sort_timestamp(log):
        value = datetime.fromisoformat(str(log["timestamp"]).replace("Z", "+00:00"))
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value

    lifecycle_logs.sort(key=sort_timestamp)
    return {
        "tracking_id": tracking_id,
        "logs": lifecycle_logs,
        "clickhouse_status": clickhouse_status,
    }


@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>Notification Platform — Monitoring Dashboard</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background:#090d16; color:#e2e8f0; margin:0; padding:24px; }
    .topbar { display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #1e293b; padding-bottom:16px; margin-bottom:20px; flex-wrap:wrap; gap:12px; }
    .kpis { display:grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap:14px; margin-bottom:20px; }
    .kpi { background:#111827; border:1px solid #1f2937; border-radius:10px; padding:16px; }
    .kpi .label { font-size:11px; color:#94a3b8; text-transform:uppercase; font-weight:600; }
    .kpi .val { font-size:26px; font-weight:700; margin-top:6px; color:#f8fafc; }
    .grid2 { display:grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap:18px; margin-bottom:20px; }
    .panel { background:#111827; border:1px solid #1f2937; border-radius:10px; padding:18px; }
    h3 { margin-top:0; font-size:15px; color:#f8fafc; }
    table { width:100%; border-collapse:collapse; font-size:12px; }
    th, td { text-align:left; padding:7px 8px; border-bottom:1px solid #1f2937; }
    th { color:#94a3b8; font-size:11px; text-transform:uppercase; }
    .pill { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; background:#1e293b; color:#38bdf8; }
    .cb-CLOSED { color:#34d399; font-weight:700; }
    .cb-OPEN { color:#f87171; font-weight:700; }
    .cb-HALF_OPEN { color:#fbbf24; font-weight:700; }
    .lifecycle-link { background:none; border:0; color:#38bdf8; cursor:pointer; padding:0; font:inherit; text-decoration:underline; }
    .lifecycle-detail { margin-top:18px; overflow-x:auto; }
  </style>
</head>
<body>
  <div class="topbar">
    <div>
      <h1 style="margin:0; font-size:22px;">Notification Observability &amp; ClickHouse Analytics</h1>
      <div style="font-size:13px; color:#94a3b8;">Real-time queue depths, circuit breakers, ClickHouse aggregations, and failure tracking</div>
    </div>
    <div style="font-size:13px; color:#38bdf8;">
      <a href="http://localhost:8080" style="color:#38bdf8; text-decoration:none;">← Back to Admin Portal (8080)</a>
    </div>
  </div>

  <div class="kpis" id="kpis"></div>

  <div class="grid2">
    <div class="panel">
      <h3>Priority Queue Depths (Redis) &amp; Provider Circuit Breakers</h3>
      <div id="queues" style="display:flex; gap:12px; margin-bottom:16px;"></div>
      <table>
        <thead><tr><th>Provider</th><th>Modality</th><th>Enabled</th><th>Circuit Breaker</th></tr></thead>
        <tbody id="providersTbl"></tbody>
      </table>
    </div>

    <div class="panel">
      <h3>ClickHouse Campaign &amp; Modality Metrics <span id="chBadge" class="pill"></span></h3>
      <table>
        <thead><tr><th>Modality</th><th>Jobs</th><th>Delivered</th><th>Read</th><th>Failed</th><th>Suppressed</th><th>Retries</th></tr></thead>
        <tbody id="chModTbl"></tbody>
      </table>
    </div>
  </div>

  <div class="grid2">
    <div class="panel">
      <h3>Failed / Expired / Retrying Deliveries (PostgreSQL)</h3>
      <table>
        <thead><tr><th>User</th><th>Modality</th><th>Status</th><th>Attempts</th><th>Reason</th></tr></thead>
        <tbody id="failTbl"></tbody>
      </table>
    </div>

    <div class="panel">
      <h3>Live Lifecycle Event Stream (ClickHouse <code>delivery_events</code>)</h3>
      <table>
        <thead><tr><th>Time</th><th>Event</th><th>Modality</th><th>User</th><th>Error</th></tr></thead>
        <tbody id="evtTbl"></tbody>
      </table>
    </div>
  </div>

  <div class="panel" style="margin-bottom:20px;">
    <h3>Notification Lifecycle</h3>
    <table>
      <thead><tr><th>Timestamp</th><th>Notification Id</th><th>Subject Of Notification</th></tr></thead>
      <tbody id="lifecycleNotificationsTbl"></tbody>
    </table>
    <div class="lifecycle-detail">
      <h3 id="lifecycleDetailTitle">Select a Notification Id to view its lifecycle logs</h3>
      <div id="lifecycleStatus" style="font-size:12px; color:#94a3b8; margin-bottom:8px;"></div>
      <table>
        <thead><tr><th>Timestamp</th><th>Service</th><th>Event</th><th>Details</th><th>Source</th></tr></thead>
        <tbody id="lifecycleLogsTbl"><tr><td colspan="5" style="color:#64748b;">No notification selected</td></tr></tbody>
      </table>
    </div>
  </div>

  <script>
    let selectedTrackingId = null;

    function escapeHtml(value) {
      const entities = {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'};
      return String(value ?? '').replace(/[&<>"']/g, char => entities[char]);
    }

    function formatTimestamp(value) {
      const date = new Date(value);
      return Number.isNaN(date.getTime()) ? String(value || '') : date.toLocaleString();
    }

    async function loadLifecycleLogs(trackingId) {
      selectedTrackingId = trackingId;
      const title = document.getElementById('lifecycleDetailTitle');
      const status = document.getElementById('lifecycleStatus');
      const tbody = document.getElementById('lifecycleLogsTbl');
      title.textContent = `Lifecycle Logs for ${trackingId}`;
      status.textContent = 'Loading lifecycle events...';
      try {
        const res = await fetch(`/api/lifecycle/notifications/${encodeURIComponent(trackingId)}/logs`);
        if (!res.ok) throw new Error(`Request failed (${res.status})`);
        const data = await res.json();
        tbody.innerHTML = (data.logs || []).map(log =>
          `<tr>
            <td>${escapeHtml(formatTimestamp(log.timestamp))}</td>
            <td>${escapeHtml(log.service)}</td>
            <td><strong>${escapeHtml(log.event)}</strong></td>
            <td>${escapeHtml(JSON.stringify(log.details || {}))}</td>
            <td>${escapeHtml(log.source)}</td>
          </tr>`
        ).join('') || '<tr><td colspan="5" style="color:#64748b;">No lifecycle logs found for this notification</td></tr>';
        status.textContent = `ClickHouse: ${data.clickhouse_status}`;
      } catch (error) {
        tbody.innerHTML = `<tr><td colspan="5" style="color:#f87171;">${escapeHtml(error.message)}</td></tr>`;
        status.textContent = 'Unable to load lifecycle events';
      }
    }

    async function refreshLifecycleNotifications() {
      const tbody = document.getElementById('lifecycleNotificationsTbl');
      try {
        const res = await fetch('/api/lifecycle/notifications?limit=100');
        if (!res.ok) throw new Error(`Request failed (${res.status})`);
        const data = await res.json();
        tbody.innerHTML = (data.notifications || []).map(notification =>
          `<tr>
            <td>${escapeHtml(formatTimestamp(notification.created_at))}</td>
            <td><button class="lifecycle-link" data-tracking-id="${escapeHtml(notification.tracking_id)}">${escapeHtml(notification.tracking_id)}</button></td>
            <td>${escapeHtml(notification.subject)}</td>
          </tr>`
        ).join('') || '<tr><td colspan="3" style="color:#64748b;">No notifications found</td></tr>';
        tbody.querySelectorAll('.lifecycle-link').forEach(button => {
          button.addEventListener('click', () => loadLifecycleLogs(button.dataset.trackingId));
        });
        if (selectedTrackingId) await loadLifecycleLogs(selectedTrackingId);
      } catch (error) {
        tbody.innerHTML = `<tr><td colspan="3" style="color:#f87171;">${escapeHtml(error.message)}</td></tr>`;
      }
    }

    async function refresh() {
      const res = await fetch('/api/metrics');
      const d = await res.json();
      const s = d.operational_summary || {};
      const delRate = s.total_jobs ? ((s.delivered / s.total_jobs) * 100).toFixed(1) : '0.0';
      const readRate = s.delivered ? ((s.read_count / s.delivered) * 100).toFixed(1) : '0.0';

      document.getElementById('kpis').innerHTML = [
        ['Notifications', d.total_notifications],
        ['Delivery Jobs', s.total_jobs || 0],
        ['Delivered', s.delivered || 0],
        ['Read', s.read_count || 0],
        ['Delivery Rate', delRate + '%'],
        ['Read Rate', readRate + '%'],
        ['Failed', s.failed || 0],
        ['Suppressed', s.suppressed || 0],
        ['Expired', s.expired || 0]
      ].map(([k, v]) => `<div class="kpi"><div class="label">${k}</div><div class="val">${v}</div></div>`).join('');

      document.getElementById('queues').innerHTML = Object.entries(d.queue_depths || {}).map(([p, cnt]) =>
        `<div style="flex:1; background:#1e293b; padding:10px; border-radius:8px; text-align:center;">
           <div style="font-size:11px; color:#94a3b8;">${p} Queue</div>
           <div style="font-size:20px; font-weight:700;">${cnt}</div>
         </div>`
      ).join('');

      document.getElementById('providersTbl').innerHTML = (d.providers || []).map(p =>
        `<tr><td>${p.provider_id}</td><td>${p.modality}</td><td>${p.enabled}</td><td class="cb-${p.circuit_state}">${p.circuit_state}</td></tr>`
      ).join('');

      document.getElementById('chBadge').innerText = d.clickhouse_status;
      document.getElementById('chModTbl').innerHTML = (d.clickhouse_by_modality || []).map(m =>
        `<tr><td><strong>${m.modality}</strong></td><td>${m.total_jobs}</td><td>${m.delivered_jobs}</td><td>${m.read_jobs}</td><td>${m.failed_jobs}</td><td>${m.suppressed_jobs}</td><td>${m.retries}</td></tr>`
      ).join('');

      document.getElementById('failTbl').innerHTML = (d.failures || []).map(f =>
        `<tr><td>${f.user_id}</td><td>${f.modality}</td><td><span class="pill">${f.status}</span></td><td>${f.attempt_count}</td><td>${f.last_error || ''}</td></tr>`
      ).join('') || '<tr><td colspan="5" style="color:#64748b;">No failed or retrying deliveries</td></tr>';

      document.getElementById('evtTbl').innerHTML = (d.clickhouse_recent_events || []).map(e =>
        `<tr><td>${(e.event_time || '').slice(11, 19)}</td><td><strong>${e.event_type}</strong></td><td>${e.modality}</td><td>${e.user_id}</td><td>${e.error_code || '-'}</td></tr>`
      ).join('');

      await refreshLifecycleNotifications();
    }

    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>"""
