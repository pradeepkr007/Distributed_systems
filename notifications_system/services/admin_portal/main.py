import logging
import os

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import HTMLResponse

from shared.lifecycle import log_lifecycle

INGESTION_API_URL = os.getenv("INGESTION_API_URL", "http://ingestion-api:8000")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("admin-portal")

app = FastAPI(title="Notification Admin Portal")


@app.get("/health")
def health():
    return {"status": "ok", "service": "admin-portal"}


@app.api_route("/proxy/{path:path}", methods=["GET", "POST", "PUT", "DELETE"])
async def proxy(path: str, request: Request):
    url = f"{INGESTION_API_URL}/{path}"
    body = await request.body()
    headers = {k: v for k, v in request.headers.items() if k.lower() not in ("host", "content-length")}
    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.request(
            method=request.method,
            url=url,
            params=request.query_params,
            content=body,
            headers=headers,
        )
    if resp.status_code < 400 and request.method == "POST" and path in (
        "api/v1/notifications",
        "api/v1/notifications/multicast",
        "api/v1/campaigns",
    ):
        try:
            response_data = resp.json()
        except ValueError:
            response_data = {}
        if not isinstance(response_data, dict):
            response_data = {}
        tracking_id = response_data.get("tracking_id") or response_data.get("notification_id")
        if tracking_id:
            log_lifecycle(
                logger,
                "admin_request_accepted",
                tracking_id,
                operation=path.rsplit("/", 1)[-1],
                http_status=resp.status_code,
            )
    return Response(content=resp.content, status_code=resp.status_code, media_type=resp.headers.get("content-type", "application/json"))


@app.get("/", response_class=HTMLResponse)
def index():
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <title>Notification Platform — Admin Portal</title>
  <style>
    * { box-sizing: border-box; }
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background:#0b1120; color:#e2e8f0; margin:0; padding:24px; }
    h1, h2, h3 { margin-top:0; color:#f8fafc; }
    .topbar { display:flex; justify-content:space-between; align-items:center; border-bottom:1px solid #1e293b; padding-bottom:16px; margin-bottom:24px; flex-wrap:wrap; gap:12px; }
    .navlinks a { color:#38bdf8; text-decoration:none; margin-left:16px; font-size:14px; font-weight:500; }
    .grid { display:grid; grid-template-columns: repeat(auto-fit, minmax(380px, 1fr)); gap:20px; margin-bottom:24px; }
    .panel { background:#111827; border:1px solid #1f2937; border-radius:12px; padding:20px; }
    label { display:block; font-size:12px; color:#94a3b8; margin-top:10px; margin-bottom:4px; font-weight:600; text-transform:uppercase; letter-spacing:.03em; }
    input, select, textarea { width:100%; background:#1e293b; color:#f8fafc; border:1px solid #334155; border-radius:6px; padding:8px 10px; font-size:13px; }
    .checks { display:flex; gap:14px; flex-wrap:wrap; margin-top:6px; }
    .checks label { display:inline-flex; align-items:center; gap:6px; text-transform:none; color:#e2e8f0; margin:0; font-weight:400; font-size:13px; cursor:pointer; }
    .checks input { width:auto; }
    button { background:#2563eb; color:white; border:none; border-radius:6px; padding:10px 16px; font-weight:600; font-size:13px; cursor:pointer; margin-top:14px; }
    button:hover { background:#1d4ed8; }
    button.sec { background:#334155; margin-top:0; padding:6px 10px; font-size:12px; }
    button.warn { background:#dc2626; margin-top:0; padding:6px 10px; font-size:12px; }
    table { width:100%; border-collapse:collapse; font-size:13px; margin-top:10px; }
    th, td { text-align:left; padding:8px 10px; border-bottom:1px solid #1f2937; }
    th { color:#94a3b8; font-size:11px; text-transform:uppercase; }
    .pill { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; background:#1e293b; color:#38bdf8; }
    .status-ok { color:#34d399; }
    .status-err { color:#f87171; }
    .toast { background:#065f46; color:#ecfdf5; padding:10px 14px; border-radius:8px; margin-bottom:16px; display:none; font-size:13px; }
  </style>
</head>
<body>
  <div class="topbar">
    <div>
      <h1 style="margin:0; font-size:22px;">Notification Platform — Admin Portal</h1>
      <div style="font-size:13px; color:#94a3b8;">Generate notifications, launch bulk campaigns, and manage user preferences &amp; DND</div>
    </div>
    <div class="navlinks">
      <a href="http://localhost:8085" target="_blank">Monitoring Dashboard (8085)</a>
      <a href="http://localhost:8091" target="_blank">Email Receiver (8091)</a>
      <a href="http://localhost:8092" target="_blank">SMS Receiver (8092)</a>
      <a href="http://localhost:8093" target="_blank">In-App User App (8093)</a>
    </div>
  </div>

  <div id="toast" class="toast"></div>

  <div class="grid">
    <!-- Individual / Multicast Notification -->
    <div class="panel">
      <h3>Send Individual / Multicast Notification</h3>
      <label>Recipients (select one or more)</label>
      <div id="recipientChecks" class="checks"></div>

      <div style="display:grid; grid-template-columns:1fr 1fr; gap:10px;">
        <div>
          <label>Priority</label>
          <select id="nPriority">
            <option value="P0">P0 (Critical Security)</option>
            <option value="P1" selected>P1 (Transactional)</option>
            <option value="P2">P2 (Normal)</option>
            <option value="P3">P3 (Marketing/Bulk)</option>
          </select>
        </div>
        <div>
          <label>Category</label>
          <select id="nCategory">
            <option value="ORDER_UPDATE">ORDER_UPDATE</option>
            <option value="SECURITY">SECURITY (Bypasses DND)</option>
            <option value="TRANSACTIONAL">TRANSACTIONAL</option>
            <option value="MARKETING">MARKETING</option>
          </select>
        </div>
      </div>

      <label>Allowed Modalities</label>
      <div class="checks">
        <label><input type="checkbox" name="nMod" value="EMAIL" checked /> EMAIL</label>
        <label><input type="checkbox" name="nMod" value="SMS" checked /> SMS</label>
        <label><input type="checkbox" name="nMod" value="IN_APP" checked /> IN_APP</label>
      </div>

      <label>Subject</label>
      <input id="nSubject" value="Order ORD-9042 Confirmed" />

      <label>Body (supports {{user_name}})</label>
      <textarea id="nBody" rows="2">Hi {{user_name}}, your order ORD-9042 for 2500 INR has been confirmed!</textarea>

      <div style="display:grid; grid-template-columns:1fr 1fr; gap:10px;">
        <div>
          <label>Expiry (minutes)</label>
          <input id="nExpiry" type="number" value="60" />
        </div>
        <div>
          <label>Max Retries</label>
          <input id="nRetries" type="number" value="3" />
        </div>
      </div>

      <button onclick="sendNotification()">Dispatch Notification (202 Accepted)</button>
    </div>

    <!-- Bulk Campaign Launcher -->
    <div class="panel">
      <h3>Launch Bulk Campaign</h3>
      <label>Campaign Name</label>
      <input id="cName" value="Black Friday Mega Sale" />

      <div style="display:grid; grid-template-columns:1fr 1fr; gap:10px;">
        <div>
          <label>Target Segment</label>
          <select id="cSegment">
            <option value="ALL">ALL Users (8 users)</option>
            <option value="active-customers">active-customers</option>
            <option value="vip-customers">vip-customers</option>
          </select>
        </div>
        <div>
          <label>Priority</label>
          <select id="cPriority">
            <option value="P3" selected>P3 (Bulk)</option>
            <option value="P2">P2 (Normal)</option>
            <option value="P1">P1 (High)</option>
          </select>
        </div>
      </div>

      <label>Allowed Modalities</label>
      <div class="checks">
        <label><input type="checkbox" name="cMod" value="EMAIL" checked /> EMAIL</label>
        <label><input type="checkbox" name="cMod" value="SMS" /> SMS</label>
        <label><input type="checkbox" name="cMod" value="IN_APP" checked /> IN_APP</label>
      </div>

      <label>Subject</label>
      <input id="cSubject" value="Black Friday 30% Off!" />

      <label>Body</label>
      <textarea id="cBody" rows="2">Hey {{user_name}}, enjoy 30% off everything until tomorrow midnight!</textarea>

      <button onclick="launchCampaign()">Create &amp; Launch Campaign</button>

      <h4 style="margin-top:20px; margin-bottom:6px; color:#94a3b8;">Recent Campaigns</h4>
      <div id="campaignList"></div>
    </div>
  </div>

  <!-- Users, Preferences & DND -->
  <div class="panel" style="margin-bottom:24px;">
    <div style="display:flex; justify-content:space-between; align-items:center;">
      <h3>Registered Users, Preferences &amp; DND</h3>
      <button class="sec" onclick="loadAll()">Refresh</button>
    </div>
    <table>
      <thead>
        <tr>
          <th>User ID</th>
          <th>Name</th>
          <th>Email / Phone</th>
          <th>Timezone</th>
          <th>Segment</th>
          <th>DND Schedule</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody id="usersTable"></tbody>
    </table>
  </div>

  <!-- Recent Notifications -->
  <div class="panel">
    <h3>Recent Notifications &amp; Delivery Outcomes</h3>
    <table>
      <thead>
        <tr>
          <th>Timestamp</th>
          <th>Notification/Tracking ID</th>
          <th>Subject</th>
          <th>Type</th>
          <th>Priority</th>
          <th>Category</th>
          <th>Status</th>
          <th>Jobs / Delivered / Read / Failed / Suppressed / Expired</th>
        </tr>
      </thead>
      <tbody id="notifsTable"></tbody>
    </table>
  </div>

  <script>
    function escapeHtml(value) {
      return String(value ?? '').replace(/[&<>"']/g, char => ({
        '&': '&amp;',
        '<': '&lt;',
        '>': '&gt;',
        '"': '&quot;',
        "'": '&#39;'
      })[char]);
    }

    function showToast(msg) {
      const t = document.getElementById('toast');
      t.innerText = msg;
      t.style.display = 'block';
      setTimeout(() => t.style.display = 'none', 4000);
    }

    async function sendNotification() {
      const recipients = Array.from(document.querySelectorAll('input[name="nUser"]:checked')).map(el => ({ user_id: el.value }));
      if (!recipients.length) { alert('Select at least one recipient'); return; }
      const mods = Array.from(document.querySelectorAll('input[name="nMod"]:checked')).map(el => el.value);
      const mins = parseInt(document.getElementById('nExpiry').value || '60', 10);
      const expiresAt = new Date(Date.now() + mins * 60000).toISOString();

      const res = await fetch('/proxy/api/v1/notifications', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          priority: document.getElementById('nPriority').value,
          category: document.getElementById('nCategory').value,
          recipients,
          allowed_modalities: mods,
          expires_at: expiresAt,
          retry_policy: { max_attempts: parseInt(document.getElementById('nRetries').value || '3', 10), initial_delay_seconds: 5, multiplier: 2, max_delay_seconds: 60 },
          content: {
            template_id: null,
            subject: document.getElementById('nSubject').value,
            body: document.getElementById('nBody').value,
            variables: {}
          }
        })
      });
      const data = await res.json();
      showToast('Accepted. Tracking ID: ' + (data.tracking_id || data.notification_id) + ' (' + data.recipient_count + ' recipient(s))');
      setTimeout(loadAll, 800);
    }

    async function launchCampaign() {
      const mods = Array.from(document.querySelectorAll('input[name="cMod"]:checked')).map(el => el.value);
      const res = await fetch('/proxy/api/v1/campaigns', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          campaign_name: document.getElementById('cName').value,
          priority: document.getElementById('cPriority').value,
          category: 'MARKETING',
          audience: { type: 'SEGMENT', segment_id: document.getElementById('cSegment').value },
          allowed_modalities: mods,
          content: {
            template_id: null,
            subject: document.getElementById('cSubject').value,
            body: document.getElementById('cBody').value,
            variables: {}
          },
          auto_launch: true
        })
      });
      const data = await res.json();
      showToast('Campaign launched: ' + data.campaign_id + ' | Tracking ID: ' + (data.tracking_id || 'not launched'));
      setTimeout(loadAll, 800);
    }

    async function campaignAction(id, action) {
      await fetch(`/proxy/api/v1/campaigns/${id}/${action}`, { method: 'POST' });
      showToast(`Campaign ${id} -> ${action}`);
      loadAll();
    }

    async function toggleDnd(userId, tz, currentlyEnabled) {
      await fetch(`/proxy/api/v1/users/${userId}/dnd`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          timezone: tz,
          enabled: !currentlyEnabled,
          schedules: [{ days: ['MON','TUE','WED','THU','FRI','SAT','SUN'], start_time: '00:00', end_time: '23:59', modalities: ['EMAIL','SMS','IN_APP'] }]
        })
      });
      showToast(`DND ${!currentlyEnabled ? 'ENABLED (24h test)' : 'DISABLED'} for ${userId}`);
      loadAll();
    }

    async function loadAll() {
      const [uRes, nRes, cRes] = await Promise.all([
        fetch('/proxy/api/v1/users'),
        fetch('/proxy/api/v1/notifications?limit=20'),
        fetch('/proxy/api/v1/campaigns')
      ]);
      const users = (await uRes.json()).items || [];
      const notifs = (await nRes.json()).items || [];
      const camps = (await cRes.json()).items || [];

      const rc = document.getElementById('recipientChecks');
      if (!rc.dataset.populated) {
        rc.innerHTML = users.map((u, idx) => `
          <label><input type="checkbox" name="nUser" value="${u.user_id}" ${idx < 2 ? 'checked' : ''} /> ${u.user_id} (${u.full_name.split(' ')[0]})</label>
        `).join('');
        rc.dataset.populated = '1';
      }

      document.getElementById('usersTable').innerHTML = users.map(u => {
        const dnd = (u.dnd_schedules || []).find(s => s.enabled);
        const dndText = dnd ? `${dnd.start_time}-${dnd.end_time} (${dnd.timezone})` : 'Off';
        return `<tr>
          <td><strong>${u.user_id}</strong></td>
          <td>${u.full_name}</td>
          <td>${u.email || '-'}<br/><span style="color:#94a3b8;font-size:11px;">${u.phone || 'No phone'}</span></td>
          <td>${u.timezone}</td>
          <td><span class="pill">${u.segment}</span></td>
          <td>${dndText}</td>
          <td><button class="sec" onclick="toggleDnd('${u.user_id}','${u.timezone}',${!!dnd})">${dnd ? 'Disable DND' : 'Enable 24h DND'}</button></td>
        </tr>`;
      }).join('');

      document.getElementById('notifsTable').innerHTML = notifs.map(n => `
        <tr>
          <td>${n.created_at ? new Date(n.created_at).toLocaleString() : '-'}</td>
          <td><code>${n.tracking_id || n.notification_id}</code></td>
          <td>${escapeHtml(n.subject || 'Notification')}</td>
          <td>${n.recipient_type}</td>
          <td><span class="pill">P${n.priority}</span></td>
          <td>${n.category}</td>
          <td><strong>${n.status}</strong></td>
          <td>
            Jobs: <strong>${n.delivery_jobs}</strong> |
            <span class="status-ok">Delivered: ${n.delivered}</span> |
            Read: ${n.read_count} |
            <span class="status-err">Failed: ${n.failed}</span> |
            Suppressed: ${n.suppressed} |
            Expired: ${n.expired}
          </td>
        </tr>
      `).join('');

      document.getElementById('campaignList').innerHTML = camps.slice(0, 5).map(c => `
        <div style="display:flex; justify-content:space-between; align-items:center; padding:8px 0; border-bottom:1px solid #1f2937; font-size:12px;">
          <div><strong>${c.campaign_name}</strong> (<code>${c.campaign_id}</code>) — <span class="pill">${c.status}</span></div>
          <div style="display:flex; gap:6px;">
            <button class="sec" onclick="campaignAction('${c.campaign_id}','pause')">Pause</button>
            <button class="sec" onclick="campaignAction('${c.campaign_id}','resume')">Resume</button>
            <button class="warn" onclick="campaignAction('${c.campaign_id}','cancel')">Cancel</button>
          </div>
        </div>
      `).join('');
    }

    loadAll();
    setInterval(loadAll, 4000);
  </script>
</body>
</html>"""
