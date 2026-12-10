import json
from datetime import datetime
from fastapi import FastAPI, Request

app = FastAPI(title="Alert Webhook Receiver")

@app.post("/alert")
async def receive_alert(request: Request):
    payload = await request.json()
    status = payload.get("status", "unknown").upper()
    print(f"\n[{datetime.utcnow().isoformat()}] 🚨 GRAFANA ALERT RECEIVED ({status}) 🚨")
    for alert in payload.get("alerts", []):
        labels = alert.get("labels", {})
        annotations = alert.get("annotations", {})
        print(f"  - Alert: {labels.get('alertname')} | Service: {labels.get('service')} | Severity: {labels.get('severity')}")
        print(f"  - Summary: {annotations.get('summary')}")
    print(f"Raw Payload: {json.dumps(payload)}\n", flush=True)
    return {"status": "received"}