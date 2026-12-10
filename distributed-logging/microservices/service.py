import os
import json
import time
import random
import logging
from datetime import datetime, timezone
import httpx
from fastapi import FastAPI, Request

SERVICE_NAME = os.getenv("SERVICE_NAME", "unknown-service")
NEXT_SERVICE_URL = os.getenv("NEXT_SERVICE_URL", "")
LOG_FILE = f"/var/log/app/{SERVICE_NAME}.log"

os.makedirs("/var/log/app", exist_ok=True)

app = FastAPI(title=SERVICE_NAME)

def write_log(level: str, correlation_id: str, message: str, latency_ms: int, status_code: int, extra: dict = None):
    log_entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": SERVICE_NAME,
        "level": level,
        "correlation_id": correlation_id,
        "message": message,
        "latency_ms": latency_ms,
        "status_code": status_code,
        "user_password": "SecretPassword123!" # Intentionally logged to test Log Agent masking
    }
    if extra:
        log_entry.update(extra)
    with open(LOG_FILE, "a") as f:
        f.write(json.dumps(log_entry) + "\n")

@app.post("/process")
async def process_request(request: Request):
    start_time = time.time()
    correlation_id = request.headers.get("X-Correlation-ID", "missing-id")
    payload = await request.json()

    # Simulate processing latency & occasional errors
    delay = random.uniform(0.05, 0.4)
    time.sleep(delay)
    latency_ms = int((time.time() - start_time) * 1000)

    # 15% chance of simulated failure
    if random.random() < 0.15:
        status_code = random.choice([500, 504, 401])
        write_log("ERROR", correlation_id, f"Failed processing transaction for user {payload.get('user')}", latency_ms, status_code)
        return {"service": SERVICE_NAME, "status": "error", "code": status_code}

    # 10% chance of noisy DEBUG log
    if random.random() < 0.10:
        write_log("DEBUG", correlation_id, "Verbose memory state dump", latency_ms, 200)

    write_log("INFO", correlation_id, f"Successfully processed request for {payload.get('user')}", latency_ms, 200)

    # Forward to next service if configured
    downstream_resp = None
    if NEXT_SERVICE_URL:
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                NEXT_SERVICE_URL,
                json=payload,
                headers={"X-Correlation-ID": correlation_id}
            )
            downstream_resp = resp.json()

    return {"service": SERVICE_NAME, "status": "ok", "downstream": downstream_resp}