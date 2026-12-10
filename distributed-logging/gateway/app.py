import uuid
import httpx
from fastapi import FastAPI, Request

app = FastAPI(title="API Gateway")

@app.post("/order")
async def create_order(request: Request):
    # Generate Correlation ID if not present
    correlation_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    payload = await request.json()
    
    headers = {"X-Correlation-ID": correlation_id}
    async with httpx.AsyncClient() as client:
        response = await client.post(
            "http://auth-service:8001/process",
            json=payload,
            headers=headers,
            timeout=10.0
        )
    return {
        "gateway_status": "forwarded",
        "correlation_id": correlation_id,
        "downstream": response.json()
    }