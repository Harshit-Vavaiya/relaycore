import time
import asyncio
import random
from typing import Dict, Any, List
from fastapi import FastAPI, Request, Response, status
from pydantic import BaseModel

from relaycore.config import settings
from relaycore.security import verify_signature

mock_app = FastAPI(
    title="RelayCore Mock Webhook Destination Receiver",
    description="Simulates downstream IoT Edge Gateways, microservices, and flaky networks."
)

class ReceiverConfig(BaseModel):
    failure_rate_pct: float = 0.0  # 0 to 100
    latency_ms: float = 20.0
    require_valid_hmac: bool = True

receiver_state = {
    "config": ReceiverConfig(),
    "received_events": [],
    "total_received": 0,
    "successful_acks": 0,
    "failed_responses": 0,
    "signature_rejections": 0
}

@mock_app.get("/health")
def health():
    return {"status": "ok", "service": "mock-receiver"}

@mock_app.post("/webhook")
async def receive_webhook(request: Request):
    """
    Receives incoming signed webhook payloads.
    Verifies HMAC-SHA256 signature and timestamp headers.
    Simulates configurable downstream failures and latency.
    """
    body_bytes = await request.body()
    headers = request.headers
    cfg: ReceiverConfig = receiver_state["config"]

    receiver_state["total_received"] += 1

    # 1. Verify HMAC and Timestamp if enabled
    if cfg.require_valid_hmac:
        sig = headers.get("X-Signature-256")
        ts = headers.get("X-Timestamp")
        is_valid, reason = verify_signature(
            payload_bytes=body_bytes,
            secret=settings.HMAC_SECRET,
            signature=sig or "",
            timestamp_header=ts or "",
            tolerance_seconds=settings.TIMESTAMP_TOLERANCE_SECONDS
        )
        if not is_valid:
            receiver_state["signature_rejections"] += 1
            receiver_state["failed_responses"] += 1
            return Response(
                content=f'{{"error": "Unauthorized signature failure: {reason}"}}',
                status_code=status.HTTP_401_UNAUTHORIZED,
                media_type="application/json"
            )

    # 2. Simulate artificial downstream network latency
    if cfg.latency_ms > 0:
        await asyncio.sleep(cfg.latency_ms / 1000.0)

    # 3. Simulate failure rate
    if cfg.failure_rate_pct > 0 and random.uniform(0, 100) < cfg.failure_rate_pct:
        receiver_state["failed_responses"] += 1
        return Response(
            content='{"error": "Downstream Service Unavailable (Simulated Transient Fault)"}',
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            media_type="application/json"
        )

    # 4. Successful delivery
    receiver_state["successful_acks"] += 1
    event_entry = {
        "timestamp": time.time(),
        "idempotency_key": headers.get("X-Idempotency-Key"),
        "attempt_count": headers.get("X-Attempt-Count"),
        "body_len": len(body_bytes)
    }
    receiver_state["received_events"].append(event_entry)
    if len(receiver_state["received_events"]) > 200:
        receiver_state["received_events"].pop(0)

    return {
        "status": "ack",
        "received_at": time.time(),
        "idempotency_key": headers.get("X-Idempotency-Key")
    }

@mock_app.get("/stats")
def get_stats():
    return {
        "total_received": receiver_state["total_received"],
        "successful_acks": receiver_state["successful_acks"],
        "failed_responses": receiver_state["failed_responses"],
        "signature_rejections": receiver_state["signature_rejections"],
        "config": receiver_state["config"].dict(),
        "recent_count": len(receiver_state["received_events"])
    }

@mock_app.post("/config")
def update_config(new_config: ReceiverConfig):
    receiver_state["config"] = new_config
    return {"status": "updated", "config": receiver_state["config"].dict()}

@mock_app.post("/reset")
def reset_stats():
    receiver_state["received_events"] = []
    receiver_state["total_received"] = 0
    receiver_state["successful_acks"] = 0
    receiver_state["failed_responses"] = 0
    receiver_state["signature_rejections"] = 0
    return {"status": "reset"}
