import os
import asyncio
from contextlib import asynccontextmanager
from typing import Optional, List
from fastapi import FastAPI, HTTPException, status, Query, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware

from relaycore.config import settings
from relaycore.models import (
    JobCreateRequest, JobRecord, JobStatus, ReplayRequest
)
from relaycore.storage import StorageEngine
from relaycore.broker import get_broker
from relaycore.telemetry import (
    TelemetryCollector, TelemetryConnectionManager, telemetry_broadcaster_loop
)
from relaycore.worker import WorkerPool

# Shared instances
storage = StorageEngine()
broker = get_broker(storage)
telemetry_collector = TelemetryCollector(storage)
ws_manager = TelemetryConnectionManager()
worker_pool: Optional[WorkerPool] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global worker_pool
    broadcaster_task = asyncio.create_task(
        telemetry_broadcaster_loop(telemetry_collector, ws_manager, interval_sec=1.0)
    )
    start_workers = os.getenv("RELAYCORE_EMBED_WORKERS", "true").lower() in ("true", "1", "yes")
    if start_workers:
        worker_pool = WorkerPool(
            concurrency=settings.WORKER_CONCURRENCY,
            storage=storage,
            broker=broker,
            on_attempt_callback=telemetry_collector.record_attempt,
        )
        await worker_pool.start()
    try:
        yield
    finally:
        broadcaster_task.cancel()
        if worker_pool:
            await worker_pool.stop()


app = FastAPI(
    title="RelayCore Ingestion & Queue API",
    version=settings.APP_VERSION,
    description="High-Throughput Distributed Webhook Delivery Engine",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def healthcheck():
    return {
        "status": "healthy",
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "broker": settings.BROKER_TYPE,
    }


@app.post(
    "/api/v1/jobs",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue a new webhook or background job",
)
def enqueue_job(req: JobCreateRequest, response: Response):
    """
    Ingests an incoming event payload, runs validation, checks idempotency,
    persists initial state, and returns HTTP 202 Accepted.
    """
    job, is_new = broker.enqueue(req)

    if not is_new:
        response.status_code = status.HTTP_200_OK

    return {
        "id": job.id,
        "status": job.status,
        "idempotency_key": job.idempotency_key,
        "created_at": job.created_at,
        "is_new": is_new,
        "max_retries": job.max_retries,
        "target_url": job.target_url,
    }


@app.post(
    "/api/v1/jobs/batch",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Batch enqueue multiple events",
)
def enqueue_batch(jobs: List[JobCreateRequest]):
    results = []
    for req in jobs:
        job, is_new = broker.enqueue(req)
        results.append({
            "id": job.id,
            "status": job.status,
            "idempotency_key": job.idempotency_key,
            "is_new": is_new,
        })
    return {"enqueued": len(results), "jobs": results}


@app.get("/api/v1/jobs/{job_id}", response_model=JobRecord, summary="Get job details and audit trail")
def get_job(job_id: str):
    job = storage.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/api/v1/jobs", response_model=List[JobRecord], summary="List jobs with optional status filter")
def list_jobs(
    status: Optional[JobStatus] = Query(None, description="Filter by job status"),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    return storage.list_jobs(status=status, limit=limit, offset=offset)


@app.get("/api/v1/dlq", response_model=List[JobRecord], summary="List quarantined dead-letter jobs")
def list_dlq(limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
    return storage.list_jobs(status=JobStatus.DEAD_LETTER, limit=limit, offset=offset)


@app.post("/api/v1/dlq/replay", summary="Replay dead-lettered jobs back to PENDING")
def replay_dlq(req: Optional[ReplayRequest] = None):
    job_ids = req.job_ids if req else None
    replayed_count = broker.replay_dlq(job_ids=job_ids)
    return {
        "replayed_count": replayed_count,
        "status": "success",
        "message": f"Successfully replayed {replayed_count} jobs from DLQ to PENDING",
    }


@app.get("/api/v1/metrics", summary="System queue depths and operational metrics")
def get_metrics():
    return {
        "queue_counts": broker.get_stats(),
        "broker_type": settings.BROKER_TYPE,
        "concurrency": settings.WORKER_CONCURRENCY,
        "visibility_timeout_sec": settings.VISIBILITY_TIMEOUT_SECONDS,
    }


@app.get("/api/v1/telemetry", summary="Current telemetry snapshot")
def get_telemetry():
    return telemetry_collector.snapshot()


@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket):
    await ws_manager.connect(websocket)
    try:
        # Send immediate initial snapshot
        await websocket.send_text(telemetry_collector.snapshot().model_dump_json())
        while True:
            # Keep connection alive and listen for optional ping
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)


@app.get("/dashboard", response_class=HTMLResponse)
def get_dashboard():
    dashboard_path = os.path.join(os.path.dirname(__file__), "dashboard.html")
    if os.path.exists(dashboard_path):
        with open(dashboard_path, "r", encoding="utf-8") as f:
            return f.read()
    return "<h1>RelayCore Dashboard not found</h1>"
