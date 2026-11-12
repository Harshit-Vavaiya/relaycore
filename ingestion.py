import os
import json
from typing import Optional, List
from fastapi import FastAPI, HTTPException, status, Query, Response
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from relaycore.config import settings
from relaycore.models import (
    JobCreateRequest, JobRecord, JobStatus, ReplayRequest
)
from relaycore.storage import StorageEngine
from relaycore.broker import get_broker

app = FastAPI(
    title="RelayCore Ingestion & Queue API",
    version=settings.APP_VERSION,
    description="High-Throughput Distributed Webhook Delivery Engine"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Shared instances
storage = StorageEngine()
broker = get_broker(storage)

@app.get("/health")
def healthcheck():
    return {
        "status": "healthy",
        "service": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "broker": settings.BROKER_TYPE
    }

@app.post(
    "/api/v1/jobs",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue a new webhook or background job"
)
def enqueue_job(req: JobCreateRequest, response: Response):
    """
    Ingests an incoming event payload, runs validation, checks idempotency,
    persists initial state, and returns HTTP 202 Accepted.
    """
    job, is_new = broker.enqueue(req)
    
    if not is_new:
        # Idempotency hit: existing job returned
        response.status_code = status.HTTP_200_OK

    return {
        "id": job.id,
        "status": job.status,
        "idempotency_key": job.idempotency_key,
        "created_at": job.created_at,
        "is_new": is_new,
        "max_retries": job.max_retries,
        "target_url": job.target_url
    }

@app.post(
    "/api/v1/jobs/batch",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Batch enqueue multiple events"
)
def enqueue_batch(jobs: List[JobCreateRequest]):
    results = []
    for req in jobs:
        job, is_new = broker.enqueue(req)
        results.append({
            "id": job.id,
            "status": job.status,
            "idempotency_key": job.idempotency_key,
            "is_new": is_new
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
    offset: int = Query(0, ge=0)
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
        "message": f"Successfully replayed {replayed_count} jobs from DLQ to PENDING"
    }

@app.get("/api/v1/metrics", summary="System queue depths and operational metrics")
def get_metrics():
    return {
        "queue_counts": broker.get_stats(),
        "broker_type": settings.BROKER_TYPE,
        "concurrency": settings.WORKER_CONCURRENCY,
        "visibility_timeout_sec": settings.VISIBILITY_TIMEOUT_SECONDS
    }

@app.get("/dashboard", response_class=HTMLResponse)
def get_dashboard():
    dashboard_path = os.path.join(os.path.dirname(__file__), "dashboard.html")
    if os.path.exists(dashboard_path):
        with open(dashboard_path, "r", encoding="utf-8") as f:
            return f.read()
    return "<h1>RelayCore Dashboard loading...</h1>"
