from enum import Enum
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field
import time
import uuid

class JobStatus(str, Enum):
    PENDING = "PENDING"
    LEASED = "LEASED"
    DELIVERED = "DELIVERED"
    RETRY_WAIT = "RETRY_WAIT"
    DEAD_LETTER = "DEAD_LETTER"

class JobPriority(int, Enum):
    LOW = 0
    NORMAL = 1
    HIGH = 2
    CRITICAL = 3

class JobCreateRequest(BaseModel):
    target_url: str = Field(..., description="Destination webhook or API endpoint URL")
    payload: Dict[str, Any] = Field(default_factory=dict, description="Arbitrary JSON payload")
    idempotency_key: Optional[str] = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Client-provided unique key for deduplication"
    )
    headers: Dict[str, str] = Field(default_factory=dict, description="Optional custom HTTP headers")
    max_retries: Optional[int] = Field(default=None, description="Max delivery retry count")
    priority: JobPriority = Field(default=JobPriority.NORMAL, description="Execution priority (0-3)")

class DeliveryAttempt(BaseModel):
    attempt_number: int
    status_code: Optional[int] = None
    latency_ms: float = 0.0
    error_message: Optional[str] = None
    timestamp: float = Field(default_factory=time.time)

class JobRecord(BaseModel):
    id: str
    idempotency_key: str
    target_url: str
    payload: Dict[str, Any]
    headers: Dict[str, str] = Field(default_factory=dict)
    status: JobStatus = JobStatus.PENDING
    priority: int = 1
    attempt_count: int = 0
    max_retries: int = 5
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)
    next_run_at: float = Field(default_factory=time.time)
    lease_id: Optional[str] = None
    lease_expires_at: Optional[float] = None
    last_error: Optional[str] = None
    attempts: List[DeliveryAttempt] = Field(default_factory=list)

class ReplayRequest(BaseModel):
    job_ids: Optional[List[str]] = Field(default=None, description="Specific DLQ job IDs to replay, or null for all")

class TelemetrySnapshot(BaseModel):
    timestamp: float = Field(default_factory=time.time)
    active_workers: int = 0
    queue_counts: Dict[str, int] = Field(default_factory=dict)
    total_processed: int = 0
    throughput_per_sec: float = 0.0
    p50_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0
    overall_failure_rate_pct: float = 0.0
    host_metrics: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    recent_events: List[Dict[str, Any]] = Field(default_factory=list)
