import asyncio
import time
import random
import json
import logging
import uuid
from typing import Optional, List
import httpx

from relaycore.config import settings
from relaycore.models import JobRecord, DeliveryAttempt, JobStatus
from relaycore.storage import StorageEngine
from relaycore.broker import QueueBroker, get_broker
from relaycore.security import generate_security_headers

logger = logging.getLogger("relaycore.worker")

def calculate_full_jitter_backoff(
    attempt: int,
    base_delay: Optional[float] = None,
    max_delay: Optional[float] = None
) -> float:
    """
    Truncated Exponential Backoff with Full Jitter.
    Formula: uniform_random(0, min(max_delay, base_delay * (2 ** attempt)))
    Eliminates synchronized thundering-herd retries across distributed workers.
    """
    base = base_delay if base_delay is not None else settings.BASE_BACKOFF_SECONDS
    ceiling = max_delay if max_delay is not None else settings.MAX_BACKOFF_SECONDS
    
    # Exponential factor
    exponential_delay = min(ceiling, base * (2 ** attempt))
    # Full jitter: draw uniformly between 0 and exponential ceiling
    jittered_delay = random.uniform(0.0, exponential_delay)
    return round(jittered_delay, 3)

class DispatchWorker:
    """
    Single asynchronous worker coroutine that leases jobs from the broker,
    executes HTTP dispatch with HMAC-SHA256 signatures, and enforces backoff / DLQ policies.
    """
    def __init__(
        self,
        worker_id: str,
        storage: StorageEngine,
        broker: QueueBroker,
        http_client: httpx.AsyncClient,
        on_attempt_callback = None
    ):
        self.worker_id = worker_id
        self.storage = storage
        self.broker = broker
        self.http_client = http_client
        self.on_attempt_callback = on_attempt_callback
        self.running = False

    async def run(self):
        self.running = True
        logger.info(f"Worker {self.worker_id} started polling.")
        while self.running:
            try:
                jobs = self.broker.lease_jobs(
                    worker_id=self.worker_id,
                    limit=1,
                    visibility_timeout_sec=settings.VISIBILITY_TIMEOUT_SECONDS
                )
                if not jobs:
                    await asyncio.sleep(0.2)
                    continue

                for job in jobs:
                    await self._dispatch_job(job)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Worker {self.worker_id} unexpected error: {e}")
                await asyncio.sleep(0.5)

    async def _dispatch_job(self, job: JobRecord):
        attempt_number = job.attempt_count + 1
        payload_str = json.dumps(job.payload)
        
        # Generate cryptographic HMAC-SHA256 and idempotency headers
        sec_headers = generate_security_headers(
            payload_str=payload_str,
            secret=settings.HMAC_SECRET,
            idempotency_key=job.idempotency_key,
            attempt_count=attempt_number
        )
        dispatch_headers = {**job.headers, **sec_headers}

        start_time = time.time()
        status_code = None
        error_msg = None
        success = False

        try:
            response = await self.http_client.post(
                job.target_url,
                content=payload_str,
                headers=dispatch_headers,
                timeout=settings.DISPATCH_TIMEOUT_SECONDS
            )
            status_code = response.status_code
            latency_ms = (time.time() - start_time) * 1000.0

            if 200 <= status_code < 300:
                success = True
            else:
                error_msg = f"HTTP {status_code}: {response.text[:200]}"
        except httpx.TimeoutException:
            latency_ms = (time.time() - start_time) * 1000.0
            status_code = 408
            error_msg = f"Dispatch timed out after {settings.DISPATCH_TIMEOUT_SECONDS}s"
        except Exception as e:
            latency_ms = (time.time() - start_time) * 1000.0
            error_msg = f"Connection failure: {str(e)}"

        # Record delivery attempt
        attempt = DeliveryAttempt(
            attempt_number=attempt_number,
            status_code=status_code,
            latency_ms=round(latency_ms, 2),
            error_message=error_msg,
            timestamp=time.time()
        )
        self.storage.record_attempt(job.id, attempt)

        # Notify telemetry if hook present
        if self.on_attempt_callback:
            try:
                self.on_attempt_callback(job, attempt, success)
            except Exception:
                pass

        if success:
            self.broker.mark_delivered(job.id)
            logger.info(f"[{self.worker_id}] Job {job.id} DELIVERED in {latency_ms:.1f}ms")
        else:
            if attempt_number >= job.max_retries:
                # Max retries exhausted -> quarantine in Dead-Letter Queue
                self.broker.quarantine_dead_letter(job.id, attempt_number, error_msg or "Unknown error")
                logger.warning(f"[{self.worker_id}] Job {job.id} DEAD_LETTER after {attempt_number} attempts")
            else:
                # Compute truncated exponential backoff with full jitter
                backoff_delay = calculate_full_jitter_backoff(attempt_number)
                next_run = time.time() + backoff_delay
                self.broker.reschedule_retry(job.id, next_run, attempt_number, error_msg or "Unknown error")
                logger.info(f"[{self.worker_id}] Job {job.id} RETRY_WAIT scheduled in {backoff_delay:.2f}s (attempt {attempt_number}/{job.max_retries})")

class WorkerPool:
    """
    Manages a pool of concurrent DispatchWorker instances.
    """
    def __init__(
        self,
        concurrency: Optional[int] = None,
        storage: Optional[StorageEngine] = None,
        broker: Optional[QueueBroker] = None,
        on_attempt_callback = None
    ):
        self.concurrency = concurrency or settings.WORKER_CONCURRENCY
        self.storage = storage or StorageEngine()
        self.broker = broker or get_broker(self.storage)
        self.on_attempt_callback = on_attempt_callback
        self.workers: List[DispatchWorker] = []
        self.tasks: List[asyncio.Task] = []
        self._http_client: Optional[httpx.AsyncClient] = None

    async def start(self):
        self._http_client = httpx.AsyncClient(timeout=settings.DISPATCH_TIMEOUT_SECONDS)
        for i in range(self.concurrency):
            worker_id = f"worker_{i+1}_{uuid.uuid4().hex[:4]}"
            worker = DispatchWorker(
                worker_id=worker_id,
                storage=self.storage,
                broker=self.broker,
                http_client=self._http_client,
                on_attempt_callback=self.on_attempt_callback
            )
            self.workers.append(worker)
            self.tasks.append(asyncio.create_task(worker.run()))
        logger.info(f"RelayCore WorkerPool started with {self.concurrency} concurrent workers.")

    async def stop(self):
        for worker in self.workers:
            worker.running = False
        for task in self.tasks:
            task.cancel()
        if self._http_client:
            await self._http_client.aclose()
        self.workers.clear()
        self.tasks.clear()
        logger.info("RelayCore WorkerPool stopped.")
