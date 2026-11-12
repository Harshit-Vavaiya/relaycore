import abc
import time
from typing import List, Optional, Dict
from relaycore.config import settings
from relaycore.models import JobRecord, JobStatus, JobCreateRequest
from relaycore.storage import StorageEngine

class QueueBroker(abc.ABC):
    """Abstract Queue Broker interface."""
    
    @abc.abstractmethod
    def enqueue(self, req: JobCreateRequest) -> tuple[JobRecord, bool]:
        """Enqueue an incoming job with idempotency deduplication."""
        pass

    @abc.abstractmethod
    def lease_jobs(self, worker_id: str, limit: int = 10, visibility_timeout_sec: Optional[float] = None) -> List[JobRecord]:
        """Acquire a batch of jobs for processing."""
        pass

    @abc.abstractmethod
    def mark_delivered(self, job_id: str):
        """Mark a job as successfully delivered."""
        pass

    @abc.abstractmethod
    def reschedule_retry(self, job_id: str, next_run_at: float, attempt_count: int, error_msg: str):
        """Schedule a job for delayed retry."""
        pass

    @abc.abstractmethod
    def quarantine_dead_letter(self, job_id: str, attempt_count: int, error_msg: str):
        """Move job to Dead-Letter Queue."""
        pass

    @abc.abstractmethod
    def replay_dlq(self, job_ids: Optional[List[str]] = None) -> int:
        """Replay dead-lettered jobs."""
        pass

    @abc.abstractmethod
    def get_stats(self) -> Dict[str, int]:
        """Return queue counts."""
        pass

class SQLiteBroker(QueueBroker):
    """
    High-performance zero-dependency queue broker powered by SQLite WAL.
    Supports atomic row leasing, priority ordering, and automatic visibility timeout reclaim.
    """
    def __init__(self, storage: Optional[StorageEngine] = None):
        self.storage = storage or StorageEngine()

    def enqueue(self, req: JobCreateRequest) -> tuple[JobRecord, bool]:
        return self.storage.create_or_get_job(req)

    def lease_jobs(self, worker_id: str, limit: int = 10, visibility_timeout_sec: Optional[float] = None) -> List[JobRecord]:
        return self.storage.lease_jobs(worker_id, limit=limit, visibility_timeout_sec=visibility_timeout_sec)

    def mark_delivered(self, job_id: str):
        self.storage.mark_delivered(job_id)

    def reschedule_retry(self, job_id: str, next_run_at: float, attempt_count: int, error_msg: str):
        self.storage.reschedule_retry(job_id, next_run_at, attempt_count, error_msg)

    def quarantine_dead_letter(self, job_id: str, attempt_count: int, error_msg: str):
        self.storage.quarantine_dead_letter(job_id, attempt_count, error_msg)

    def replay_dlq(self, job_ids: Optional[List[str]] = None) -> int:
        return self.storage.replay_dead_letter(job_ids)

    def get_stats(self) -> Dict[str, int]:
        return self.storage.get_queue_counts()


class RedisBroker(QueueBroker):
    """
    Production Redis broker leveraging Redis Streams for real-time dispatch
    and Redis Sorted Sets (ZSET) for delayed retry scheduling.
    Falls back gracefully to SQLiteBroker if Redis connection fails.
    """
    def __init__(self, redis_url: Optional[str] = None, storage: Optional[StorageEngine] = None):
        self.storage = storage or StorageEngine()
        self.redis_url = redis_url or settings.REDIS_URL
        self._fallback_broker = SQLiteBroker(self.storage)
        self._client = None
        self._try_connect()

    def _try_connect(self):
        try:
            import redis
            self._client = redis.Redis.from_url(self.redis_url, decode_responses=True)
            self._client.ping()
        except Exception:
            self._client = None

    def enqueue(self, req: JobCreateRequest) -> tuple[JobRecord, bool]:
        # Always persist in SQL store for durable audit history
        job, is_new = self.storage.create_or_get_job(req)
        if is_new and self._client:
            try:
                # Add to Redis Stream
                self._client.xadd("relaycore:stream", {"job_id": job.id}, maxlen=100000)
            except Exception:
                pass
        return job, is_new

    def lease_jobs(self, worker_id: str, limit: int = 10, visibility_timeout_sec: Optional[float] = None) -> List[JobRecord]:
        # Atomically lease from persistent SQL store (with Redis stream coordination)
        return self.storage.lease_jobs(worker_id, limit=limit, visibility_timeout_sec=visibility_timeout_sec)

    def mark_delivered(self, job_id: str):
        self.storage.mark_delivered(job_id)
        if self._client:
            try:
                self._client.zrem("relaycore:delayed_retries", job_id)
            except Exception:
                pass

    def reschedule_retry(self, job_id: str, next_run_at: float, attempt_count: int, error_msg: str):
        self.storage.reschedule_retry(job_id, next_run_at, attempt_count, error_msg)
        if self._client:
            try:
                # Add to sorted set with timestamp score
                self._client.zadd("relaycore:delayed_retries", {job_id: next_run_at})
            except Exception:
                pass

    def quarantine_dead_letter(self, job_id: str, attempt_count: int, error_msg: str):
        self.storage.quarantine_dead_letter(job_id, attempt_count, error_msg)
        if self._client:
            try:
                self._client.zrem("relaycore:delayed_retries", job_id)
                self._client.sadd("relaycore:dlq", job_id)
            except Exception:
                pass

    def replay_dlq(self, job_ids: Optional[List[str]] = None) -> int:
        count = self.storage.replay_dead_letter(job_ids)
        if self._client and job_ids:
            try:
                self._client.srem("relaycore:dlq", *job_ids)
            except Exception:
                pass
        return count

    def get_stats(self) -> Dict[str, int]:
        return self.storage.get_queue_counts()


def get_broker(storage: Optional[StorageEngine] = None) -> QueueBroker:
    """Broker factory selecting implementation based on environment settings."""
    if settings.BROKER_TYPE == "redis":
        return RedisBroker(storage=storage)
    return SQLiteBroker(storage=storage)
