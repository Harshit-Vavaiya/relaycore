import sqlite3
import json
import time
import uuid
import threading
from typing import List, Optional, Tuple, Dict, Any
from relaycore.config import settings
from relaycore.models import (
    JobRecord, JobStatus, JobCreateRequest, DeliveryAttempt, JobPriority
)

class StorageEngine:
    """
    ACID-compliant storage engine for RelayCore.
    Implements atomic leasing, crash recovery, idempotency, and audit trails.
    Uses SQLite WAL mode for high concurrency.
    """
    def __init__(self, db_path: Optional[str] = None):
        self.db_path = db_path or settings.SQLITE_PATH
        self._lock = threading.Lock()
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=10000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_db(self):
        with self._get_connection() as conn:
            conn.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE NOT NULL,
                target_url TEXT NOT NULL,
                payload TEXT NOT NULL,
                headers TEXT NOT NULL,
                status TEXT NOT NULL,
                priority INTEGER NOT NULL DEFAULT 1,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 5,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                next_run_at REAL NOT NULL,
                lease_id TEXT,
                lease_expires_at REAL,
                last_error TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_jobs_status_next_run 
            ON jobs(status, next_run_at, priority);

            CREATE INDEX IF NOT EXISTS idx_jobs_lease 
            ON jobs(status, lease_expires_at);

            CREATE TABLE IF NOT EXISTS delivery_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL,
                attempt_number INTEGER NOT NULL,
                status_code INTEGER,
                latency_ms REAL NOT NULL,
                error_message TEXT,
                timestamp REAL NOT NULL,
                FOREIGN KEY(job_id) REFERENCES jobs(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_attempts_job_id 
            ON delivery_attempts(job_id, timestamp);
            """)
            conn.commit()

    def create_or_get_job(self, req: JobCreateRequest) -> Tuple[JobRecord, bool]:
        """
        Idempotent job creation.
        If idempotency_key already exists, returns (existing_job, False).
        Otherwise creates and returns (new_job, True).
        """
        now = time.time()
        job_id = f"job_{uuid.uuid4().hex[:16]}"
        idemp_key = req.idempotency_key or str(uuid.uuid4())
        max_retries = req.max_retries if req.max_retries is not None else settings.DEFAULT_MAX_RETRIES

        payload_json = json.dumps(req.payload)
        headers_json = json.dumps(req.headers)

        with self._lock:
            with self._get_connection() as conn:
                # Check for existing idempotency key
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (idemp_key,))
                row = cursor.fetchone()
                if row:
                    return self._row_to_job(row, conn), False

                cursor.execute("""
                INSERT INTO jobs (
                    id, idempotency_key, target_url, payload, headers,
                    status, priority, attempt_count, max_retries,
                    created_at, updated_at, next_run_at, lease_id, lease_expires_at, last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL)
                """, (
                    job_id,
                    idemp_key,
                    req.target_url,
                    payload_json,
                    headers_json,
                    JobStatus.PENDING.value,
                    int(req.priority.value if isinstance(req.priority, JobPriority) else req.priority),
                    0,
                    max_retries,
                    now,
                    now,
                    now
                ))
                conn.commit()

                cursor.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
                new_row = cursor.fetchone()
                return self._row_to_job(new_row, conn), True

    def lease_jobs(
        self,
        worker_id: str,
        limit: int = 10,
        visibility_timeout_sec: Optional[float] = None
    ) -> List[JobRecord]:
        """
        Atomically leases available jobs for dispatch.
        Conditions:
        - Ready pending/retry jobs: (status IN ('PENDING', 'RETRY_WAIT') AND next_run_at <= now)
        - Crashed/stalled leases: (status = 'LEASED' AND lease_expires_at <= now)
        Applies row locking & visibility timeout atomically.
        """
        now = time.time()
        timeout = visibility_timeout_sec or settings.VISIBILITY_TIMEOUT_SECONDS
        lease_expires = now + timeout

        with self._lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                # Find candidate IDs
                cursor.execute("""
                SELECT id FROM jobs
                WHERE (
                    (status IN ('PENDING', 'RETRY_WAIT') AND next_run_at <= ?)
                    OR
                    (status = 'LEASED' AND lease_expires_at <= ?)
                )
                ORDER BY priority DESC, next_run_at ASC
                LIMIT ?
                """, (now, now, limit))
                
                rows = cursor.fetchall()
                if not rows:
                    return []

                candidate_ids = [r["id"] for r in rows]
                placeholders = ",".join("?" for _ in candidate_ids)

                cursor.execute(f"""
                UPDATE jobs
                SET status = '{JobStatus.LEASED.value}',
                    lease_id = ?,
                    lease_expires_at = ?,
                    updated_at = ?
                WHERE id IN ({placeholders})
                """, [worker_id, lease_expires, now] + candidate_ids)
                conn.commit()

                # Fetch updated full records
                cursor.execute(f"SELECT * FROM jobs WHERE id IN ({placeholders})", candidate_ids)
                leased_rows = cursor.fetchall()
                return [self._row_to_job(r, conn) for r in leased_rows]

    def record_attempt(self, job_id: str, attempt: DeliveryAttempt):
        with self._get_connection() as conn:
            conn.execute("""
            INSERT INTO delivery_attempts (
                job_id, attempt_number, status_code, latency_ms, error_message, timestamp
            ) VALUES (?, ?, ?, ?, ?, ?)
            """, (
                job_id,
                attempt.attempt_number,
                attempt.status_code,
                attempt.latency_ms,
                attempt.error_message,
                attempt.timestamp
            ))
            conn.commit()

    def mark_delivered(self, job_id: str):
        now = time.time()
        with self._get_connection() as conn:
            conn.execute("""
            UPDATE jobs
            SET status = ?,
                lease_id = NULL,
                lease_expires_at = NULL,
                updated_at = ?
            WHERE id = ?
            """, (JobStatus.DELIVERED.value, now, job_id))
            conn.commit()

    def reschedule_retry(self, job_id: str, next_run_at: float, attempt_count: int, error_msg: str):
        now = time.time()
        with self._get_connection() as conn:
            conn.execute("""
            UPDATE jobs
            SET status = ?,
                attempt_count = ?,
                next_run_at = ?,
                lease_id = NULL,
                lease_expires_at = NULL,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            """, (JobStatus.RETRY_WAIT.value, attempt_count, next_run_at, error_msg, now, job_id))
            conn.commit()

    def quarantine_dead_letter(self, job_id: str, attempt_count: int, error_msg: str):
        now = time.time()
        with self._get_connection() as conn:
            conn.execute("""
            UPDATE jobs
            SET status = ?,
                attempt_count = ?,
                lease_id = NULL,
                lease_expires_at = NULL,
                last_error = ?,
                updated_at = ?
            WHERE id = ?
            """, (JobStatus.DEAD_LETTER.value, attempt_count, error_msg, now, job_id))
            conn.commit()

    def replay_dead_letter(self, job_ids: Optional[List[str]] = None) -> int:
        """
        Replays jobs from DLQ back to PENDING.
        Resets next_run_at to now and clears lease fields.
        """
        now = time.time()
        with self._get_connection() as conn:
            cursor = conn.cursor()
            if job_ids:
                placeholders = ",".join("?" for _ in job_ids)
                cursor.execute(f"""
                UPDATE jobs
                SET status = '{JobStatus.PENDING.value}',
                    next_run_at = ?,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = ?
                WHERE status = '{JobStatus.DEAD_LETTER.value}' AND id IN ({placeholders})
                """, [now, now] + job_ids)
            else:
                cursor.execute(f"""
                UPDATE jobs
                SET status = '{JobStatus.PENDING.value}',
                    next_run_at = ?,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    updated_at = ?
                WHERE status = '{JobStatus.DEAD_LETTER.value}'
                """, (now, now))

            count = cursor.rowcount
            conn.commit()
            return count

    def get_job(self, job_id: str) -> Optional[JobRecord]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_job(row, conn)

    def get_job_by_idempotency_key(self, key: str) -> Optional[JobRecord]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (key,))
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_job(row, conn)

    def list_jobs(
        self,
        status: Optional[JobStatus] = None,
        limit: int = 50,
        offset: int = 0
    ) -> List[JobRecord]:
        with self._get_connection() as conn:
            cursor = conn.cursor()
            if status:
                cursor.execute(
                    "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ? OFFSET ?",
                    (status.value if isinstance(status, JobStatus) else status, limit, offset)
                )
            else:
                cursor.execute(
                    "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ? OFFSET ?",
                    (limit, offset)
                )
            rows = cursor.fetchall()
            return [self._row_to_job(r, conn) for r in rows]

    def get_queue_counts(self) -> Dict[str, int]:
        counts = {s.value: 0 for s in JobStatus}
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT status, COUNT(*) as count FROM jobs GROUP BY status")
            for r in cursor.fetchall():
                counts[r["status"]] = r["count"]
        return counts

    def _row_to_job(self, row: sqlite3.Row, conn: sqlite3.Connection) -> JobRecord:
        job_id = row["id"]
        cursor = conn.cursor()
        cursor.execute(
            "SELECT * FROM delivery_attempts WHERE job_id = ? ORDER BY timestamp ASC",
            (job_id,)
        )
        attempt_rows = cursor.fetchall()
        attempts = [
            DeliveryAttempt(
                attempt_number=a["attempt_number"],
                status_code=a["status_code"],
                latency_ms=a["latency_ms"],
                error_message=a["error_message"],
                timestamp=a["timestamp"]
            )
            for a in attempt_rows
        ]

        return JobRecord(
            id=job_id,
            idempotency_key=row["idempotency_key"],
            target_url=row["target_url"],
            payload=json.loads(row["payload"]),
            headers=json.loads(row["headers"]),
            status=JobStatus(row["status"]),
            priority=row["priority"],
            attempt_count=row["attempt_count"],
            max_retries=row["max_retries"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            next_run_at=row["next_run_at"],
            lease_id=row["lease_id"],
            lease_expires_at=row["lease_expires_at"],
            last_error=row["last_error"],
            attempts=attempts
        )
