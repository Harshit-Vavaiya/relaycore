import os
import time
import json
import pytest
from fastapi.testclient import TestClient

from relaycore.models import JobCreateRequest, JobStatus, JobPriority
from relaycore.storage import StorageEngine
from relaycore.broker import SQLiteBroker
from relaycore.security import generate_security_headers, verify_signature
from relaycore.worker import calculate_full_jitter_backoff


@pytest.fixture
def temp_storage(tmp_path):
    db_file = str(tmp_path / "test_relaycore.db")
    return StorageEngine(db_path=db_file)


def test_idempotent_job_creation(temp_storage):
    req = JobCreateRequest(
        target_url="http://localhost:9000/webhook",
        payload={"sensor": "temp", "val": 23.1},
        idempotency_key="idem-unique-001",
    )
    job1, is_new1 = temp_storage.create_or_get_job(req)
    job2, is_new2 = temp_storage.create_or_get_job(req)

    assert is_new1 is True
    assert is_new2 is False
    assert job1.id == job2.id
    assert job1.status == JobStatus.PENDING


def test_atomic_leasing_and_visibility_timeout_reclaim(temp_storage):
    req = JobCreateRequest(
        target_url="http://localhost:9000/webhook",
        payload={"msg": "crash-test"},
        idempotency_key="idem-lease-001",
    )
    job, _ = temp_storage.create_or_get_job(req)

    # Worker 1 leases with a tiny 0.1s visibility timeout
    leased_1 = temp_storage.lease_jobs("worker-1", limit=5, visibility_timeout_sec=0.1)
    assert len(leased_1) == 1
    assert leased_1[0].id == job.id
    assert leased_1[0].status == JobStatus.LEASED

    # Immediately, Worker 2 should get nothing (still leased)
    leased_2 = temp_storage.lease_jobs("worker-2", limit=5, visibility_timeout_sec=10.0)
    assert len(leased_2) == 0

    # Wait for visibility timeout to expire (simulate Worker 1 crash)
    time.sleep(0.15)

    # Worker 2 should now reclaim the expired lease
    reclaimed = temp_storage.lease_jobs("worker-2", limit=5, visibility_timeout_sec=10.0)
    assert len(reclaimed) == 1
    assert reclaimed[0].id == job.id
    assert reclaimed[0].lease_id == "worker-2"


def test_priority_ordering(temp_storage):
    low = JobCreateRequest(
        target_url="http://localhost:9000/webhook",
        payload={"p": "low"},
        idempotency_key="prio-low",
        priority=JobPriority.LOW,
    )
    crit = JobCreateRequest(
        target_url="http://localhost:9000/webhook",
        payload={"p": "crit"},
        idempotency_key="prio-crit",
        priority=JobPriority.CRITICAL,
    )
    temp_storage.create_or_get_job(low)
    temp_storage.create_or_get_job(crit)

    leased = temp_storage.lease_jobs("worker-prio", limit=1)
    assert len(leased) == 1
    assert leased[0].idempotency_key == "prio-crit"


def test_full_jitter_backoff_bounds():
    for attempt in range(0, 6):
        ceiling = min(60.0, 1.0 * (2 ** attempt))
        for _ in range(25):
            delay = calculate_full_jitter_backoff(attempt, base_delay=1.0, max_delay=60.0)
            assert 0.0 <= delay <= ceiling


def test_hmac_signature_verification_and_tamper_detection():
    secret = "super-secret-key"
    payload = json.dumps({"event": "sensor_reading", "value": 42})
    headers = generate_security_headers(
        payload_str=payload,
        secret=secret,
        idempotency_key="key-123",
        attempt_count=1,
    )

    valid, reason = verify_signature(
        payload_bytes=payload.encode("utf-8"),
        secret=secret,
        signature=headers["X-Signature-256"],
        timestamp_header=headers["X-Timestamp"],
    )
    assert valid is True, reason

    # Tamper payload
    tampered_valid, _ = verify_signature(
        payload_bytes=b'{"event": "sensor_reading", "value": 999}',
        secret=secret,
        signature=headers["X-Signature-256"],
        timestamp_header=headers["X-Timestamp"],
    )
    assert tampered_valid is False

    # Expired timestamp
    expired_valid, _ = verify_signature(
        payload_bytes=payload.encode("utf-8"),
        secret=secret,
        signature=headers["X-Signature-256"],
        timestamp_header=str(int(time.time()) - 1000),
        tolerance_seconds=300,
    )
    assert expired_valid is False


def test_dlq_quarantine_and_replay(temp_storage):
    broker = SQLiteBroker(temp_storage)
    req = JobCreateRequest(
        target_url="http://localhost:9000/webhook",
        payload={"alert": "offline"},
        idempotency_key="dlq-001",
        max_retries=2,
    )
    job, _ = broker.enqueue(req)

    broker.quarantine_dead_letter(job.id, attempt_count=2, error_msg="503 Service Unavailable")
    quarantined = temp_storage.get_job(job.id)
    assert quarantined.status == JobStatus.DEAD_LETTER
    assert quarantined.last_error == "503 Service Unavailable"

    replayed = broker.replay_dlq([job.id])
    assert replayed == 1
    restored = temp_storage.get_job(job.id)
    assert restored.status == JobStatus.PENDING


def test_ingestion_api_endpoints(tmp_path, monkeypatch):
    monkeypatch.setenv("RELAYCORE_EMBED_WORKERS", "false")
    db_file = str(tmp_path / "api_test.db")

    import relaycore.ingestion as ing
    ing.storage = StorageEngine(db_path=db_file)
    ing.broker = SQLiteBroker(ing.storage)

    with TestClient(ing.app) as client:
        res = client.post(
            "/api/v1/jobs",
            json={
                "target_url": "http://localhost:9000/webhook",
                "payload": {"sensor": "ok"},
                "idempotency_key": "api-test-1",
            },
        )
        assert res.status_code == 202
        data = res.json()
        assert data["is_new"] is True
        job_id = data["id"]

        # Duplicate idempotency key returns 200 OK with same job ID
        dup = client.post(
            "/api/v1/jobs",
            json={
                "target_url": "http://localhost:9000/webhook",
                "payload": {"sensor": "ok"},
                "idempotency_key": "api-test-1",
            },
        )
        assert dup.status_code == 200
        assert dup.json()["id"] == job_id
        assert dup.json()["is_new"] is False

        metrics = client.get("/api/v1/metrics")
        assert metrics.status_code == 200
        assert metrics.json()["queue_counts"]["PENDING"] == 1
