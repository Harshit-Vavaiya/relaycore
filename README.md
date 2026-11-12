# RelayCore

> Fault-Tolerant Distributed Background Job Queue & Webhook Delivery Engine

RelayCore decouples high-throughput event ingestion from volatile, slow, or intermittent downstream HTTP endpoints (such as IoT edge gateways, third-party webhook receivers, and microservices).

---

## Highlights

* ⚡ **High-Throughput Ingestion:** Under 5ms ingestion latency returning HTTP `202 Accepted` with server-assigned UUIDs and idempotency deduplication.
* 🛡️ **At-Least-Once Delivery & Crash Recovery:** Atomic job leasing with visibility timeouts (`SKIP LOCKED` semantics); automatically reclaims orphan jobs if worker nodes crash.
* 🎲 **Truncated Exponential Backoff with Full Jitter:** Mathematical retry dispersion eliminates downstream thundering-herd collapse.
* 🔒 **HMAC-SHA256 Cryptographic Integrity:** Outbound requests are signed with `X-Signature-256` and `X-Timestamp` to protect against payload tampering and replay attacks.
* 📦 **Dead-Letter Queue (DLQ) & Admin Replay:** Comprehensive audit trails of every HTTP attempt with 1-click batch/single replay capabilities.
* 📊 **Real-Time Observability Dashboard:** Zero-dependency WebSocket dashboard reporting live throughput, p95 dispatch latency, active worker leases, and host failure breakdown.
* 🔌 **Dual Broker Architecture:** Production-ready Redis Streams broker or embedded atomic WAL engine for zero-dependency standalone execution.

---

## Quickstart

### 1. Run the Complete System
```bash
# Start Ingestion API, Dispatch Workers, Mock Receiver, and Telemetry Dashboard
python -m relaycore.simulate
```

### 2. Run the Test Suite
```bash
python -m pytest tests/test_relaycore.py -v
```

### 3. Open Telemetry Dashboard
Open your browser to:
```
http://localhost:8000/dashboard
```

---

## Directory Structure

```
relaycore/
├── DESIGN.md           # In-depth architectural design, FSM, and formulas
├── README.md           # Quickstart and operational documentation
├── config.py           # System settings and environment overrides
├── models.py           # Pydantic schemas & state machine models
├── security.py         # HMAC-SHA256 signing and verification engine
├── storage.py          # SQLite/PostgreSQL persistence & atomic leasing
├── broker.py           # Broker abstractions (Redis Streams & SQLite WAL)
├── ingestion.py        # FastAPI high-throughput ingestion and admin router
├── worker.py           # Concurrent dispatch worker pool with backoff
├── mock_receiver.py    # Simulated flaky downstream target for verification
├── telemetry.py        # WebSocket metrics stream & real-time aggregator
├── dashboard.html      # Responsive operator web dashboard
├── simulate.py         # End-to-end stress test & simulation script
├── Dockerfile          # Containerized deployment manifest
└── docker-compose.yml  # Multi-service deployment (PostgreSQL, Redis, RelayCore)
```
