# RelayCore

Distributed background job queue and webhook delivery engine guaranteeing at-least-once event processing.

## Highlights
- **Atomic Leasing & FSM:** Lifecycle transitions (`PENDING -> LEASED -> DELIVERED / RETRY_WAIT -> DEAD_LETTER`) with visibility timeouts and idempotency keys.
- **Full-Jitter Backoff & HMAC Security:** Exponential backoff with randomized jitter and `HMAC-SHA256` payload signatures (`X-Signature-256`).
- **Operator Dashboard & DLQ Replay:** Real-time telemetry and one-click Dead-Letter Queue replay.

## Stack
Python, FastAPI, SQLite (WAL), HTTPX, WebSockets, HTML/JS Dashboard, Pytest, Docker.

## Quick Start
```bash
python -m pytest tests/ -v
python simulate.py
```

## License
Private (Built for personal experimentation and fun).
