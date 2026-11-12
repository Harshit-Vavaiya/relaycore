# RelayCore: Distributed Job Queue & Webhook Delivery Engine

RelayCore is an enterprise-grade, asynchronous background job queue and webhook delivery engine engineered to guarantee **at-least-once delivery** for high-frequency event payloads and IoT sensor streams under volatile downstream network conditions without stalling ingestion threads.

---

## 1. System Design Specification

### 1.1 Architectural Motivation & Invariants
In high-throughput event-driven systems (e.g., IoT gateways, payment platforms, webhooks), coupling event ingestion directly with synchronous downstream HTTP dispatch leads to cascading failures:
1. **Head-of-Line Blocking:** If a downstream receiver slows down, worker threads block on network I/O, exhausting thread pools and dropping new incoming events.
2. **Thundering Herd Problem:** Naive fixed-interval retries synchronize failure spikes, continuously overwhelming struggling endpoints.
3. **Ghost Processing & Duplicate Execution:** Worker crashes midway through dispatch cause duplicate sends or lost jobs unless strict visibility timeouts and consumer leasing are enforced.
4. **Security Vulnerabilities:** Payloads sent over open networks are susceptible to man-in-the-middle tampering and replay attacks.

### 1.2 System Invariants Guaranteed by RelayCore
* **At-Least-Once Delivery:** Every accepted job is guaranteed to be delivered or isolated in the Dead-Letter Queue (DLQ).
* **Ingestion Non-Blocking SLA (<10ms p99):** The ingestion API persists state and issues an HTTP `202 Accepted` immediately.
* **Truncated Exponential Backoff with Full Jitter:** Retries distribute smoothly over time using randomized jitter to prevent synchronized retry spikes.
* **Atomic Leasing with Visibility Timeouts:** Jobs are locked during processing; if a worker dies without acknowledging, the lease expires and the job is automatically reclaimed.
* **Idempotency by Key:** Incoming jobs carrying an existing `idempotency_key` return existing status without duplicate queueing.
* **Payload Cryptographic Authenticity:** Every outbound payload includes `X-Signature-256` (HMAC-SHA256) and `X-Timestamp` headers.

---

## 2. High-Level Architecture

```mermaid
flowchart TD
    subgraph Ingestion ["Ingestion Layer (FastAPI)"]
        Client[Event Producer / IoT Device] -->|POST /api/v1/jobs| IngestAPI[Ingestion API Router]
        IngestAPI -->|Validate Schema & Idempotency| IdempCheck{Idempotency Key?}
        IdempCheck -->|Existing| ReturnExisting[Return Cached 202 Job Status]
        IdempCheck -->|New| WriteDB[Persist Job to SQL Store]
        WriteDB --> PublishQueue[Push Job to Queue Broker]
        PublishQueue --> Ack[HTTP 202 Accepted + Job ID]
    end

    subgraph Storage ["Persistence & Broker Layer"]
        DB[(ACID Storage - PostgreSQL / SQLite)]
        Broker[[Queue Broker - Redis Streams / Atomic WAL]]
        WriteDB -.-> DB
        PublishQueue -.-> Broker
    end

    subgraph Dispatch ["Asynchronous Dispatch Pool"]
        WorkerPool[Concurrent Worker Pool] -->|Atomic Lease with Visibility Timeout| Broker
        WorkerPool -->|Compute HMAC-SHA256| Signer[Security Engine]
        WorkerPool -->|HTTP POST with Strict Timeout| Target[Downstream Webhook / Edge Gateway]
        Target -->|2xx Success| SuccessHandler[Mark DELIVERED & Log Audit]
        Target -->|4xx / 5xx / Timeout| BackoffEngine[Compute Full Jitter Exponential Backoff]
        BackoffEngine -->|attempt < max_retries| ScheduleRetry[Schedule in Delayed ZSET]
        BackoffEngine -->|attempt >= max_retries| MoveDLQ[Quarantine to Dead-Letter Queue]
        SuccessHandler -.-> DB
        ScheduleRetry -.-> Broker
        MoveDLQ -.-> DB
    end

    subgraph Telemetry ["Observability & Admin"]
        Collector[Telemetry Engine] -->|Stream Stats| WS[WebSocket Server]
        WS --> UI[Live Operator Dashboard]
        Admin[Ops Engineer] -->|POST /api/v1/dlq/replay| ReplayAPI[DLQ Replay Engine]
        ReplayAPI --> Broker
    end
```

---

## 3. Job Finite State Machine (FSM)

```mermaid
stateDiagram-v2
    [*] --> PENDING: Enqueue with Idempotency Key
    PENDING --> LEASED: Worker acquires lease (Visibility Timeout)
    LEASED --> DELIVERED: HTTP 200-299 OK received
    LEASED --> RETRY_WAIT: HTTP error / Timeout (attempt < max_retries)
    RETRY_WAIT --> PENDING: Delay elapsed (next_run_at <= now)
    LEASED --> PENDING: Lease expired / Worker crashed (Reclaimed)
    LEASED --> DEAD_LETTER: Max retries exceeded (quarantined)
    DEAD_LETTER --> PENDING: Admin Replay API invoked
    DELIVERED --> [*]
```

---

## 4. Mathematical Backoff Formulation

To eliminate retry synchronized peaks, RelayCore uses **Truncated Exponential Backoff with Full Jitter** (decorrelated randomized dispersion):

$$\Delta t = \text{random}\left(0,\, \min\left(T_{\max},\; b \cdot 2^{\text{attempt}}\right)\right)$$

Where:
* $b$: Base delay (e.g., $1.0\text{ second}$)
* $T_{\max}$: Maximum truncated backoff ceiling (e.g., $300\text{ seconds}$)
* $\text{attempt}$: Current 0-indexed failure count
* $\text{random}(0, x)$: Uniform random draw between $0$ and $x$

This guarantees that dispatch attempts from different jobs disperse evenly over the temporal domain.

---

## 5. Security Protocol (HMAC-SHA256)

Every outbound webhook dispatch carries:
* `X-Signature-256`: Hex-encoded `HMAC-SHA256(secret, timestamp + "." + raw_payload)`
* `X-Timestamp`: Epoch integer in seconds (rejection window: $\pm 300\text{s}$)
* `X-Idempotency-Key`: Original producer idempotency key
* `X-Attempt-Count`: Number of delivery attempts

The receiver validates the timestamp window to guard against replay attacks and computes the HMAC to guard against payload modification.
