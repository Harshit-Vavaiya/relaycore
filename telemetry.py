import time
import math
import asyncio
from collections import deque
from urllib.parse import urlparse
from typing import Dict, Any, List, Set
from fastapi import WebSocket

from relaycore.models import JobRecord, DeliveryAttempt, TelemetrySnapshot
from relaycore.storage import StorageEngine
from relaycore.config import settings


class TelemetryCollector:
    """
    Aggregates real-time operational metrics from dispatch workers:
    - Throughput (events/sec) over a rolling 30-second window
    - p50 and p95 dispatch latency (ms)
    - Failure rates grouped by destination host
    - Recent delivery event stream
    """

    def __init__(self, storage: StorageEngine, window_seconds: int = 30):
        self.storage = storage
        self.window_seconds = window_seconds
        self.active_workers = settings.WORKER_CONCURRENCY
        self._window_events: deque = deque()
        self._recent_events: deque = deque(maxlen=50)
        self._host_stats: Dict[str, Dict[str, Any]] = {}
        self._total_processed = 0

    def record_attempt(self, job: JobRecord, attempt: DeliveryAttempt, success: bool):
        now = time.time()
        self._total_processed += 1

        host = urlparse(job.target_url).netloc or job.target_url
        if host not in self._host_stats:
            self._host_stats[host] = {
                "total": 0,
                "success": 0,
                "failed": 0,
                "latencies": deque(maxlen=200),
            }

        hs = self._host_stats[host]
        hs["total"] += 1
        if success:
            hs["success"] += 1
        else:
            hs["failed"] += 1
        hs["latencies"].append(attempt.latency_ms)

        self._window_events.append({
            "ts": now,
            "latency_ms": attempt.latency_ms,
            "success": success,
        })

        self._recent_events.appendleft({
            "timestamp": attempt.timestamp,
            "job_id": job.id,
            "host": host,
            "attempt": attempt.attempt_number,
            "status_code": attempt.status_code,
            "latency_ms": attempt.latency_ms,
            "success": success,
            "error": attempt.error_message,
        })

        self._prune_window(now)

    def _prune_window(self, now: float):
        cutoff = now - self.window_seconds
        while self._window_events and self._window_events[0]["ts"] < cutoff:
            self._window_events.popleft()

    @staticmethod
    def _percentile(sorted_vals: List[float], pct: float) -> float:
        if not sorted_vals:
            return 0.0
        idx = (len(sorted_vals) - 1) * (pct / 100.0)
        lower = math.floor(idx)
        upper = math.ceil(idx)
        if lower == upper:
            return round(sorted_vals[int(idx)], 2)
        frac = idx - lower
        return round(sorted_vals[lower] * (1 - frac) + sorted_vals[upper] * frac, 2)

    def snapshot(self) -> TelemetrySnapshot:
        now = time.time()
        self._prune_window(now)

        events = list(self._window_events)
        latencies = sorted(e["latency_ms"] for e in events)
        failures = sum(1 for e in events if not e["success"])
        count = len(events)

        throughput = round(count / self.window_seconds, 2) if count else 0.0
        failure_rate = round((failures / count) * 100.0, 2) if count else 0.0

        host_metrics = {}
        for host, hs in self._host_stats.items():
            lats = sorted(hs["latencies"])
            avg_lat = round(sum(lats) / len(lats), 2) if lats else 0.0
            fail_pct = round((hs["failed"] / hs["total"]) * 100.0, 2) if hs["total"] else 0.0
            host_metrics[host] = {
                "total": hs["total"],
                "success": hs["success"],
                "failed": hs["failed"],
                "failure_rate_pct": fail_pct,
                "avg_latency_ms": avg_lat,
                "p95_latency_ms": self._percentile(lats, 95),
            }

        return TelemetrySnapshot(
            timestamp=now,
            active_workers=self.active_workers,
            queue_counts=self.storage.get_queue_counts(),
            total_processed=self._total_processed,
            throughput_per_sec=throughput,
            p50_latency_ms=self._percentile(latencies, 50),
            p95_latency_ms=self._percentile(latencies, 95),
            overall_failure_rate_pct=failure_rate,
            host_metrics=host_metrics,
            recent_events=list(self._recent_events),
        )


class TelemetryConnectionManager:
    """Manages active WebSocket dashboard subscribers."""

    def __init__(self):
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)

    async def broadcast(self, snapshot: TelemetrySnapshot):
        if not self.active_connections:
            return
        payload = snapshot.model_dump_json()
        dead: List[WebSocket] = []
        for ws in list(self.active_connections):
            try:
                await ws.send_text(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active_connections.discard(ws)


async def telemetry_broadcaster_loop(
    collector: TelemetryCollector,
    manager: TelemetryConnectionManager,
    interval_sec: float = 1.0
):
    """Background task pushing live telemetry snapshots to WebSocket clients."""
    while True:
        try:
            if manager.active_connections:
                await manager.broadcast(collector.snapshot())
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(interval_sec)
