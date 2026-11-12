import asyncio
import os
import time
import uvicorn
import httpx

from relaycore.config import settings
from relaycore.ingestion import app as ingestion_app
from relaycore.mock_receiver import mock_app


async def run_simulation():
    """
    Boots both the RelayCore Ingestion/Worker server (port 8000) and
    the Mock Webhook Receiver (port 9000), then runs an automated
    end-to-end verification scenario.
    """
    os.environ["RELAYCORE_EMBED_WORKERS"] = "true"

    ingest_cfg = uvicorn.Config(
        ingestion_app, host=settings.HOST, port=settings.PORT, log_level="warning"
    )
    receiver_cfg = uvicorn.Config(
        mock_app, host=settings.HOST, port=settings.RECEIVER_PORT, log_level="warning"
    )

    ingest_srv = uvicorn.Server(ingest_cfg)
    receiver_srv = uvicorn.Server(receiver_cfg)

    ingest_task = asyncio.create_task(ingest_srv.serve())
    receiver_task = asyncio.create_task(receiver_srv.serve())

    await asyncio.sleep(1.5)
    base_url = f"http://{settings.HOST}:{settings.PORT}"
    recv_url = f"http://{settings.HOST}:{settings.RECEIVER_PORT}"

    print("\n=== RelayCore Live Simulation ===")
    print(f"Dashboard:     {base_url}/dashboard")
    print(f"Ingestion API: {base_url}/api/v1/jobs")
    print(f"Mock Receiver: {recv_url}/webhook\n")

    async with httpx.AsyncClient() as client:
        # 1. Healthy burst
        print("[1/4] Injecting 10 healthy IoT sensor events...")
        for i in range(10):
            await client.post(
                f"{base_url}/api/v1/jobs",
                json={
                    "target_url": f"{recv_url}/webhook",
                    "payload": {"device": f"enocean-stm-{i:02d}", "temp_c": 21.5 + i * 0.2},
                    "idempotency_key": f"sim-healthy-{i}-{int(time.time())}",
                    "priority": 2,
                },
            )
        await asyncio.sleep(2.0)

        # 2. Flaky receiver -> triggers backoff & retries
        print("[2/4] Setting Mock Receiver to 100% failure to trigger Backoff & DLQ...")
        await client.post(
            f"{recv_url}/config",
            json={"failure_rate_pct": 100.0, "latency_ms": 10.0, "require_valid_hmac": True},
        )
        dlq_res = await client.post(
            f"{base_url}/api/v1/jobs",
            json={
                "target_url": f"{recv_url}/webhook",
                "payload": {"device": "enocean-critical-alarm", "alert": "overheat"},
                "idempotency_key": f"sim-dlq-{int(time.time())}",
                "max_retries": 2,
                "priority": 3,
            },
        )
        dlq_job_id = dlq_res.json()["id"]
        await asyncio.sleep(3.5)

        # 3. Inspect DLQ & restore receiver
        dlq_list = (await client.get(f"{base_url}/api/v1/dlq")).json()
        print(f"[3/4] DLQ count: {len(dlq_list)} (expected >= 1)")

        print("[4/4] Restoring Mock Receiver to healthy and replaying DLQ...")
        await client.post(
            f"{recv_url}/config",
            json={"failure_rate_pct": 0.0, "latency_ms": 10.0, "require_valid_hmac": True},
        )
        replay_res = await client.post(
            f"{base_url}/api/v1/dlq/replay",
            json={"job_ids": [dlq_job_id]},
        )
        print("Replay response:", replay_res.json())
        await asyncio.sleep(2.0)

        metrics = (await client.get(f"{base_url}/api/v1/metrics")).json()
        recv_stats = (await client.get(f"{recv_url}/stats")).json()
        print("\n=== Final Simulation Metrics ===")
        print("Queue Counts:  ", metrics["queue_counts"])
        print("Receiver Stats:", recv_stats)

    ingest_srv.should_exit = True
    receiver_srv.should_exit = True
    await asyncio.gather(ingest_task, receiver_task, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(run_simulation())
