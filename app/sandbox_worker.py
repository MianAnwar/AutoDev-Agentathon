"""Dedicated Temporal worker for container-isolated verification activities."""

import asyncio
import logging

from temporalio.worker import Worker

from app.config import get_settings
from app.services.observability import configure_tracing
from app.services.temporal_client import connect_temporal
from app.temporal.activities import verify_patch


async def run_sandbox_worker() -> None:
    settings = get_settings()
    configure_tracing("patchwork-sandbox-worker")
    client = await connect_temporal(settings)
    worker = Worker(
        client,
        task_queue=settings.sandbox_task_queue,
        activities=[verify_patch],
        max_concurrent_activities=4,
        max_concurrent_workflow_tasks=1,
    )
    await worker.run()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_sandbox_worker())


if __name__ == "__main__":
    main()
