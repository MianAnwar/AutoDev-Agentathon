import asyncio
import logging

from temporalio.worker import Worker

from app.config import get_settings
from app.dispatcher import dispatch_outbox
from app.services.observability import configure_tracing
from app.services.repository import delete_stale_workspaces
from app.services.temporal_client import connect_temporal
from app.temporal.activities import (
    cleanup_workspace,
    create_plan,
    diagnose_request,
    finish_run,
    implement_plan,
    mark_run_failed,
    prepare_workspace,
    publish_pull_request,
    record_approval,
    scout_repository,
)
from app.temporal.workflows import RepositoryChangeWorkflow


async def run_worker() -> None:
    settings = get_settings()
    configure_tracing("patchwork-worker")
    client = await connect_temporal(settings)
    dispatcher = asyncio.create_task(dispatch_outbox(client), name="workflow-outbox-dispatcher")
    janitor = asyncio.create_task(run_workspace_janitor(), name="workspace-janitor")
    worker = Worker(
        client,
        task_queue=settings.temporal_task_queue,
        workflows=[RepositoryChangeWorkflow],
        activities=[
            prepare_workspace,
            scout_repository,
            diagnose_request,
            create_plan,
            record_approval,
            implement_plan,
            publish_pull_request,
            cleanup_workspace,
            finish_run,
            mark_run_failed,
        ],
        max_concurrent_activities=16,
        max_concurrent_workflow_tasks=100,
    )
    try:
        await worker.run()
    finally:
        dispatcher.cancel()
        janitor.cancel()
        try:
            await asyncio.gather(dispatcher, janitor, return_exceptions=True)
        except asyncio.CancelledError:
            pass


async def run_workspace_janitor() -> None:
    while True:
        try:
            removed = await asyncio.to_thread(delete_stale_workspaces)
            if removed:
                logging.getLogger("patchwork.janitor").info("stale_workspaces_removed count=%d", removed)
        except Exception as exc:
            logging.getLogger("patchwork.janitor").warning(
                "workspace_janitor_failed error_type=%s", type(exc).__name__
            )
        await asyncio.sleep(1800)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
