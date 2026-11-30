import asyncio
import logging
import os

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
    verify_patch,
)
from app.temporal.workflows import RepositoryChangeWorkflow


async def run_worker() -> None:
    settings = get_settings()
    configure_tracing("patchwork-worker")
    if settings.app_env == "demo":
        logging.getLogger("patchwork.worker").info(
            "temporal_worker_disabled mode=demo reason=demo_api_runs_are_request_scoped"
        )
        health_server = await asyncio.start_server(_handle_health_request, "0.0.0.0", 1234)
        async with health_server:
            await health_server.serve_forever()
        return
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
            *([verify_patch] if settings.sandbox_task_queue == settings.temporal_task_queue else []),
        ],
        max_concurrent_activities=8,
        max_concurrent_workflow_tasks=100,
    )
    health_server = None
    if os.environ.get("PATCHWORK_DAEMON_HEALTH") == "1":
        health_server = await asyncio.start_server(_handle_health_request, "0.0.0.0", 1234)
    try:
        await worker.run()
    finally:
        if health_server:
            health_server.close()
            await health_server.wait_closed()
        dispatcher.cancel()
        janitor.cancel()
        try:
            await asyncio.gather(dispatcher, janitor, return_exceptions=True)
        except asyncio.CancelledError:
            pass


async def _handle_health_request(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=1)
        healthy = request_line.split(b" ", 2)[:2] == [b"GET", b"/health"]
        status = b"200 OK" if healthy else b"404 Not Found"
        await reader.readuntil(b"\r\n\r\n")
        writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
    except (TimeoutError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()
        await writer.wait_closed()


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
