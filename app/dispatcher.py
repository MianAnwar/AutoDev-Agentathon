import asyncio
import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import or_, select
from temporalio.client import Client

from app.db import SessionFactory
from app.models import Run, RunEvent, WorkflowOutbox
from app.temporal.workflows import RepositoryChangeWorkflow

logger = logging.getLogger("patchwork.outbox")


async def _claim_batch(limit: int = 20) -> list[dict]:
    now = datetime.now(UTC)
    stale_before = now - timedelta(minutes=2)
    async with SessionFactory() as session:
        query = (
            select(WorkflowOutbox)
            .where(
                WorkflowOutbox.available_at <= now,
                or_(WorkflowOutbox.status == "pending", WorkflowOutbox.locked_at < stale_before),
            )
            .order_by(WorkflowOutbox.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        rows = list((await session.scalars(query)).all())
        result = []
        for row in rows:
            row.status = "dispatching"
            row.locked_at = now
            result.append(
                {
                    "id": row.id,
                    "run_id": row.run_id,
                    "event_type": row.event_type,
                    "payload": row.payload,
                    "attempts": row.attempts,
                }
            )
        await session.commit()
        return result


async def _finish_item(item: dict, error: Exception | None = None) -> None:
    now = datetime.now(UTC)
    async with SessionFactory() as session:
        row = await session.get(WorkflowOutbox, item["id"])
        if row is None:
            return
        if error is None:
            row.status = "dispatched"
            row.locked_at = None
            row.last_error_code = None
            if item["event_type"] == "cancel_workflow":
                run = await session.get(Run, item["run_id"])
                if run and run.status == "cancellation_requested":
                    run.status = "cancelled"
                    run.current_stage = "cancelled"
                    run.updated_at = now
                    session.add(
                        RunEvent(
                            run_id=run.id,
                            stage="cancelled",
                            level="WARN",
                            actor="workflow",
                            trace_id=run.trace_id,
                            event_type="run.cancelled",
                            message="Workflow cancellation was delivered.",
                            details={},
                        )
                    )
        else:
            row.status = "pending"
            row.attempts += 1
            row.locked_at = None
            row.last_error_code = type(error).__name__[:80]
            delay = min(300, 2 ** min(row.attempts, 8))
            row.available_at = now + timedelta(seconds=delay)
        await session.commit()


async def _dispatch(client: Client, item: dict) -> None:
    payload = item["payload"]
    if item["event_type"] == "start_workflow":
        try:
            await client.start_workflow(
                RepositoryChangeWorkflow.run,
                payload["workflow_input"],
                id=payload["workflow_id"],
                task_queue=payload["workflow_input"]["task_queue"],
            )
        except Exception as exc:
            if type(exc).__name__ != "WorkflowAlreadyStartedError":
                raise
    elif item["event_type"] == "signal_approval":
        handle = client.get_workflow_handle(payload["workflow_id"])
        await handle.signal(RepositoryChangeWorkflow.submit_approval, payload["decision"])
    elif item["event_type"] == "cancel_workflow":
        handle = client.get_workflow_handle(payload["workflow_id"])
        await handle.cancel()
    else:
        raise ValueError("Unknown workflow outbox event")


async def dispatch_outbox(client: Client) -> None:
    while True:
        try:
            items = await _claim_batch()
        except Exception as exc:
            logger.error("workflow_outbox_claim_failed error_type=%s", type(exc).__name__)
            await asyncio.sleep(2)
            continue
        if not items:
            await asyncio.sleep(0.7)
            continue
        for item in items:
            try:
                await _dispatch(client, item)
            except Exception as exc:
                if type(exc).__name__ in {"WorkflowNotFoundError", "WorkflowExecutionAlreadyCompletedError"}:
                    async with SessionFactory() as session:
                        run = await session.get(Run, item["run_id"])
                        terminal = run is None or run.status in {
                            "completed", "failed", "cancelled", "approval_expired", "changes_requested"
                        }
                        start_status = await session.scalar(
                            select(WorkflowOutbox.status)
                            .where(
                                WorkflowOutbox.run_id == item["run_id"],
                                WorkflowOutbox.event_type == "start_workflow",
                            )
                            .order_by(WorkflowOutbox.created_at)
                            .limit(1)
                        )
                        cancellation_closed = (
                            item["event_type"] == "cancel_workflow"
                            and run is not None
                            and run.status == "cancellation_requested"
                            and start_status == "dispatched"
                        )
                    if terminal or cancellation_closed:
                        await _finish_item(item)
                        continue
                logger.warning(
                    "workflow_outbox_delivery_failed event_type=%s run_id=%s error_type=%s",
                    item["event_type"],
                    item["run_id"],
                    type(exc).__name__,
                )
                await _finish_item(item, exc)
            else:
                await _finish_item(item)
