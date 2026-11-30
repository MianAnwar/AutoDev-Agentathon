import asyncio
import hashlib
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import desc, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from app.config import get_settings
from app.db import engine, get_session
from app.models import Artifact, Run, RunEvent, WorkflowOutbox
from app.schemas import ApprovalRequest, RunAccepted, RunCreate, RunView
from app.security import require_requester, require_reviewer
from app.services.artifacts import artifact_store
from app.services.observability import configure_tracing, instrument_fastapi

logger = logging.getLogger("patchwork.api")
settings = get_settings()
tracer_provider = configure_tracing("patchwork-api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await engine.dispose()


app = FastAPI(
    title="Patchwork Agent Workflow API",
    version="0.1.0",
    description="Durable, human-approved repository change workflows.",
    lifespan=lifespan,
)
instrument_fastapi(app, tracer_provider)
router = APIRouter(prefix="/v1")


def _run_idempotency_hash(payload: RunCreate) -> str:
    canonical = json.dumps(payload.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def _write_event(
    session: AsyncSession,
    *,
    run: Run,
    stage: str,
    event_type: str,
    message: str,
    actor: str,
    level: str = "INFO",
    details: dict | None = None,
) -> None:
    session.add(
        RunEvent(
            run_id=run.id,
            stage=stage,
            event_type=event_type,
            message=message,
            actor=actor,
            trace_id=run.trace_id,
            level=level,
            details=details or {},
        )
    )


def _run_view(run: Run, artifacts: list[Artifact], events: list[RunEvent]) -> RunView:
    return RunView.model_validate(
        {
            "id": run.id,
            "repo_url": run.repo_url,
            "repo_slug": run.repo_slug,
            "created_by": run.created_by,
            "request_text": run.request_text,
            "request_type": run.request_type,
            "status": run.status,
            "current_stage": run.current_stage,
            "source_commit": run.source_commit,
            "default_branch": run.default_branch,
            "proposed_branch": run.proposed_branch,
            "plan_hash": run.plan_hash,
            "plan_revision": run.plan_revision,
            "approval_decision": run.approval_decision,
            "reviewed_by": run.reviewed_by,
            "approved_by": run.approved_by,
            "approved_at": run.approved_at,
            "pull_request_url": run.pull_request_url,
            "failure_code": run.failure_code,
            "failure_message": run.failure_message,
            "trace_id": run.trace_id,
            "created_at": run.created_at,
            "updated_at": run.updated_at,
            "artifacts": artifacts,
            "events": events,
        }
    )


@router.post("/runs", response_model=RunAccepted, status_code=status.HTTP_202_ACCEPTED)
async def create_run(
    payload: RunCreate,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=200),
    actor: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> RunAccepted:
    request_hash = _run_idempotency_hash(payload)
    idem = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None
    if idem:
        existing = await session.scalar(select(Run).where(Run.idempotency_key == idem))
        if existing:
            if existing.request_hash != request_hash:
                raise HTTPException(status.HTTP_409_CONFLICT, "Idempotency-Key was already used for a different request")
            response.headers["Idempotent-Replay"] = "true"
            return RunAccepted(
                run_id=existing.id,
                status=existing.status,
                workflow_id=existing.workflow_id,
                status_url=f"/v1/runs/{existing.id}",
                events_url=f"/v1/runs/{existing.id}/events",
            )

    parts = payload.repo_url.removeprefix("https://github.com/").split("/")
    repo_slug = f"{parts[0]}/{parts[1]}"
    run_id = str(uuid4())
    workflow_id = f"repo-change-{run_id}"
    trace_id = f"tr_{uuid4().hex[:24]}"
    now = datetime.now(UTC)
    run = Run(
        id=run_id,
        workflow_id=workflow_id,
        repo_url=payload.repo_url,
        repo_slug=repo_slug,
        created_by=actor,
        request_text=payload.request,
        request_type=payload.request_type.value,
        status="queued",
        current_stage="intake",
        idempotency_key=idem,
        request_hash=request_hash,
        trace_id=trace_id,
        created_at=now,
        updated_at=now,
    )
    session.add(run)
    await _write_event(
        session,
        run=run,
        stage="intake",
        event_type="run.accepted",
        message="Request validated and accepted for asynchronous processing.",
        actor=actor,
        details={"request_type": payload.request_type.value, "repo_slug": repo_slug},
    )
    session.add(
        WorkflowOutbox(
            run_id=run_id,
            event_type="start_workflow",
            available_at=datetime.now(UTC),
            payload={
                "workflow_id": workflow_id,
                "workflow_input": {
                    "run_id": run_id,
                    "task_queue": settings.temporal_task_queue,
                    "sandbox_task_queue": settings.sandbox_task_queue,
                    "approval_timeout_hours": settings.approval_timeout_hours,
                    "max_plan_revisions": settings.max_plan_revisions,
                },
            },
        )
    )
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        if idem:
            existing = await session.scalar(select(Run).where(Run.idempotency_key == idem))
            if existing and existing.request_hash == request_hash:
                response.headers["Idempotent-Replay"] = "true"
                return RunAccepted(
                    run_id=existing.id,
                    status=existing.status,
                    workflow_id=existing.workflow_id,
                    status_url=f"/v1/runs/{existing.id}",
                    events_url=f"/v1/runs/{existing.id}/events",
                )
        raise HTTPException(status.HTTP_409_CONFLICT, "Run could not be recorded due to a conflicting request")
    response.headers["Location"] = f"/v1/runs/{run_id}"
    return RunAccepted(
        run_id=run_id,
        status="queued",
        workflow_id=workflow_id,
        status_url=f"/v1/runs/{run_id}",
        events_url=f"/v1/runs/{run_id}/events",
    )


@router.get("/runs/{run_id}", response_model=RunView)
async def get_run(
    run_id: str,
    _: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> RunView:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")
    artifacts = list(
        (await session.scalars(select(Artifact).where(Artifact.run_id == run_id).order_by(Artifact.created_at))).all()
    )
    events = list(
        (
            await session.scalars(
                select(RunEvent).where(RunEvent.run_id == run_id).order_by(RunEvent.id).limit(250)
            )
        ).all()
    )
    return _run_view(run, artifacts, events)


@router.get("/runs", response_model=list[RunView])
async def list_runs(
    limit: int = Query(default=25, ge=1, le=100),
    _: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> list[RunView]:
    runs = list((await session.scalars(select(Run).order_by(desc(Run.created_at)).limit(limit))).all())
    result = []
    for run in runs:
        artifacts = list(
            (await session.scalars(select(Artifact).where(Artifact.run_id == run.id).order_by(Artifact.created_at))).all()
        )
        result.append(_run_view(run, artifacts, []))
    return result


@router.post("/runs/{run_id}/approval", response_model=RunView)
async def decide_approval(
    run_id: str,
    payload: ApprovalRequest,
    actor: str = Depends(require_reviewer),
    session: AsyncSession = Depends(get_session),
) -> RunView:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")
    if settings.approval_require_separation and actor == run.created_by:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "The requester cannot approve their own run")
    if run.plan_hash != payload.plan_hash:
        raise HTTPException(status.HTTP_409_CONFLICT, "Approval refers to a stale plan revision")
    if run.status not in {"awaiting_approval", "approval_received"}:
        raise HTTPException(status.HTTP_409_CONFLICT, f"Run is not waiting for approval (status={run.status})")
    if run.status == "approval_received":
        if run.approval_decision != payload.decision.value or run.reviewed_by != actor:
            raise HTTPException(status.HTTP_409_CONFLICT, "A different approval decision is already recorded")
    else:
        run.status = "approval_received"
        run.approval_decision = payload.decision.value
        run.reviewed_by = actor
        if payload.decision == "approve":
            run.approved_by = actor
            run.approved_at = datetime.now(UTC)
        run.updated_at = datetime.now(UTC)
        await _write_event(
            session,
            run=run,
            stage="approval",
            event_type="approval.submitted",
            message="Reviewer decision was recorded and queued for workflow delivery.",
            actor=actor,
            details={"decision": payload.decision.value, "plan_hash": payload.plan_hash},
        )
    decision = {
        "decision": payload.decision.value,
        "plan_hash": payload.plan_hash,
        "plan_revision": run.plan_revision,
        "reviewer_id": actor,
        "notes": payload.notes,
    }
    session.add(
        WorkflowOutbox(
            run_id=run_id,
            event_type="signal_approval",
            available_at=datetime.now(UTC),
            payload={"workflow_id": run.workflow_id, "decision": decision},
        )
    )
    await session.commit()
    artifacts = list((await session.scalars(select(Artifact).where(Artifact.run_id == run_id))).all())
    events = list((await session.scalars(select(RunEvent).where(RunEvent.run_id == run_id).order_by(RunEvent.id))).all())
    return _run_view(run, artifacts, events)


@router.post("/runs/{run_id}/cancel", response_model=RunView)
async def cancel_run(
    run_id: str,
    actor: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> RunView:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")
    if run.status in {"completed", "failed", "cancelled", "approval_expired", "changes_requested"}:
        raise HTTPException(status.HTTP_409_CONFLICT, "Run is already in a terminal state")
    session.add(
        WorkflowOutbox(
            run_id=run_id,
            event_type="cancel_workflow",
            available_at=datetime.now(UTC),
            payload={"workflow_id": run.workflow_id},
        )
    )
    run.status = "cancellation_requested"
    run.updated_at = datetime.now(UTC)
    await _write_event(
        session,
        run=run,
        stage=run.current_stage,
        event_type="run.cancellation_requested",
        message="Cancellation requested by an authorized operator.",
        actor=actor,
    )
    await session.commit()
    artifacts = list((await session.scalars(select(Artifact).where(Artifact.run_id == run_id))).all())
    events = list((await session.scalars(select(RunEvent).where(RunEvent.run_id == run_id).order_by(RunEvent.id))).all())
    return _run_view(run, artifacts, events)


@router.get("/runs/{run_id}/artifacts/{name}")
async def get_artifact(
    run_id: str,
    name: str,
    _: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> Response:
    artifact = await session.scalar(select(Artifact).where(Artifact.run_id == run_id, Artifact.name == name))
    if artifact is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Artifact not found")
    content = await artifact_store.get(artifact.storage_key)
    if hashlib.sha256(content).hexdigest() != artifact.sha256:
        logger.error("artifact_checksum_mismatch run_id=%s artifact_id=%s", run_id, artifact.id)
        raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, "Artifact integrity check failed")
    return Response(content=content, media_type=artifact.media_type, headers={"ETag": f'"{artifact.sha256}"'})


@router.get("/runs/{run_id}/events")
async def stream_events(
    run_id: str,
    request: Request,
    last_event_id: int | None = Query(default=None, ge=0),
    _: str = Depends(require_requester),
    session: AsyncSession = Depends(get_session),
) -> StreamingResponse:
    if await session.get(Run, run_id) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Run not found")
    await session.close()
    header_cursor = request.headers.get("last-event-id")
    if last_event_id is not None:
        cursor_start = last_event_id
    elif header_cursor:
        try:
            cursor_start = max(0, int(header_cursor))
        except ValueError as exc:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Last-Event-ID must be an integer") from exc
    else:
        cursor_start = 0

    async def event_stream():
        cursor = cursor_start
        while not await request.is_disconnected():
            async with engine.connect() as connection:
                rows = (
                    await connection.execute(
                        select(RunEvent.id, RunEvent.stage, RunEvent.level, RunEvent.actor, RunEvent.event_type,
                               RunEvent.message, RunEvent.details, RunEvent.trace_id, RunEvent.created_at)
                        .where(RunEvent.run_id == run_id, RunEvent.id > cursor)
                        .order_by(RunEvent.id)
                        .limit(100)
                    )
                ).mappings().all()
            for row in rows:
                cursor = row["id"]
                data = {
                    "id": row["id"], "stage": row["stage"], "level": row["level"], "actor": row["actor"],
                    "event_type": row["event_type"], "message": row["message"], "details": row["details"],
                    "trace_id": row["trace_id"], "created_at": row["created_at"].isoformat(),
                }
                yield f"id: {cursor}\nevent: run_event\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
            if not rows:
                yield ": keep-alive\n\n"
                await asyncio.sleep(1)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/health/live")
async def liveness() -> dict[str, str]:
    return {"status": "live"}


@app.get("/health/ready")
async def readiness(session: AsyncSession = Depends(get_session)) -> dict[str, str]:
    if settings.app_env == "demo":
        return {"status": "ready", "mode": "demo"}
    try:
        await session.execute(select(Run.id).limit(1))
    except Exception as exc:
        logger.warning("readiness_database_failed error_type=%s", type(exc).__name__)
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "Database unavailable") from exc
    return {"status": "ready"}


if settings.app_env == "demo":
    from app.demo import router as demo_router

    app.include_router(demo_router)
    if not os.environ.get("VERCEL"):
        app.mount(
            "/",
            StaticFiles(directory=Path(__file__).resolve().parent.parent / "public", html=True),
            name="demo-static",
        )
else:
    app.include_router(router)
