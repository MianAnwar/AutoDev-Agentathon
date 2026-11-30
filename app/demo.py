"""Single-user, request-scoped workflow for the Vercel evaluation demo."""

import asyncio
import hashlib
import io
import json
import logging
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from uuid import uuid4

import jwt
from fastapi import APIRouter, HTTPException, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from app.config import get_settings
from app.schemas import RunCreate
from app.services.agents import (
    DiagnosisResult,
    PlanResult,
    ScoutResult,
    diagnostician_agent,
    implementer_agent,
    planner_agent,
    repo_scout_agent,
)
from app.services.demo_patch import apply_demo_patch
from app.services.github import GitHubError, github_app
from app.services.litellm import LLMError
from app.services.repository import (
    RepositoryError,
    delete_workspace,
    repository_index,
    selected_file_context,
    verify_demo_in_process,
    workspace_for,
)
logger = logging.getLogger("patchwork.demo")
router = APIRouter(prefix="/v1/demo", tags=["hackathon demo"])
_MAX_SOURCE_BYTES = 75 * 1024 * 1024
_MAX_FILES = 3000


class DemoApprovalRequest(BaseModel):
    state_token: str = Field(min_length=20, max_length=100_000)
    plan_hash: str = Field(pattern=r"^[a-f0-9]{64}$")


def _repo_slug(repo_url: str) -> str:
    parts = repo_url.removeprefix("https://github.com/").split("/")
    return f"{parts[0]}/{parts[1]}"


def _plan_hash(plan: PlanResult) -> str:
    content = json.dumps(plan.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def _plan_markdown(plan: PlanResult, diagnosis: DiagnosisResult, source_commit: str) -> str:
    changes = "\n".join(
        f"- **{change.action}** `{change.path}` — {change.rationale}" for change in plan.changes
    )
    tests = "\n".join(f"- {item}" for item in plan.test_plan)
    risks = "\n".join(f"- {item}" for item in plan.risks) or "- None reported"
    evidence = "\n".join(f"- {item}" for item in diagnosis.evidence)
    return (
        f"# {plan.pr_title}\n\n"
        f"## Diagnosis\n\n{diagnosis.root_cause}\n\n"
        f"## Evidence\n\n{evidence}\n\n"
        f"## Proposed changes\n\n{changes}\n\n"
        f"## Verification plan\n\n{tests}\n\n"
        f"## Risks\n\n{risks}\n\n"
        f"Source commit: `{source_commit}`\n"
    )


def _extract_archive(archive_bytes: bytes, destination: Path) -> None:
    if len(archive_bytes) > 50 * 1024 * 1024:
        raise RepositoryError("Repository archive exceeds the 50 MB demo limit")
    delete_workspace(destination.name)
    root = destination.resolve()
    root.mkdir(parents=True, exist_ok=True)
    source_total = 0
    file_total = 0
    try:
        with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
            for member in archive:
                parts = PurePosixPath(member.name).parts
                if len(parts) < 2:
                    continue
                relative_parts = parts[1:]
                if any(part in {"", ".", ".."} for part in relative_parts):
                    raise RepositoryError("Repository archive contains an unsafe path")
                if member.isdir():
                    continue
                if not member.isfile():
                    continue
                source_total += member.size
                file_total += 1
                if source_total > _MAX_SOURCE_BYTES or file_total > _MAX_FILES:
                    raise RepositoryError("Repository exceeds the demo source size or file-count limit")
                relative = Path(*relative_parts)
                path = (root / relative).resolve()
                if not path.is_relative_to(root):
                    raise RepositoryError("Repository archive escaped its workspace")
                extracted = archive.extractfile(member)
                if extracted is None:
                    continue
                path.parent.mkdir(parents=True, exist_ok=True)
                content = extracted.read(member.size + 1)
                if len(content) != member.size:
                    raise RepositoryError("Repository archive entry size did not match its header")
                path.write_bytes(content)
                if member.mode & 0o111:
                    path.chmod(0o755)
    except (tarfile.TarError, OSError) as exc:
        delete_workspace(destination.name)
        raise RepositoryError("Could not safely unpack the pinned repository snapshot") from exc


async def _load_snapshot(run_id: str, repo_slug: str, source_commit: str) -> Path:
    archive = await github_app.download_demo_archive(repo_slug, source_commit)
    workspace = workspace_for(run_id)
    await asyncio.to_thread(_extract_archive, archive, workspace)
    return workspace


def _state_secret() -> bytes:
    """Use a dedicated signing key so GitHub credential rotation does not invalidate plans."""
    secret = get_settings().demo_state_secret
    if secret is None:
        raise RuntimeError("DEMO_STATE_SECRET is required")
    return secret.get_secret_value().encode("utf-8")


def _issue_state_token(
    *,
    run_id: str,
    repo_slug: str,
    repo_url: str,
    request_text: str,
    request_type: str,
    source_commit: str,
    default_branch: str,
    scout: ScoutResult,
    diagnosis: DiagnosisResult,
    plan: PlanResult,
    plan_hash: str,
) -> str:
    settings = get_settings()
    now = datetime.now(UTC)
    payload = {
        "iss": "patchwork-demo",
        "aud": "patchwork-demo-approval",
        "iat": now,
        "exp": now + timedelta(seconds=settings.demo_state_ttl_seconds),
        "run_id": run_id,
        "repo_slug": repo_slug,
        "repo_url": repo_url,
        "request_text": request_text,
        "request_type": request_type,
        "source_commit": source_commit,
        "default_branch": default_branch,
        "scout": scout.model_dump(mode="json"),
        "diagnosis": diagnosis.model_dump(mode="json"),
        "plan": plan.model_dump(mode="json"),
        "plan_hash": plan_hash,
    }
    return jwt.encode(payload, _state_secret(), algorithm="HS256")


def _read_state_token(token: str) -> dict:
    try:
        return jwt.decode(
            token,
            _state_secret(),
            algorithms=["HS256"],
            issuer="patchwork-demo",
            audience="patchwork-demo-approval",
            options={"require": ["exp", "iat", "run_id", "plan_hash", "source_commit"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise HTTPException(status.HTTP_410_GONE, "Plan token expired; start a new run") from exc
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid plan token") from exc


def _frame(event: str, payload: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"


def _streaming_response(content) -> StreamingResponse:
    return StreamingResponse(
        content,
        media_type="text/event-stream",
        headers={"Cache-Control": "private, no-store, no-transform", "X-Accel-Buffering": "no"},
    )


def _usage_summary(*usage_records: dict) -> dict[str, int | float]:
    calls = len(usage_records)
    tokens = sum(int(item.get("total_tokens") or 0) for item in usage_records)
    spend = sum(float(item.get("cost_usd") or 0) for item in usage_records)
    return {"calls": calls, "tokens": tokens, "spend_usd": round(spend, 6)}


@router.post("/runs", status_code=status.HTTP_200_OK)
async def create_demo_run(payload: RunCreate):
    settings = get_settings()
    if settings.app_env != "demo":
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Demo workflow is not enabled")
    return _streaming_response(_create_demo_run_stream(payload))


async def _create_demo_run_stream(payload: RunCreate):
    run_id = str(uuid4())
    repo_slug = _repo_slug(payload.repo_url)
    current_stage = "intake"
    usage_records: list[dict] = []
    try:
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": "Request accepted."})

        current_stage = "repository_checkout"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Resolving the public repository and pinning its source commit."})
        source = await github_app.demo_repository_snapshot(repo_slug)
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": f"Fetching source snapshot at {source['source_commit'][:7]} into the FastAPI service workspace."})
        await _load_snapshot(run_id, repo_slug, source["source_commit"])
        paths = repository_index(run_id)
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": f"Loaded {len(paths)} repository files at commit {source['source_commit'][:7]}."})

        current_stage = "repo_scout"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Repo scout is selecting relevant files."})
        scout, scout_usage = await repo_scout_agent.run(payload.request, payload.request_type.value, paths)
        usage_records.append(scout_usage)
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": scout.repository_summary, "details": {"selected_files": scout.relevant_paths}})

        repo_context = selected_file_context(run_id, scout.relevant_paths)
        current_stage = "diagnosis"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Diagnostician is tracing the request to source evidence."})
        diagnosis, diagnosis_usage = await diagnostician_agent.run(
            payload.request, payload.request_type.value, scout, repo_context
        )
        usage_records.append(diagnosis_usage)
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": diagnosis.root_cause, "details": {"confidence": diagnosis.confidence, "evidence": diagnosis.evidence}})

        current_stage = "planning"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Planner is proposing a bounded, reviewable change."})
        plan, plan_usage = await planner_agent.run(
            payload.request, payload.request_type.value, scout, diagnosis, repo_context
        )
        usage_records.append(plan_usage)
        plan_hash = _plan_hash(plan)
        token = _issue_state_token(
            run_id=run_id,
            repo_slug=repo_slug,
            repo_url=payload.repo_url,
            request_text=payload.request,
            request_type=payload.request_type.value,
            source_commit=source["source_commit"],
            default_branch=source["default_branch"],
            scout=scout,
            diagnosis=diagnosis,
            plan=plan,
            plan_hash=plan_hash,
        )
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": plan.summary, "details": {"files": [change.path for change in plan.changes]}})
        yield _frame("progress", {"stage": "approval", "status": "waiting", "message": "Plan is ready. Review and approve it to continue."})
        logger.info("demo_run_waiting_approval run_id=%s repo=%s source_commit=%s", run_id, repo_slug, source["source_commit"])
        yield _frame("result", {
            "run_id": run_id,
            "status": "awaiting_approval",
            "repo_slug": repo_slug,
            "source_commit": source["source_commit"],
            "default_branch": source["default_branch"],
            "plan_hash": plan_hash,
            "diagnosis": diagnosis.model_dump(mode="json"),
            "plan": plan.model_dump(mode="json"),
            "plan_markdown": _plan_markdown(plan, diagnosis, source["source_commit"]),
            "metrics": _usage_summary(*usage_records),
            "state_token": token,
        })
    except (GitHubError, LLMError, RepositoryError) as exc:
        logger.warning("demo_run_failed run_id=%s repo=%s stage=%s error_type=%s", run_id, repo_slug, current_stage, type(exc).__name__)
        yield _frame("error", {"stage": current_stage, "message": f"Workflow stopped during {current_stage.replace('_', ' ')} ({type(exc).__name__}). See server logs for details."})
    except Exception as exc:
        logger.exception("demo_run_unexpected_failure run_id=%s repo=%s stage=%s", run_id, repo_slug, current_stage)
        yield _frame("error", {"stage": current_stage, "message": f"Unexpected workflow error ({type(exc).__name__}). See server logs for details."})
    finally:
        try:
            delete_workspace(run_id)
        except OSError:
            logger.warning("demo_workspace_cleanup_failed run_id=%s", run_id)


@router.post("/runs/{run_id}/approve", status_code=status.HTTP_200_OK)
async def approve_demo_run(
    run_id: str,
    payload: DemoApprovalRequest,
):
    settings = get_settings()
    if settings.app_env != "demo":
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Demo workflow is not enabled")
    state = _read_state_token(payload.state_token)
    if state.get("run_id") != run_id:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "Run ID does not match the signed plan")
    if state.get("plan_hash") != payload.plan_hash:
        raise HTTPException(status.HTTP_409_CONFLICT, "Approval refers to a stale or modified plan")
    logger.info("demo_approval_decision run_id=%s decision=approve", run_id)
    return _streaming_response(_approve_demo_run_stream(run_id, payload, state))


async def _approve_demo_run_stream(run_id: str, payload: DemoApprovalRequest, state: dict):
    repo_slug = state["repo_slug"]
    current_stage = "approval"
    workspace: Path | None = None
    usage_records: list[dict] = []
    try:
        yield _frame("progress", {"stage": "approval", "status": "completed", "message": "Plan approved. Continuing with the exact pinned source commit."})
        plan = PlanResult.model_validate(state["plan"])
        diagnosis = DiagnosisResult.model_validate(state["diagnosis"])
        scout = ScoutResult.model_validate(state["scout"])

        current_stage = "implementation"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Implementer is creating a patch limited to approved paths."})
        workspace = await _load_snapshot(run_id, repo_slug, state["source_commit"])
        repo_context = selected_file_context(run_id, scout.relevant_paths)
        implementation, implementation_usage = await implementer_agent.run(
            state["request_text"], plan, diagnosis, repo_context
        )
        usage_records.append(implementation_usage)
        changed_files = apply_demo_patch(workspace, implementation.patch, plan)
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": f"Applied the approved patch to {len(changed_files)} planned file(s).", "details": {"files": list(changed_files)}})

        current_stage = "verification"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Checking changed files without executing repository code."})
        verification = verify_demo_in_process(run_id, changed_files)
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": verification})

        current_stage = "pull_request"
        yield _frame("progress", {"stage": current_stage, "status": "running", "message": "Publishing the approved change through the GitHub App."})
        pull_request = await github_app.create_demo_pull_request(
            run_id=run_id,
            repo_slug=repo_slug,
            source_commit=state["source_commit"],
            default_branch=state["default_branch"],
            plan=state["plan"],
            changed_files=changed_files,
            workspace=workspace,
            verification=verification,
        )
        yield _frame("progress", {"stage": current_stage, "status": "completed", "message": f"Draft pull request opened: {pull_request['url']}"})
        logger.info(
            "demo_run_completed run_id=%s repo=%s branch=%s source_commit=%s",
            run_id,
            repo_slug,
            pull_request["branch"],
            state["source_commit"],
        )
        yield _frame("result", {
            "run_id": run_id,
            "status": "completed",
            "repo_slug": repo_slug,
            "source_commit": state["source_commit"],
            "branch": pull_request["branch"],
            "commit": pull_request["commit"],
            "pull_request_url": pull_request["url"],
            "verification": verification,
            "patch": implementation.patch,
            "metrics": _usage_summary(*usage_records),
        })
    except (GitHubError, LLMError, RepositoryError) as exc:
        logger.warning("demo_approval_failed run_id=%s repo=%s stage=%s error_type=%s", run_id, repo_slug, current_stage, type(exc).__name__)
        yield _frame("error", {"stage": current_stage, "message": f"Workflow stopped during {current_stage.replace('_', ' ')} ({type(exc).__name__}). See server logs for details."})
    except Exception as exc:
        logger.exception("demo_approval_unexpected_failure run_id=%s repo=%s stage=%s", run_id, repo_slug, current_stage)
        yield _frame("error", {"stage": current_stage, "message": f"Unexpected workflow error ({type(exc).__name__}). See server logs for details."})
    finally:
        if workspace is not None:
            try:
                delete_workspace(run_id)
            except OSError:
                logger.warning("demo_workspace_cleanup_failed run_id=%s", run_id)
