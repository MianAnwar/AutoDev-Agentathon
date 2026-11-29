import asyncio
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select
from temporalio import activity

from app.db import SessionFactory
from app.models import Artifact, Run, RunEvent
from app.services.agents import (
    DiagnosisResult,
    PlanResult,
    ScoutResult,
    diagnostician_agent,
    implementer_agent,
    planner_agent,
    repo_scout_agent,
)
from app.services.artifacts import artifact_store
from app.services.github import github_app
from app.services.repository import (
    RepositoryError,
    apply_patch,
    clone_repository,
    delete_workspace,
    ensure_workspace,
    repository_index,
    selected_file_context,
    verify_in_sandbox,
)
from app.services.observability import traced_activity


async def _event(
    run_id: str,
    *,
    stage: str,
    event_type: str,
    message: str,
    level: str = "INFO",
    actor: str = "workflow",
    details: dict[str, Any] | None = None,
    status: str | None = None,
    failure_code: str | None = None,
    failure_message: str | None = None,
) -> None:
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        run.current_stage = stage
        if status:
            run.status = status
        if failure_code:
            run.failure_code = failure_code[:80]
        if failure_message:
            run.failure_message = failure_message[:2000]
        run.updated_at = datetime.now(UTC)
        session.add(
            RunEvent(
                run_id=run_id,
                stage=stage,
                event_type=event_type,
                message=message[:2000],
                level=level,
                actor=actor,
                trace_id=run.trace_id,
                details=details or {},
            )
        )
        await session.commit()


async def _put_artifact(
    run_id: str,
    name: str,
    content: str,
    *,
    stage: str,
    media_type: str = "text/plain; charset=utf-8",
) -> dict[str, Any]:
    raw = content.encode("utf-8")
    if len(raw) > 2_000_000:
        raise ValueError("Artifact exceeds the 2 MB size limit")
    stored = await artifact_store.put(run_id, name, raw, media_type)
    async with SessionFactory() as session:
        artifact = await session.scalar(select_artifact(run_id, name))
        if artifact is None:
            artifact = Artifact(run_id=run_id, name=name)
            session.add(artifact)
        artifact.media_type = media_type
        artifact.sha256 = stored.sha256
        artifact.size_bytes = stored.size_bytes
        artifact.storage_key = stored.key
        artifact.stage = stage
        await session.commit()
    return {"name": name, "sha256": stored.sha256, "size_bytes": stored.size_bytes}


def select_artifact(run_id: str, name: str):
    return select(Artifact).where(Artifact.run_id == run_id, Artifact.name == name)


async def _ensure_run_workspace(run_id: str) -> Path:
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None or not run.source_commit:
            raise ValueError("Pinned repository metadata is missing")
        repo_url, source_commit = run.repo_url, run.source_commit
    return await ensure_workspace(run_id, repo_url, source_commit)


async def _artifact_content(run_id: str, name: str) -> str:
    async with SessionFactory() as session:
        artifact = await session.scalar(select_artifact(run_id, name))
        if artifact is None:
            raise ValueError(f"Required artifact {name} was not found")
        content = await artifact_store.get(artifact.storage_key)
        if hashlib.sha256(content).hexdigest() != artifact.sha256:
            raise ValueError(f"Artifact integrity check failed for {name}")
        return content.decode("utf-8")


@activity.defn
@traced_activity
async def prepare_workspace(
    run_id: str, pinned_commit: str | None = None, purpose: str = "implementation"
) -> dict[str, str]:
    activity.heartbeat("cloning public repository")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        repo_url = run.repo_url
    result = await clone_repository(run_id, repo_url, pinned_commit)
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        if pinned_commit is None:
            run.source_commit = result["source_commit"]
            run.default_branch = result["default_branch"]
            run.proposed_branch = f"patchwork-{run_id}"
        elif result["source_commit"] != pinned_commit:
            raise RepositoryError("Workspace commit does not match the approved source commit")
        if pinned_commit is None:
            run.status, run.current_stage = "inspecting", "repository_checkout"
        elif purpose == "planning":
            run.status, run.current_stage = "planning", "plan_revision_workspace"
        else:
            run.status, run.current_stage = "implementing", "implementation_workspace"
        run.updated_at = datetime.now(UTC)
        session.add(
            RunEvent(
                run_id=run_id,
                stage=run.current_stage,
                event_type="repository.checked_out",
                actor="repo_worker",
                trace_id=run.trace_id,
                message="Repository checked out in an isolated ephemeral workspace.",
                details={"commit": result["source_commit"], "default_branch": run.default_branch},
            )
        )
        await session.commit()
    return {key: value for key, value in result.items() if key != "workspace"}


@activity.defn
@traced_activity
async def scout_repository(run_id: str) -> dict[str, Any]:
    activity.heartbeat("building repository index")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        task, request_type = run.request_text, run.request_type
    await _ensure_run_workspace(run_id)
    paths = repository_index(run_id)
    scout, usage = await repo_scout_agent.run(task, request_type, paths)
    scout_data = scout.model_dump(mode="json")
    await _put_artifact(run_id, "repository-map.json", json.dumps(scout_data, indent=2), stage="repo_scout", media_type="application/json")
    await _event(
        run_id,
        stage="repo_scout",
        event_type="agent.completed",
        actor="repo_scout",
        message="Repository map prepared from the pinned source commit.",
        details={"candidate_paths": len(scout.relevant_paths), **usage},
    )
    return scout_data


@activity.defn
@traced_activity
async def diagnose_request(run_id: str, scout_data: dict[str, Any]) -> dict[str, Any]:
    activity.heartbeat("diagnosing requested change")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        task, request_type = run.request_text, run.request_type
    await _ensure_run_workspace(run_id)
    scout = ScoutResult.model_validate(scout_data)
    context = selected_file_context(run_id, scout.relevant_paths)
    diagnosis, usage = await diagnostician_agent.run(task, request_type, scout, context)
    diagnosis_data = diagnosis.model_dump(mode="json")
    await _put_artifact(run_id, "diagnosis.json", json.dumps(diagnosis_data, indent=2), stage="diagnosis", media_type="application/json")
    await _event(
        run_id,
        stage="diagnosis",
        event_type="agent.completed",
        actor="diagnostician",
        message="Diagnosis recorded with evidence and uncertainty.",
        details={"confidence": diagnosis.confidence, "affected_paths": len(diagnosis.affected_paths), **usage},
    )
    return diagnosis_data


@activity.defn
@traced_activity
async def create_plan(
    run_id: str,
    scout_data: dict[str, Any],
    diagnosis_data: dict[str, Any],
    revision: int = 1,
    reviewer_notes: str | None = None,
    previous_plan_data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    activity.heartbeat("preparing reviewable implementation plan")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        existing_plan_hash = (
            run.plan_hash
            if run.plan_revision == revision and run.status in {"awaiting_approval", "approval_received"}
            else None
        )
        task, request_type = run.request_text, run.request_type
    if existing_plan_hash:
        existing_plan = json.loads(await _artifact_content(run_id, f"plan-v{revision}.json"))
        return {"plan": existing_plan, "plan_hash": existing_plan_hash, "revision": revision}
    await _ensure_run_workspace(run_id)
    scout = ScoutResult.model_validate(scout_data)
    diagnosis = DiagnosisResult.model_validate(diagnosis_data)
    previous = PlanResult.model_validate(previous_plan_data) if previous_plan_data else None
    context = selected_file_context(run_id, scout.relevant_paths)
    plan, usage = await planner_agent.run(
        task,
        request_type,
        scout,
        diagnosis,
        context,
        reviewer_notes=reviewer_notes,
        previous_plan=previous,
    )
    plan_data = plan.model_dump(mode="json")
    plan_json = json.dumps(plan_data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    plan_hash = hashlib.sha256(plan_json.encode("utf-8")).hexdigest()
    filename = f"plan-v{revision}.json"
    await _put_artifact(run_id, filename, json.dumps(plan_data, indent=2, ensure_ascii=False), stage="planning", media_type="application/json")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        run.plan_hash = plan_hash
        run.plan_revision = revision
        run.status = "awaiting_approval"
        run.current_stage = "approval"
        run.updated_at = datetime.now(UTC)
        session.add(
            RunEvent(
                run_id=run_id,
                stage="planning",
                event_type="approval.required",
                actor="planner",
                trace_id=run.trace_id,
                level="WARN",
                message="Implementation remains blocked until a reviewer approves this plan revision.",
                details={"plan_revision": revision, "plan_hash": plan_hash, "change_count": len(plan.changes), **usage},
            )
        )
        await session.commit()
    return {"plan": plan_data, "plan_hash": plan_hash, "revision": revision}


@activity.defn
@traced_activity
async def record_approval(run_id: str, decision: dict[str, Any]) -> None:
    await _event(
        run_id,
        stage="approval",
        event_type=f"approval.{decision['decision']}",
        actor="reviewer",
        level="INFO" if decision["decision"] == "approve" else "WARN",
        message=("Plan approved." if decision["decision"] == "approve" else "Plan revision requested."),
        details={
            "reviewer_id": decision["reviewer_id"],
            "plan_revision": decision["plan_revision"],
            "plan_hash": decision["plan_hash"],
            "notes": decision.get("notes"),
        },
        status="approved" if decision["decision"] == "approve" else "planning",
    )


@activity.defn
@traced_activity
async def implement_plan(
    run_id: str,
    scout_data: dict[str, Any],
    diagnosis_data: dict[str, Any],
    plan_data: dict[str, Any],
) -> dict[str, Any]:
    activity.heartbeat("creating a bounded patch")
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        task = run.request_text
    await _ensure_run_workspace(run_id)
    scout = ScoutResult.model_validate(scout_data)
    diagnosis = DiagnosisResult.model_validate(diagnosis_data)
    plan = PlanResult.model_validate(plan_data)
    async with SessionFactory() as session:
        previous_patch = await session.scalar(select_artifact(run_id, "patch.diff"))
    if previous_patch is not None:
        diff = await _artifact_content(run_id, "patch.diff")
        diff = await apply_patch(run_id, diff, [change.path for change in plan.changes])
        digest = hashlib.sha256(diff.encode()).hexdigest()
        await _event(
            run_id,
            stage="implementation",
            event_type="agent.completed",
            actor="implementer",
            message="Previously generated patch restored after an activity retry.",
            details={"patch_sha256": digest, "retry_reused_artifact": True},
            status="verifying",
        )
        return {"patch_sha256": digest}
    context_paths = list(dict.fromkeys([*scout.relevant_paths, *(change.path for change in plan.changes)]))
    context = selected_file_context(run_id, context_paths)
    patch, usage = await implementer_agent.run(task, plan, diagnosis, context)
    diff = await apply_patch(run_id, patch.patch, [change.path for change in plan.changes])
    if not diff.strip():
        raise RepositoryError("Implementer patch produced no source changes")
    await _put_artifact(run_id, "patch.diff", diff, stage="implementation", media_type="text/x-diff; charset=utf-8")
    await _event(
        run_id,
        stage="implementation",
        event_type="agent.completed",
        actor="implementer",
        message="Patch applied to the isolated workspace within the approved file scope.",
        details={"patch_sha256": hashlib.sha256(diff.encode()).hexdigest(), "files_changed": len(plan.changes), **usage},
        status="verifying",
    )
    return {"patch_sha256": hashlib.sha256(diff.encode()).hexdigest()}


@activity.defn
@traced_activity
async def verify_patch(run_id: str) -> dict[str, str]:
    activity.heartbeat("running isolated verification")
    await _ensure_run_workspace(run_id)
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        plan_revision = run.plan_revision
    plan_data = json.loads(await _artifact_content(run_id, f"plan-v{plan_revision}.json"))
    patch = await _artifact_content(run_id, "patch.diff")
    await apply_patch(run_id, patch, [change["path"] for change in plan_data.get("changes", [])])
    output = await verify_in_sandbox(run_id)
    digest = hashlib.sha256(output.encode()).hexdigest()
    await _put_artifact(run_id, "verification.txt", output, stage="verification")
    await _event(
        run_id,
        stage="verification",
        event_type="verification.passed",
        actor="verifier",
        message="Configured sandbox verification completed successfully.",
        details={"output_sha256": digest, "output_bytes": len(output.encode())},
        status="publishing",
    )
    return {"output": output[-20_000:], "sha256": digest}


@activity.defn
@traced_activity
async def publish_pull_request(
    run_id: str,
    plan_data: dict[str, Any],
    verification: dict[str, str],
) -> dict[str, str]:
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None or not run.source_commit or not run.default_branch:
            raise ValueError("Pinned repository metadata is missing")
        if run.approval_decision != "approve" or not run.approved_by:
            raise PermissionError("Cannot publish without a recorded human approval")
        repo_slug = run.repo_slug
        source_commit = run.source_commit
        default_branch = run.default_branch
    await _ensure_run_workspace(run_id)
    patch = await _artifact_content(run_id, "patch.diff")
    await apply_patch(run_id, patch, [change["path"] for change in plan_data.get("changes", [])])
    activity.heartbeat("publishing verified patch through GitHub App")
    result = await github_app.create_pull_request(
        run_id=run_id,
        repo_slug=repo_slug,
        source_commit=source_commit,
        default_branch=default_branch,
        plan=plan_data,
        verification=verification["output"],
    )
    async with SessionFactory() as session:
        run = await session.get(Run, run_id)
        if run is None:
            raise ValueError("Run record was not found")
        run.pull_request_url = result["url"]
        run.proposed_branch = result["branch"]
        run.status = "completed"
        run.current_stage = "completed"
        run.updated_at = datetime.now(UTC)
        session.add(
            RunEvent(
                run_id=run_id,
                stage="pull_request",
                event_type="pull_request.created",
                actor="github_publisher",
                trace_id=run.trace_id,
                message="Draft pull request created from the verified patch.",
                details={"url": result["url"], "branch": result["branch"], "commit": result["commit"]},
            )
        )
        await session.commit()
    await _put_artifact(
        run_id,
        "pull-request.json",
        json.dumps({"url": result["url"], "branch": result["branch"], "commit": result["commit"]}, indent=2),
        stage="pull_request",
        media_type="application/json",
    )
    return result


@activity.defn
@traced_activity
async def cleanup_workspace(run_id: str) -> None:
    activity.heartbeat("removing temporary repository workspace")
    await asyncio.to_thread(delete_workspace, run_id)


@activity.defn
@traced_activity
async def finish_run(run_id: str, status: str, message: str) -> None:
    if status not in {"approval_expired", "changes_requested"}:
        raise ValueError("Unsupported terminal workflow status")
    await _event(
        run_id,
        stage="approval",
        event_type=f"workflow.{status}",
        actor="workflow",
        level="WARN",
        message=message,
        details={},
        status=status,
        failure_message=message,
    )


@activity.defn
@traced_activity
async def mark_run_failed(run_id: str, stage: str, failure_code: str) -> None:
    await _event(
        run_id,
        stage=stage,
        event_type="workflow.failed",
        actor="workflow",
        level="ERROR",
        message="Run failed. Inspect the stage events and correlated worker logs for details.",
        details={"failure_code": failure_code[:80]},
        status="failed",
        failure_code=failure_code,
        failure_message=f"Run failed during {stage}. See correlated worker logs and artifacts.",
    )
