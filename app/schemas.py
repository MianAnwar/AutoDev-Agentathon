import re
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class RequestType(StrEnum):
    bug = "bug"
    feature = "feature"
    investigation = "investigation"
    refactor = "refactor"


class RunCreate(BaseModel):
    repo_url: str = Field(min_length=20, max_length=500)
    request: str = Field(min_length=12, max_length=12000)
    request_type: RequestType = RequestType.bug

    @field_validator("request")
    @classmethod
    def request_must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("request must describe a feature or issue")
        return value.strip()

    @field_validator("repo_url")
    @classmethod
    def github_public_repo_only(cls, value: str) -> str:
        from urllib.parse import urlparse

        parsed = urlparse(value.strip())
        if (
            parsed.scheme != "https"
            or parsed.hostname != "github.com"
            or parsed.netloc.lower() != "github.com"
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
            or "%" in parsed.path
            or "\\" in parsed.path
        ):
            raise ValueError("repo_url must be an HTTPS public GitHub repository URL")
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) != 2 or any(p in {".", ".."} for p in parts):
            raise ValueError("repo_url must have the form https://github.com/{owner}/{repo}")
        repo = parts[1][:-4] if parts[1].endswith(".git") else parts[1]
        if any(not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", part) for part in (parts[0], repo)):
            raise ValueError("Repository owner and name contain unsupported characters")
        if not parts[0] or not repo or repo.lower() in {"settings", "issues", "pulls"}:
            raise ValueError("repo_url must point to a repository")
        return f"https://github.com/{parts[0]}/{repo}"


class ApprovalDecision(StrEnum):
    approve = "approve"
    request_changes = "request_changes"


class ApprovalRequest(BaseModel):
    decision: ApprovalDecision
    plan_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    notes: str | None = Field(default=None, max_length=4000)

    @field_validator("notes")
    @classmethod
    def notes_required_for_revision(cls, value: str | None, info: Any) -> str | None:
        if info.data.get("decision") == ApprovalDecision.request_changes and not (value or "").strip():
            raise ValueError("notes are required when requesting changes")
        return value


class ArtifactSummary(BaseModel):
    id: str
    name: str
    media_type: str
    sha256: str
    size_bytes: int
    stage: str
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class EventView(BaseModel):
    id: int
    stage: str
    level: str
    actor: str
    event_type: str
    message: str
    details: dict[str, Any]
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class RunView(BaseModel):
    id: str
    repo_url: str
    repo_slug: str
    created_by: str
    request_text: str
    request_type: str
    status: str
    current_stage: str
    source_commit: str | None
    default_branch: str | None
    proposed_branch: str | None
    plan_hash: str | None
    plan_revision: int
    approval_decision: str | None
    reviewed_by: str | None
    approved_by: str | None
    approved_at: datetime | None
    pull_request_url: str | None
    failure_code: str | None
    failure_message: str | None
    trace_id: str
    created_at: datetime
    updated_at: datetime
    artifacts: list[ArtifactSummary] = Field(default_factory=list)
    events: list[EventView] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


class RunAccepted(BaseModel):
    run_id: str
    status: str
    workflow_id: str
    status_url: str
    events_url: str
