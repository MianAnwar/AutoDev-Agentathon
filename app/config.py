from functools import lru_cache
import os
from pathlib import Path
import secrets

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", env_ignore_empty=True, extra="ignore"
    )

    process_role: str = Field(default="api", validation_alias="PATCHWORK_PROCESS_ROLE")
    app_env: str = "development"
    api_bearer_token: SecretStr | None = None
    api_token_actor: str = "local-operator"
    approval_bearer_token: SecretStr | None = None
    approval_token_actor: str = "local-reviewer"
    approval_require_separation: bool = True
    demo_state_secret: SecretStr | None = None
    demo_state_ttl_seconds: int = Field(default=1800, ge=300, le=7200)
    database_url: str = "sqlite+aiosqlite:///./var/patchwork.db"

    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"
    temporal_task_queue: str = "patchwork-repo-runs"
    sandbox_task_queue: str = "patchwork-sandbox"
    temporal_api_key: SecretStr | None = None
    temporal_tls: bool = False
    temporal_client_cert_path: Path | None = None
    temporal_client_private_key_path: Path | None = None
    temporal_server_root_ca_path: Path | None = None
    temporal_tls_server_name: str | None = None
    otel_exporter_otlp_traces_endpoint: str | None = None

    litellm_base_url: str = "http://localhost:4000/v1"
    litellm_api_key: SecretStr | None = None
    litellm_model_scout: str = "agent-scout"
    litellm_model_reasoning: str = "agent-reasoning"
    litellm_model_coding: str = "agent-coding"
    litellm_timeout_seconds: int = Field(default=120, ge=5, le=240)

    github_app_id: str | None = None
    github_app_private_key: SecretStr | None = None
    github_api_url: str = "https://api.github.com"

    sandbox_image: str = "patchwork-python-sandbox:latest"
    sandbox_backend: str = "docker"
    vercel_sandbox_image: str | None = None
    sandbox_runtime: str | None = None
    sandbox_command: str = "python-ast"
    sandbox_timeout_seconds: int = Field(default=300, ge=10, le=300)
    artifact_backend: str = "local"
    artifact_local_root: Path = Path("./var/artifacts")
    artifact_s3_bucket: str | None = None
    artifact_s3_prefix: str = "patchwork"
    workspace_root: Path = Field(
        default_factory=lambda: Path("/tmp/patchwork/workspaces")
        if os.environ.get("VERCEL")
        else Path("./var/workspaces")
    )
    workspace_ttl_hours: int = Field(default=24, ge=1, le=720)
    approval_timeout_hours: int = Field(default=168, ge=1, le=2160)
    max_plan_revisions: int = Field(default=2, ge=0, le=5)

    @model_validator(mode="after")
    def validate_artifact_settings(self) -> "Settings":
        for name in (
            "api_bearer_token",
            "approval_bearer_token",
            "temporal_api_key",
            "litellm_api_key",
            "github_app_private_key",
        ):
            secret = getattr(self, name)
            if secret and not secret.get_secret_value().strip():
                raise ValueError(f"{name.upper()} cannot be empty")
        if self.process_role not in {"api", "worker", "sandbox"}:
            raise ValueError("PATCHWORK_PROCESS_ROLE must be api, worker, or sandbox")
        if self.artifact_backend not in {"local", "s3"}:
            raise ValueError("ARTIFACT_BACKEND must be 'local' or 's3'")
        if self.sandbox_backend not in {"docker", "vercel"}:
            raise ValueError("SANDBOX_BACKEND must be 'docker' or 'vercel'")
        if self.artifact_backend == "s3" and not self.artifact_s3_bucket:
            raise ValueError("ARTIFACT_S3_BUCKET is required when ARTIFACT_BACKEND=s3")
        if self.app_env == "production":
            if self.database_url.startswith("sqlite+"):
                raise ValueError("Production deployments require PostgreSQL")
            if self.artifact_backend != "s3":
                raise ValueError("Production deployments require shared S3-compatible artifact storage")
        if bool(self.temporal_client_cert_path) != bool(self.temporal_client_private_key_path):
            raise ValueError("Temporal mTLS requires both client certificate and private key paths")
        if self.app_env == "production" and self.process_role in {"worker", "sandbox"} and not (
            self.temporal_tls
            or self.temporal_api_key
            or self.temporal_client_cert_path
            or self.temporal_server_root_ca_path
        ):
            raise ValueError("Production workers must connect to Temporal over authenticated TLS")
        if self.app_env == "production" and self.process_role == "api" and not self.api_bearer_token:
            raise ValueError("API_BEARER_TOKEN is required in production")
        if self.app_env == "production" and self.process_role == "api" and not self.approval_bearer_token:
            raise ValueError("APPROVAL_BEARER_TOKEN is required in production")
        if self.app_env == "production" and self.process_role == "api":
            if len(self.api_bearer_token.get_secret_value()) < 32:
                raise ValueError("API_BEARER_TOKEN must be at least 32 characters in production")
            if len(self.approval_bearer_token.get_secret_value()) < 32:
                raise ValueError("APPROVAL_BEARER_TOKEN must be at least 32 characters in production")
        if self.app_env == "production" and self.process_role == "worker":
            if not self.litellm_api_key:
                raise ValueError("LITELLM_API_KEY is required on the production agent worker")
            if not self.github_app_id or not self.github_app_private_key:
                raise ValueError("GitHub App credentials are required on the production agent worker")
        if self.app_env == "demo":
            if not self.litellm_api_key or not self.github_app_id or not self.github_app_private_key:
                raise ValueError("LiteLLM and GitHub App credentials are required in demo mode")
            if not self.demo_state_secret:
                raise ValueError("DEMO_STATE_SECRET is required in demo mode")
            if len(self.demo_state_secret.get_secret_value()) < 32:
                raise ValueError("DEMO_STATE_SECRET must be at least 32 characters in demo mode")
        if self.app_env == "production" and self.process_role == "sandbox":
            if self.sandbox_backend == "docker":
                if not self.sandbox_runtime:
                    raise ValueError("SANDBOX_RUNTIME must name a hardened container runtime in production")
                if self.sandbox_command == "python-ast":
                    raise ValueError("Production sandbox workers require a configured verification command")
                if "@sha256:" not in self.sandbox_image:
                    raise ValueError("Production SANDBOX_IMAGE must be pinned by digest")
        if (
            self.app_env != "demo"
            and self.process_role == "api"
            and self.approval_require_separation
            and self.api_bearer_token
            and self.approval_bearer_token
        ):
            if secrets.compare_digest(
                self.api_bearer_token.get_secret_value(), self.approval_bearer_token.get_secret_value()
            ):
                raise ValueError("Requester and reviewer bearer tokens must be different")
        if (
            self.process_role == "api"
            and self.app_env == "production"
            and self.approval_require_separation
            and self.api_token_actor == self.approval_token_actor
        ):
            raise ValueError("Requester and reviewer identities must be different in production")
        return self


@lru_cache
def get_settings() -> Settings:
    env_file = os.environ.get("PATCHWORK_SETTINGS_FILE", ".env")
    return Settings(_env_file=env_file)
