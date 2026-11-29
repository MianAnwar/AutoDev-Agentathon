from pathlib import PurePosixPath


_CI_PATHS = {
    ".gitlab-ci.yml",
    ".travis.yml",
    "jenkinsfile",
    "azure-pipelines.yml",
    "bitbucket-pipelines.yml",
}
_CI_PREFIXES = (
    ".github/workflows/",
    ".github/actions/",
    ".circleci/",
    ".buildkite/",
)
_SECRET_NAMES = {
    ".npmrc",
    ".pypirc",
    "credentials.json",
    "id_rsa",
    "id_ed25519",
    "secrets.yml",
    "secrets.yaml",
}
_SECRET_SUFFIXES = {".pem", ".key", ".p12", ".pfx"}


def validate_change_path(value: str) -> str:
    path = PurePosixPath(value)
    normalized = path.as_posix()
    lower = normalized.lower()
    parts = lower.split("/")
    name = parts[-1]
    if (
        value in {"", "."}
        or path.is_absolute()
        or ".." in path.parts
        or "\\" in value
        or value.startswith("~")
        or not all(part for part in parts)
    ):
        raise ValueError("Change path must be a safe repository-relative path")
    if ".git" in parts:
        raise ValueError("Change path cannot modify Git metadata")
    if lower in _CI_PATHS or any(lower.startswith(prefix) for prefix in _CI_PREFIXES):
        raise ValueError("CI and workflow configuration changes require a separately reviewed manual change")
    if name == ".env" or name.startswith(".env.") or name in _SECRET_NAMES:
        raise ValueError("Credential and secret files are excluded from automated changes")
    if any(name.endswith(suffix) for suffix in _SECRET_SUFFIXES):
        raise ValueError("Credential and key files are excluded from automated changes")
    return normalized
