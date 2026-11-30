import base64
import re
import stat
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
import jwt

from app.config import get_settings
from app.services.path_policy import validate_change_path
from app.services.repository import RepositoryError, _run_git, workspace_for


class GitHubError(RuntimeError):
    pass


class GitHubAppClient:
    def __init__(self) -> None:
        self.settings = get_settings()
        self.base_url = self.settings.github_api_url.rstrip("/")

    def _app_jwt(self) -> str:
        if not self.settings.github_app_id or not self.settings.github_app_private_key:
            raise GitHubError("GitHub publishing is not configured: set GitHub App credentials")
        now = int(time.time())
        return jwt.encode(
            {"iat": now - 30, "exp": now + 540, "iss": self.settings.github_app_id},
            self.settings.github_app_private_key.get_secret_value().replace("\\n", "\n"),
            algorithm="RS256",
        )

    async def _installation_token(self, owner: str, repo: str) -> str:
        app_auth = {"Authorization": f"Bearer {self._app_jwt()}"}
        headers = {**app_auth, "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        async with httpx.AsyncClient(timeout=30) as client:
            installation = await client.get(f"{self.base_url}/repos/{owner}/{repo}/installation", headers=headers)
            if installation.status_code == 404:
                raise GitHubError("Install the Patchwork GitHub App on this repository before publishing")
            installation.raise_for_status()
            installation_id = installation.json()["id"]
            created = await client.post(
                f"{self.base_url}/app/installations/{installation_id}/access_tokens", headers=headers, json={}
            )
            created.raise_for_status()
        return created.json()["token"]

    async def demo_repository_snapshot(self, repo_slug: str) -> dict[str, str]:
        """Resolve the default branch and pinned commit for a public demo repository."""
        owner, repo = _split_repo_slug(repo_slug)
        token = await self._installation_token(owner, repo)
        headers = _api_headers(token)
        async with httpx.AsyncClient(timeout=30) as client:
            repository = await client.get(f"{self.base_url}/repos/{owner}/{repo}", headers=headers)
            repository.raise_for_status()
            default_branch = repository.json().get("default_branch")
            if not isinstance(default_branch, str) or not default_branch:
                raise GitHubError("GitHub repository did not report a default branch")
            commit = await client.get(
                f"{self.base_url}/repos/{owner}/{repo}/commits/{quote(default_branch, safe='')}",
                headers=headers,
            )
            commit.raise_for_status()
        source_commit = commit.json().get("sha", "")
        if not re.fullmatch(r"[a-fA-F0-9]{40}", source_commit):
            raise GitHubError("GitHub returned an invalid source commit")
        return {"default_branch": default_branch, "source_commit": source_commit.lower()}

    async def download_demo_archive(self, repo_slug: str, source_commit: str) -> bytes:
        """Download a bounded source archive pinned to a commit, for a one-shot demo run."""
        owner, repo = _split_repo_slug(repo_slug)
        if not re.fullmatch(r"[a-fA-F0-9]{40}", source_commit):
            raise GitHubError("Invalid pinned source commit")
        # Public tarballs redirect to codeload.github.com; never forward an App token there.
        headers = {"Accept": "application/vnd.github+json", "User-Agent": "Patchwork-Demo"}
        limit = 50 * 1024 * 1024
        data = bytearray()
        async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
            async with client.stream(
                "GET",
                f"{self.base_url}/repos/{owner}/{repo}/tarball/{source_commit}",
                headers=headers,
            ) as response:
                response.raise_for_status()
                async for chunk in response.aiter_bytes():
                    if len(data) + len(chunk) > limit:
                        raise GitHubError("Repository archive exceeds the 50 MB demo limit")
                    data.extend(chunk)
        if not data:
            raise GitHubError("GitHub returned an empty repository archive")
        return bytes(data)

    async def create_demo_pull_request(
        self,
        *,
        run_id: str,
        repo_slug: str,
        source_commit: str,
        default_branch: str,
        plan: dict[str, Any],
        changed_files: dict[str, str | None],
        workspace: Path,
        verification: str,
    ) -> dict[str, str]:
        """Publish a bounded, approved demo patch through GitHub's Git Data API."""
        owner, repo = _split_repo_slug(repo_slug)
        token = await self._installation_token(owner, repo)
        headers = _api_headers(token)
        branch = f"patchwork-demo-{run_id[:12]}"
        approved_paths = {entry["path"] for entry in plan.get("changes", [])}
        if not changed_files or not set(changed_files).issubset(approved_paths):
            raise GitHubError("Demo patch contains no approved changes or changes an unapproved path")

        async with httpx.AsyncClient(timeout=45) as client:
            existing = await client.get(
                f"{self.base_url}/repos/{owner}/{repo}/pulls",
                headers=headers,
                params={"state": "all", "head": f"{owner}:{branch}", "base": default_branch},
            )
            existing.raise_for_status()
            if existing.json():
                pull = existing.json()[0]
                return {"url": pull["html_url"], "branch": branch, "commit": pull["head"]["sha"]}

            base = await client.get(
                f"{self.base_url}/repos/{owner}/{repo}/git/commits/{source_commit}", headers=headers
            )
            base.raise_for_status()
            base_tree = base.json()["tree"]["sha"]
            tree_entries = []
            for relative, content in sorted(changed_files.items()):
                path = Path(relative)
                if path.is_absolute() or ".." in path.parts or ".git" in path.parts:
                    raise GitHubError("Demo patch contains an unsafe path")
                try:
                    validate_change_path(path.as_posix())
                except ValueError as exc:
                    raise GitHubError("Demo patch contains a protected path") from exc
                if content is None:
                    tree_entries.append({"path": path.as_posix(), "mode": "100644", "type": "blob", "sha": None})
                    continue
                candidate = workspace / path
                if not candidate.resolve().is_relative_to(workspace.resolve()) or candidate.is_symlink():
                    raise GitHubError("Demo patch file escaped its repository workspace")
                encoded = content.encode("utf-8")
                if len(encoded) > 1_000_000:
                    raise GitHubError("A proposed file exceeds the 1 MB GitHub blob limit")
                try:
                    encoded.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise GitHubError("Binary changes are not supported") from exc
                blob = await client.post(
                    f"{self.base_url}/repos/{owner}/{repo}/git/blobs",
                    headers=headers,
                    json={"content": base64.b64encode(encoded).decode("ascii"), "encoding": "base64"},
                )
                blob.raise_for_status()
                mode = "100755" if candidate.exists() and candidate.stat().st_mode & stat.S_IXUSR else "100644"
                tree_entries.append(
                    {"path": path.as_posix(), "mode": mode, "type": "blob", "sha": blob.json()["sha"]}
                )

            tree = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/trees",
                headers=headers,
                json={"base_tree": base_tree, "tree": tree_entries},
            )
            tree.raise_for_status()
            commit = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/commits",
                headers=headers,
                json={
                    "message": plan["pr_title"],
                    "tree": tree.json()["sha"],
                    "parents": [source_commit],
                },
            )
            commit.raise_for_status()
            commit_sha = commit.json()["sha"]
            ref = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/refs",
                headers=headers,
                json={"ref": f"refs/heads/{branch}", "sha": commit_sha},
            )
            if ref.status_code == 422:
                existing_ref = await client.get(
                    f"{self.base_url}/repos/{owner}/{repo}/git/ref/heads/{branch}", headers=headers
                )
                existing_ref.raise_for_status()
                commit_sha = existing_ref.json()["object"]["sha"]
            else:
                ref.raise_for_status()

            body = (
                f"{plan['pr_body']}\n\n## Verification\n\n````\n{verification[-8000:]}\n````\n\n"
                f"Hackathon demo run: `{run_id}` · source commit `{source_commit}`"
            )
            pull = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/pulls",
                headers=headers,
                json={
                    "title": plan["pr_title"],
                    "body": body,
                    "head": branch,
                    "base": default_branch,
                    "draft": True,
                },
            )
            pull.raise_for_status()
        return {"url": pull.json()["html_url"], "branch": branch, "commit": commit_sha}

    async def create_pull_request(
        self,
        *,
        run_id: str,
        repo_slug: str,
        source_commit: str,
        default_branch: str,
        plan: dict[str, Any],
        verification: str,
    ) -> dict[str, str]:
        from temporalio import activity

        owner, repo = repo_slug.split("/", 1)
        token = await self._installation_token(owner, repo)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        workspace = workspace_for(run_id)
        branch = f"patchwork-{run_id}"
        async with httpx.AsyncClient(timeout=60) as client:
            base_commit_response = await client.get(
                f"{self.base_url}/repos/{owner}/{repo}/git/commits/{source_commit}", headers=headers
            )
            base_commit_response.raise_for_status()
            base_tree = base_commit_response.json()["tree"]["sha"]

            existing = await client.get(
                f"{self.base_url}/repos/{owner}/{repo}/pulls",
                headers=headers,
                params={"state": "all", "head": f"{owner}:{branch}", "base": default_branch},
            )
            existing.raise_for_status()
            if existing.json():
                pull = existing.json()[0]
                return {"url": pull["html_url"], "branch": branch, "commit": pull["head"]["sha"]}

            diff_names = await _run_git(["diff", "--name-only", "-z", "HEAD"], cwd=workspace)
            untracked = await _run_git(["ls-files", "--others", "--exclude-standard", "-z"], cwd=workspace)
            changed = sorted(set(filter(None, diff_names.split("\0") + untracked.split("\0"))))
            if not changed:
                raise GitHubError("No changed files are available to publish")
            approved_paths = {entry["path"] for entry in plan.get("changes", [])}
            if not set(changed).issubset(approved_paths):
                raise GitHubError("Workspace contains a file outside the approved change plan")
            entries = []
            for index, relative in enumerate(changed, start=1):
                activity.heartbeat(f"publishing approved file {index} of {len(changed)}")
                path_parts = Path(relative).parts
                if Path(relative).is_absolute() or ".." in path_parts or ".git" in path_parts:
                    raise GitHubError("Workspace contains an unsafe changed path")
                try:
                    validate_change_path(Path(relative).as_posix())
                except ValueError as exc:
                    raise GitHubError("Workspace contains a protected path") from exc
                candidate = (workspace / relative).resolve()
                if not candidate.is_relative_to(workspace.resolve()):
                    raise GitHubError("Changed file escaped repository workspace")
                if not candidate.exists():
                    entries.append({"path": relative, "mode": "100644", "type": "blob", "sha": None})
                    continue
                if candidate.is_symlink() or not candidate.is_file() or candidate.stat().st_size > 1_000_000:
                    raise GitHubError(f"Unsupported file in proposed patch: {relative}")
                content = candidate.read_bytes()
                try:
                    content.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise GitHubError(f"Binary changes are not supported: {relative}") from exc
                blob = await client.post(
                    f"{self.base_url}/repos/{owner}/{repo}/git/blobs",
                    headers=headers,
                    json={"content": base64.b64encode(content).decode("ascii"), "encoding": "base64"},
                )
                blob.raise_for_status()
                mode_result = await _run_git(["ls-files", "-s", "--", relative], cwd=workspace)
                mode = mode_result.split()[0] if mode_result else "100644"
                if mode not in {"100644", "100755"}:
                    mode = "100644"
                entries.append({"path": relative, "mode": mode, "type": "blob", "sha": blob.json()["sha"]})

            tree = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/trees",
                headers=headers,
                json={"base_tree": base_tree, "tree": entries},
            )
            tree.raise_for_status()
            activity.heartbeat("Git tree uploaded")
            commit = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/commits",
                headers=headers,
                json={
                    "message": plan["pr_title"],
                    "tree": tree.json()["sha"],
                    "parents": [source_commit],
                },
            )
            commit.raise_for_status()
            activity.heartbeat("Git commit created")
            commit_sha = commit.json()["sha"]
            ref = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/git/refs",
                headers=headers,
                json={"ref": f"refs/heads/{branch}", "sha": commit_sha},
            )
            if ref.status_code == 422:
                # A prior attempt may have created the unique run branch before timing out.
                existing_ref = await client.get(
                    f"{self.base_url}/repos/{owner}/{repo}/git/ref/heads/{branch}", headers=headers
                )
                existing_ref.raise_for_status()
                commit_sha = existing_ref.json()["object"]["sha"]
            else:
                ref.raise_for_status()
            activity.heartbeat("PR branch published")
            body = (
                f"{plan['pr_body']}\n\n## Verification\n\n````\n{verification[-8000:]}\n````\n\n"
                f"Automated run: `{run_id}` · source commit `{source_commit}`"
            )
            pull = await client.post(
                f"{self.base_url}/repos/{owner}/{repo}/pulls",
                headers=headers,
                json={
                    "title": plan["pr_title"],
                    "body": body,
                    "head": branch,
                    "base": default_branch,
                    "draft": True,
                },
            )
            pull.raise_for_status()
        return {"url": pull.json()["html_url"], "branch": branch, "commit": commit_sha}


github_app = GitHubAppClient()


def _split_repo_slug(repo_slug: str) -> tuple[str, str]:
    parts = repo_slug.split("/", 1)
    if len(parts) != 2 or not all(re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", part) for part in parts):
        raise GitHubError("Repository must be a valid owner/name pair")
    return parts[0], parts[1]


def _api_headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
