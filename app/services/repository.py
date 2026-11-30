import asyncio
import ast
import io
import json
import os
import shlex
import shutil
import tarfile
import time
import tomllib
from pathlib import Path
from typing import Any

from app.config import get_settings
from app.services.path_policy import validate_change_path


class RepositoryError(RuntimeError):
    pass


def workspace_for(run_id: str) -> Path:
    if not run_id.replace("-", "").isalnum():
        raise RepositoryError("Invalid run identifier")
    root = get_settings().workspace_root.resolve()
    workspace = (root / run_id).resolve()
    if not workspace.is_relative_to(root):
        raise RepositoryError("Workspace path escaped workspace root")
    return workspace


async def _run_git(
    args: list[str], *, cwd: Path | None = None, timeout: int = 180, preserve_output: bool = False
) -> str:
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": "/tmp/patchwork-empty-home",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_OPTIONAL_LOCKS": "0",
        "GIT_LFS_SKIP_SMUDGE": "1",
        "LANG": "C.UTF-8",
    }
    process = await asyncio.create_subprocess_exec(
        "git",
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "protocol.ext.allow=never",
        "-c",
        "http.followRedirects=false",
        *args,
        cwd=cwd,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except TimeoutError:
        process.kill()
        await process.wait()
        raise RepositoryError("Git operation exceeded its time limit") from None
    if process.returncode:
        detail = stderr.decode("utf-8", "replace")[-1200:]
        raise RepositoryError(f"Git operation failed: {detail}")
    output = stdout.decode("utf-8", "replace")
    return output if preserve_output else output.strip()


async def clone_repository(run_id: str, repo_url: str, commit: str | None = None) -> dict[str, str]:
    workspace = workspace_for(run_id)
    workspace.parent.mkdir(parents=True, exist_ok=True)
    if workspace.exists():
        shutil.rmtree(workspace)
    if commit:
        workspace.mkdir()
        await _run_git(["init", "--quiet", str(workspace)])
        await _run_git(["remote", "add", "origin", repo_url], cwd=workspace)
        try:
            await _run_git(["fetch", "--depth=1", "origin", commit], cwd=workspace, timeout=240)
            await _run_git(["checkout", "--detach", "FETCH_HEAD"], cwd=workspace)
        except RepositoryError as exc:
            raise RepositoryError("Pinned source commit could not be fetched; restart the run") from exc
        actual_commit = await _run_git(["rev-parse", "HEAD"], cwd=workspace)
        branch = ""
    else:
        head_info = await _run_git(["ls-remote", "--symref", repo_url, "HEAD"], timeout=60)
        branch = next(
            (line.split("refs/heads/", 1)[1].split("\t", 1)[0] for line in head_info.splitlines() if line.startswith("ref: refs/heads/")),
            "main",
        )
        await _run_git(
            [
                "clone",
                "--quiet",
                "--depth=1",
                "--filter=blob:none",
                "--no-checkout",
                "--single-branch",
                repo_url,
                str(workspace),
            ],
            timeout=300,
        )
        await _run_git(["checkout", "--detach", "FETCH_HEAD"], cwd=workspace)
        actual_commit = await _run_git(["rev-parse", "HEAD"], cwd=workspace)
    if len(actual_commit) != 40:
        raise RepositoryError("Git returned an invalid source commit")
    return {"workspace": str(workspace), "source_commit": actual_commit, "default_branch": branch}


async def ensure_workspace(run_id: str, repo_url: str, pinned_commit: str) -> Path:
    """Rehydrate an ephemeral worker checkout from the run's immutable source commit."""
    workspace = workspace_for(run_id)
    if workspace.is_dir():
        try:
            current_commit = await _run_git(["rev-parse", "HEAD"], cwd=workspace)
        except (RepositoryError, OSError):
            current_commit = ""
        if current_commit == pinned_commit:
            return workspace
    await clone_repository(run_id, repo_url, pinned_commit)
    return workspace


def _tracked_paths(workspace: Path) -> list[str]:
    ignored = {".git", "node_modules", "vendor", "dist", "build", ".venv", "venv", "__pycache__"}
    result: list[str] = []
    for directory, dirnames, filenames in os.walk(workspace, followlinks=False):
        current = Path(directory)
        dirnames[:] = [d for d in dirnames if d not in ignored and not (current / d).is_symlink()]
        for filename in filenames:
            path = current / filename
            relative = path.relative_to(workspace).as_posix()
            if path.is_symlink() or relative.startswith(".git/"):
                continue
            if path.is_file():
                result.append(relative)
                if len(result) >= 300:
                    return sorted(result)
    return sorted(result)


def _read_repository_context(workspace: Path, paths: list[str]) -> str:
    snippets: list[str] = []
    total = 0
    for relative in paths:
        candidate = (workspace / relative).resolve()
        if not candidate.is_relative_to(workspace.resolve()) or candidate.is_symlink() or not candidate.is_file():
            continue
        if candidate.stat().st_size > 20_000:
            continue
        try:
            content = candidate.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        content = content[:10_000]
        if total + len(content) > 90_000:
            break
        snippets.append(f"--- FILE: {relative} ---\n{content}")
        total += len(content)
    return "\n\n".join(snippets)


def repository_index(run_id: str) -> list[str]:
    workspace = workspace_for(run_id)
    return _tracked_paths(workspace)


def selected_file_context(run_id: str, paths: list[str]) -> str:
    workspace = workspace_for(run_id).resolve()
    allowed = []
    for relative in paths[:12]:
        path = (workspace / relative).resolve()
        if path.is_relative_to(workspace) and not path.is_symlink() and path.is_file():
            allowed.append(relative)
    return _read_repository_context(workspace, allowed)


def delete_workspace(run_id: str) -> None:
    workspace = workspace_for(run_id)
    if workspace.exists():
        shutil.rmtree(workspace)


def delete_stale_workspaces() -> int:
    settings = get_settings()
    root = settings.workspace_root.resolve()
    if not root.exists():
        return 0
    cutoff = time.time() - settings.workspace_ttl_hours * 3600
    removed = 0
    for candidate in root.iterdir():
        if candidate.is_symlink():
            continue
        if candidate.is_file():
            if candidate.is_file() and candidate.suffix == ".patch" and candidate.stat().st_mtime < cutoff:
                candidate.unlink(missing_ok=True)
            continue
        if not candidate.is_dir():
            continue
        if candidate.stat().st_mtime < cutoff:
            try:
                shutil.rmtree(candidate)
                removed += 1
            except FileNotFoundError:
                continue
    return removed


def _validate_patch_paths(patch: str, allowed_paths: set[str], workspace: Path) -> None:
    seen: set[str] = set()

    def check(raw: str) -> None:
        if raw == "/dev/null":
            return
        path = Path(raw)
        if path.is_absolute() or ".." in path.parts or path.as_posix() not in allowed_paths:
            raise RepositoryError(f"Patch changed a path outside the approved plan: {raw}")
        try:
            validate_change_path(path.as_posix())
        except ValueError as exc:
            raise RepositoryError(str(exc)) from exc
        candidate = workspace
        for part in path.parts:
            candidate = candidate / part
            if candidate.is_symlink():
                raise RepositoryError("Patch cannot write through a repository symlink")
        seen.add(path.as_posix())

    for line in patch.splitlines():
        if line.startswith(("--- ", "+++ ")):
            old_path = line.startswith("--- ")
            raw = line[4:].split("\t", 1)[0]
            prefix = "a/" if old_path else "b/"
            if raw == "/dev/null":
                check(raw)
            elif raw.startswith(prefix):
                check(raw[2:])
            else:
                raise RepositoryError("Patch contains an invalid file header")
            continue
        if line.startswith("diff --git "):
            fields = shlex.split(line)
            if len(fields) != 4 or not fields[2].startswith("a/") or not fields[3].startswith("b/"):
                raise RepositoryError("Patch contains an invalid git diff header")
            check(fields[2][2:])
            check(fields[3][2:])
        elif line.startswith(("rename from ", "rename to ", "copy from ", "copy to ")):
            check(line.split(" ", 2)[2])
    if not seen:
        raise RepositoryError("Patch contained no file changes")


async def apply_patch(run_id: str, patch: str, allowed_paths: list[str]) -> str:
    workspace = workspace_for(run_id)
    if len(patch.encode("utf-8")) > 500_000:
        raise RepositoryError("Patch exceeds the 500 KB limit")
    _validate_patch_paths(patch, set(allowed_paths), workspace)
    # Reset makes activity retries idempotent and prevents carrying an earlier attempt forward.
    await _run_git(["reset", "--hard", "HEAD"], cwd=workspace)
    await _run_git(["clean", "-fdx", "-q"], cwd=workspace)
    patch_file = workspace.parent / f"{run_id}.patch"
    try:
        patch_file.write_text(patch, encoding="utf-8")
        await _run_git(["apply", "--check", "--whitespace=error", str(patch_file)], cwd=workspace)
        await _run_git(["apply", "--whitespace=error", str(patch_file)], cwd=workspace)
        await _run_git(["diff", "--check"], cwd=workspace)
        return await _run_git(["diff", "--binary"], cwd=workspace, preserve_output=True)
    finally:
        patch_file.unlink(missing_ok=True)


async def verify_in_sandbox(run_id: str) -> str:
    settings = get_settings()
    workspace = workspace_for(run_id)
    if settings.sandbox_command == "python-ast":
        if not any(path.endswith(".py") for path in repository_index(run_id)):
            raise RepositoryError("No Python source found; configure a trusted sandbox command for this repository")
        sandbox_command = (
            "python -c 'import ast,pathlib; "
            "[ast.parse(p.read_text(), filename=str(p)) for p in pathlib.Path(\".\").rglob(\"*.py\") "
            "if \".git\" not in p.parts and \"__pycache__\" not in p.parts]'"
        )
    else:
        sandbox_command = settings.sandbox_command
    if settings.sandbox_backend == "vercel":
        return await _verify_in_vercel_sandbox(workspace, sandbox_command)

    command = [
        "docker",
        "run",
        "--rm",
        "--network=none",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=256m,uid=65532,gid=65532",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--pids-limit=128",
        "--ulimit",
        "nofile=1024:1024",
        "--memory=2g",
        "--cpus=2",
        "--user=65532:65532",
        "--volume",
        f"{workspace}:/workspace:ro",
        "--workdir",
        "/workspace",
        "--env",
        "PYTHONDONTWRITEBYTECODE=1",
        "--env",
        "TMPDIR=/tmp",
        "--env",
        "HOME=/tmp",
        "--env",
        "XDG_CACHE_HOME=/tmp/.cache",
        settings.sandbox_image,
        "/bin/sh",
        "-lc",
        sandbox_command,
    ]
    if settings.sandbox_runtime:
        command[2:2] = ["--runtime", settings.sandbox_runtime]
    process = await asyncio.create_subprocess_exec(
        *command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        stdin=asyncio.subprocess.DEVNULL,
    )
    async def collect_output(limit: int = 1_000_000) -> bytes:
        output = bytearray()
        assert process.stdout is not None
        while chunk := await process.stdout.read(65536):
            if len(output) + len(chunk) > limit:
                process.kill()
                raise RepositoryError("Sandbox output exceeded the 1 MB limit")
            output.extend(chunk)
        await process.wait()
        return bytes(output)

    try:
        stdout = await asyncio.wait_for(collect_output(), settings.sandbox_timeout_seconds)
    except TimeoutError:
        process.kill()
        await process.wait()
        raise RepositoryError("Verification exceeded its configured time limit") from None
    except RepositoryError:
        await process.wait()
        raise
    output = stdout.decode("utf-8", "replace")[-20_000:]
    if process.returncode:
        raise RepositoryError(f"Sandbox verification failed (exit {process.returncode}):\n{output}")
    return output or "Sandbox verification completed without output."


def _verification_archive(workspace: Path) -> bytes:
    root = workspace.resolve()
    skipped_directories = {".git", "node_modules", "vendor", "dist", "build", ".venv", "venv", "__pycache__"}
    max_source_bytes = 75 * 1024 * 1024
    max_archive_bytes = 50 * 1024 * 1024
    total_source_bytes = 0
    archive_buffer = io.BytesIO()
    with tarfile.open(fileobj=archive_buffer, mode="w:gz") as archive:
        for directory, dirnames, filenames in os.walk(root, followlinks=False):
            current = Path(directory)
            dirnames[:] = [
                name for name in dirnames
                if name not in skipped_directories and not (current / name).is_symlink()
            ]
            for filename in filenames:
                path = current / filename
                if path.is_symlink() or not path.is_file():
                    continue
                resolved = path.resolve()
                if not resolved.is_relative_to(root):
                    raise RepositoryError("Repository file escaped the sandbox staging root")
                size = path.stat().st_size
                total_source_bytes += size
                if total_source_bytes > max_source_bytes:
                    raise RepositoryError("Repository exceeds the 75 MB Vercel Sandbox staging limit")
                relative = path.relative_to(root).as_posix()
                archive.add(path, arcname=relative, recursive=False)
    result = archive_buffer.getvalue()
    if len(result) > max_archive_bytes:
        raise RepositoryError("Compressed repository exceeds the 50 MB Vercel Sandbox staging limit")
    return result


def _process_output(value: bytes | str | None) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


async def _verify_in_vercel_sandbox(workspace: Path, sandbox_command: str) -> str:
    """Run the trusted verification command in a fresh, network-denied microVM."""
    from datetime import timedelta

    from vercel import sandbox
    from vercel.api import session
    from vercel.sandbox import NetworkPolicy, SandboxResources

    settings = get_settings()
    archive = await asyncio.to_thread(_verification_archive, workspace)
    execution_seconds = settings.sandbox_timeout_seconds
    session_limit = timedelta(seconds=execution_seconds + 30)
    image = settings.vercel_sandbox_image
    sandbox_options = {
        "persistent": False,
        "network_policy": NetworkPolicy.deny_all(),
        "execution_time_limit": session_limit,
        "resources": SandboxResources(vcpus=2, memory=4096),
    }
    if image:
        sandbox_options["image"] = image

    async with session():
        async with sandbox.create_sandbox(**sandbox_options) as box:
            await box.run_process("mkdir", ["-p", "/workspace"], capture_output=True)
            unpack = await box.run_process(
                "tar",
                ["-xzf", "-", "-C", "/workspace"],
                input=archive,
                capture_output=True,
                kill_after=60,
            )
            if unpack.returncode:
                detail = (_process_output(unpack.stdout) + _process_output(unpack.stderr))[-2000:]
                raise RepositoryError(f"Could not stage repository in Vercel Sandbox: {detail}")

            # Cap the output stream in the microVM before it reaches the SDK.
            bounded_command = f"ulimit -f 128; set -o pipefail; {{ {sandbox_command}; }} 2>&1 | head -c 20000"
            result = await box.run_process(
                "/bin/bash",
                ["-lc", bounded_command],
                cwd="/workspace",
                capture_output=True,
                kill_after=execution_seconds,
            )

    output = (_process_output(result.stdout) + _process_output(result.stderr))[-20_000:]
    if result.returncode:
        raise RepositoryError(
            f"Vercel Sandbox verification failed (exit {result.returncode}):\n{output}"
        )
    return output or "Vercel Sandbox verification completed without output."


def verify_demo_in_process(run_id: str, changed_files: dict[str, str | None]) -> str:
    """Run bounded syntax checks without executing repository code or starting a sandbox."""
    workspace = workspace_for(run_id).resolve()
    checks: list[str] = []
    for relative, content in sorted(changed_files.items()):
        candidate = (workspace / relative).resolve()
        if not candidate.is_relative_to(workspace) or candidate.is_symlink():
            raise RepositoryError("Verification path escaped the repository workspace")
        if content is None:
            continue
        if len(content.encode("utf-8")) > 1_000_000:
            raise RepositoryError(f"Changed file exceeds the 1 MB verification limit: {relative}")
        try:
            if relative.endswith(".py"):
                ast.parse(content, filename=relative)
                checks.append(f"Python syntax: {relative}")
            elif relative.endswith(".json"):
                json.loads(content)
                checks.append(f"JSON syntax: {relative}")
            elif relative.endswith(".toml"):
                tomllib.loads(content)
                checks.append(f"TOML syntax: {relative}")
        except (SyntaxError, json.JSONDecodeError, tomllib.TOMLDecodeError) as exc:
            raise RepositoryError(f"Static verification failed for {relative}: {exc}") from exc
    if not checks:
        checks.append("No supported source syntax checks applied to changed files")
    checks.append("Repository tests were not executed; untrusted repository code is never run in this demo")
    return "\n".join(checks)
