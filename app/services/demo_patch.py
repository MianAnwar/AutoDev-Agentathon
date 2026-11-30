import re
from pathlib import Path

from app.services.agents import PlanResult
from app.services.path_policy import validate_change_path
from app.services.repository import RepositoryError


_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(?: .*)?$")


def apply_demo_patch(workspace: Path, patch: str, plan: PlanResult) -> dict[str, str | None]:
    """Apply a strict text-only unified diff and return the changed file contents."""
    if not patch or len(patch.encode("utf-8")) > 500_000:
        raise RepositoryError("Patch is empty or exceeds the 500 KB demo limit")

    allowed = {entry.path: entry.action for entry in plan.changes}
    lines = patch.splitlines()
    i = 0
    changed: dict[str, str | None] = {}
    while i < len(lines):
        if not lines[i].strip():
            i += 1
            continue
        if lines[i].startswith("diff --git "):
            i += 1
            while i < len(lines) and lines[i].startswith(("index ", "new file mode ", "deleted file mode ", "--- ")):
                if lines[i].startswith("--- "):
                    break
                i += 1
        if i >= len(lines) or not lines[i].startswith("--- "):
            raise RepositoryError("Implementer output is not a unified diff")
        old_header = lines[i][4:].split("\t", 1)[0]
        i += 1
        if i >= len(lines) or not lines[i].startswith("+++ "):
            raise RepositoryError("Unified diff is missing its new-file header")
        new_header = lines[i][4:].split("\t", 1)[0]
        i += 1

        old_path = _header_path(old_header, "a/")
        new_path = _header_path(new_header, "b/")
        if old_path is None and new_path is None:
            raise RepositoryError("Unified diff cannot delete and create a path at once")
        path = new_path or old_path
        assert path is not None
        try:
            validate_change_path(path)
        except ValueError as exc:
            raise RepositoryError(str(exc)) from exc
        if path not in allowed or path in changed:
            raise RepositoryError("Patch changed a path outside the approved plan or repeated a path")
        if old_path is not None and new_path is not None and old_path != new_path:
            raise RepositoryError("File renames are not supported in demo mode")
        action = allowed[path]
        if old_path is None and action != "create":
            raise RepositoryError("Patch creates a file that was not approved for creation")
        if new_path is None and action != "delete":
            raise RepositoryError("Patch deletes a file that was not approved for deletion")
        if old_path is not None and new_path is not None and action != "modify":
            raise RepositoryError("Patch modifies a file that was not approved for modification")

        destination = (workspace / path).resolve()
        root = workspace.resolve()
        if not destination.is_relative_to(root) or any(part == ".git" for part in Path(path).parts):
            raise RepositoryError("Patch path escaped the repository workspace")
        if destination.is_symlink():
            raise RepositoryError("Patch cannot write through a repository symlink")
        if old_path is None:
            if destination.exists():
                raise RepositoryError("Patch tried to create an existing file")
            original: list[str] = []
        else:
            if not destination.is_file():
                raise RepositoryError("Patch target is not a regular repository file")
            try:
                original = destination.read_text(encoding="utf-8").splitlines()
            except (UnicodeDecodeError, OSError) as exc:
                raise RepositoryError("Patch target is not a readable UTF-8 file") from exc

        output: list[str] = []
        old_cursor = 0
        saw_hunk = False
        while i < len(lines) and lines[i].startswith("@@ "):
            match = _HUNK.match(lines[i])
            if not match:
                raise RepositoryError("Unified diff contains an invalid hunk header")
            saw_hunk = True
            old_start = int(match.group(1))
            old_count = int(match.group(2) or "1")
            new_count = int(match.group(4) or "1")
            hunk_start = 0 if old_start == 0 else old_start - 1
            if hunk_start < old_cursor or hunk_start > len(original):
                raise RepositoryError("Unified diff hunk is outside the original file")
            output.extend(original[old_cursor:hunk_start])
            old_cursor = hunk_start
            old_seen = 0
            new_seen = 0
            i += 1
            while old_seen < old_count or new_seen < new_count:
                if i >= len(lines):
                    raise RepositoryError("Unified diff ended in the middle of a hunk")
                line = lines[i]
                i += 1
                if line.startswith("\\ No newline at end of file"):
                    continue
                if not line:
                    raise RepositoryError("Unified diff hunk contains an unprefixed blank line")
                prefix, value = line[0], line[1:]
                if prefix == " ":
                    if old_cursor >= len(original) or original[old_cursor] != value:
                        raise RepositoryError("Patch context does not match the pinned source commit")
                    output.append(value)
                    old_cursor += 1
                    old_seen += 1
                    new_seen += 1
                elif prefix == "-":
                    if old_cursor >= len(original) or original[old_cursor] != value:
                        raise RepositoryError("Patch removal does not match the pinned source commit")
                    old_cursor += 1
                    old_seen += 1
                elif prefix == "+":
                    output.append(value)
                    new_seen += 1
                else:
                    raise RepositoryError("Unified diff contains an unsupported hunk line")
            if i < len(lines) and lines[i].startswith("\\ No newline at end of file"):
                i += 1
        if not saw_hunk:
            raise RepositoryError("Unified diff did not contain a change hunk")
        output.extend(original[old_cursor:])

        if new_path is None:
            changed[path] = None
            destination.unlink()
            continue

        content = "\n".join(output) + ("\n" if output else "")
        if len(content.encode("utf-8")) > 1_000_000:
            raise RepositoryError("Patched file exceeds the 1 MB demo limit")
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(content, encoding="utf-8")
        changed[path] = content

    if not changed:
        raise RepositoryError("Patch did not change any files")
    return changed


def _header_path(value: str, prefix: str) -> str | None:
    if value == "/dev/null":
        return None
    if not value.startswith(prefix):
        raise RepositoryError("Unified diff contains an invalid file path header")
    path = value[len(prefix) :]
    if not path or "\x00" in path:
        raise RepositoryError("Unified diff contains an invalid file path")
    return path
