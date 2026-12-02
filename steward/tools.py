"""Six plain-text tools and the clean system prompt.

Every tool returns a plain string that is placed directly in a
``role="tool"`` message.  There is no JSON envelope, no task id, no state,
no cleanup field, and no hash/UUID in tool output.  Exceptions become
``Error: <message>`` text so one bad call cannot break the model loop.

``read``, ``glob`` and ``grep`` work against either a physical workspace or
a diskless snapshot (``workspace=None`` plus a ``tree_id``).  ``edit``,
``write`` and ``bash`` require a physical workspace and are exclusive
write barriers.
"""
from __future__ import annotations

import os
import re
import stat
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable, Iterable

from agent_runtime.batch import CommandSpec, TaskSpec
from agent_runtime.task_state import TaskRecord, TaskState

from . import snapshots

DEFAULT_SYSTEM_PROMPT = """You are a pragmatic software engineer working in the repository at the current working directory.
- Use `read`, `glob`, and `grep` for file inspection and search. During unknown-code investigation, follow the trail with parallel `read`/`glob`/`grep` calls in a single turn.
- Use `edit` for targeted replacements and `write` for new files or full rewrites. Any file modification must go through `edit` or `write`.
- Use `bash` for compilers, typechecks, test suites, git status/diff, or CLI tools. Long `bash` output is automatically saved to a session spill file (`full output at <path>`) that `read` and `grep` can inspect directly — do not redirect command logs to `/tmp`. Always check `[exit code: N]`.
- Every tool round trip waits for a model call: batch independent `read`, `glob`, and `grep` calls together in one reply, and batch related `edit` calls together when ready.
- Fix the root cause cleanly with minimal, idiomatic code, run the relevant checks/tests to verify, and finish with a concise summary."""

TOOL_NAMES = ("read", "edit", "write", "glob", "grep", "bash")
EXCLUSIVE_TOOLS = frozenset({"edit", "write", "bash"})
SENSITIVE_ENV_KEYS = frozenset({
    "STEWARD_API_KEY",
    "OPENAI_API_KEY",
    "NEARTOKEN_API_KEY",
    "DEEPSEEK_API_KEY",
    "ANTHROPIC_API_KEY",
})

MAX_READ_LINES = 2000
MAX_READ_BYTES = 50_000
MAX_LINE_CHARS = 2000
MAX_GLOB_MATCHES = 200
MAX_GREP_MATCHES = 200
MAX_GREP_BYTES = 32 * 1024
MAX_GREP_FILE_BYTES = 2 * 1024 * 1024
MAX_BASH_BYTES = 32_768
BASH_HEAD_BYTES = 12 * 1024
BASH_TAIL_BYTES = 20 * 1024
MAX_BASH_TIMEOUT_MS = 1_800_000

_CHDIR_EXEC = "import os,sys; os.chdir(sys.argv[1]); os.execvpe(sys.argv[2], sys.argv[2:], os.environ)"


def _line_body(line: str) -> str:
    if line.endswith("\r\n"):
        return line[:-2]
    if line.endswith(("\n", "\r")):
        return line[:-1]
    return line


def _newline_for(text: str) -> str:
    return "\r\n" if "\r\n" in text else "\n"


def _convert_newlines(text: str, newline: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n").replace("\n", newline)


def _leading_spaces(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _replace_window(text: str, lines: list[str], start: int, count: int,
                    new_string: str) -> tuple[str, int, str]:
    begin = sum(len(line) for line in lines[:start])
    end = begin + sum(len(line) for line in lines[start:start + count])
    matched = text[begin:end]
    replacement = _convert_newlines(new_string, _newline_for(text))
    if replacement and matched.endswith("\r\n") and not replacement.endswith("\r\n"):
        replacement += "\r\n"
    elif replacement and matched.endswith(("\n", "\r")) and not replacement.endswith(("\n", "\r")):
        replacement += matched[-1]
    return text[:begin] + replacement + text[end:], begin, replacement


def _shift_new_string(new_string: str, delta: int) -> str:
    if delta == 0:
        return new_string
    shifted: list[str] = []
    for line in new_string.splitlines(keepends=True):
        body = _line_body(line)
        ending = line[len(body):]
        if body.strip():
            if delta > 0:
                body = " " * delta + body
            else:
                body = body[min(-delta, _leading_spaces(body)):]
        shifted.append(body + ending)
    return "".join(shifted)


def _edit_preview(file_path: str, updated: str, start_offset: int, inserted: str) -> str:
    lines = updated.splitlines()
    if not lines:
        return f"Updated {file_path}"
    start_line = updated[:start_offset].count("\n") + 1
    end_line = start_line + max(0, len(inserted.splitlines()) - 1)
    start_line = min(start_line, len(lines))
    end_line = min(max(end_line, start_line), len(lines))
    first = max(1, start_line - 3)
    last = min(len(lines), end_line + 3)
    selected = list(range(first, last + 1))
    if len(selected) > 20:
        selected = selected[:10] + selected[-9:]
    body: list[str] = []
    previous = None
    for number in selected:
        if previous is not None and number > previous + 1:
            body.append("...")
        body.append(f"{number}: {lines[number - 1]}")
        previous = number
    return f"Updated {file_path} (lines {start_line}-{end_line}):\n" + "\n".join(body)


@dataclass
class Invocation:
    """A prepared BatchRunner spec plus its plain-text formatter."""

    spec: TaskSpec | CommandSpec
    finish: Callable[[TaskRecord], str]


def _definition(name: str, description: str, properties: dict, required: list[str]) -> dict:
    return {"type": "function", "function": {
        "name": name,
        "description": description,
        "parameters": {
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": False,
        },
    }}


def _integer(description: str, *, minimum: int, maximum: int | None = None,
             default: int | None = None) -> dict:
    value: dict = {"type": "integer", "minimum": minimum, "description": description}
    if maximum is not None:
        value["maximum"] = maximum
    if default is not None:
        value["default"] = default
    return value


def _string(description: str) -> dict:
    return {"type": "string", "description": description}


class Tools:
    """Tool definitions and executions bound to one branch view."""

    def __init__(self, *, db, workspace: str | Path | None = None, tree_id: str | None = None,
                 spill_dir: str | Path | None = None, env: dict[str, str] | None = None,
                 protected: Iterable[str | Path] = (), allowed: Iterable[str] | None = None,
                 verification_commands: Iterable[str] = ()) -> None:
        self.db = db
        self.tree_id = tree_id
        self.workspace: Path | None = None
        if workspace is not None:
            root = Path(workspace)
            if root.is_symlink():
                raise ValueError("tool workspace must not be a symlink")
            root = root.resolve(strict=True)
            if not root.is_dir():
                raise ValueError("tool workspace must be a directory")
            self.workspace = root
        self.spill_dir = Path(spill_dir).resolve() if spill_dir is not None else Path(
            tempfile.mkdtemp(prefix="steward-spill-"))
        self.spill_dir.mkdir(parents=True, exist_ok=True)
        self.env = dict(env or {})
        self.protected = {Path(path).resolve() for path in protected}
        self.protected.update(snapshots.database_files(db))
        self.allowed = frozenset(allowed) if allowed is not None else frozenset(TOOL_NAMES)
        self.verification_commands = tuple(dict.fromkeys(verification_commands))
        if any(not isinstance(command, str) or not command.strip() or len(command) >= 4000
               for command in self.verification_commands):
            raise ValueError("verification commands must be 1–3999 characters of shell text")
        unknown = self.allowed - set(TOOL_NAMES)
        if unknown:
            raise ValueError(f"unknown tools: {sorted(unknown)}")

    # -- declarations ------------------------------------------------------

    def definitions(self) -> list[dict]:
        definitions = {
            "read": _definition(
                "read",
                "Read a UTF-8 text file with 1-based line numbers. Returns at most 2000 lines or 50 KB. "
                "Use offset to continue. Absolute paths are accepted only for session spill files.",
                {"file_path": _string("Relative path in the workspace, or an absolute spill file path."),
                 "offset": _integer("First 1-based line to return.", minimum=1, default=1),
                 "limit": _integer("Maximum number of lines to return.", minimum=1,
                                   maximum=MAX_READ_LINES, default=MAX_READ_LINES)},
                ["file_path"]),
            "edit": _definition(
                "edit",
                "Replace an exact string in a UTF-8 text file. old_string must match exactly once "
                "unless replace_all is true. Permissions and CRLF line endings are preserved.",
                {"file_path": _string("Relative path in the workspace."),
                 "old_string": _string("Exact text to replace."),
                 "new_string": _string("Replacement text."),
                 "replace_all": {"type": "boolean", "default": False,
                                 "description": "Replace every occurrence instead of requiring uniqueness."}},
                ["file_path", "old_string", "new_string"]),
            "write": _definition(
                "write",
                "Create or fully replace a UTF-8 text file atomically. Parent directories are created.",
                {"file_path": _string("Relative path in the workspace."),
                 "content": _string("Full file content.")},
                ["file_path", "content"]),
            "glob": _definition(
                "glob",
                "List files matching a glob pattern. Supports {a,b}, zero-or-more-directory **/ and "
                "directory prefixes. Returns at most 200 paths.",
                {"pattern": {"type": "string", "default": "*",
                             "description": "Glob pattern, for example src/**/*.{ts,tsx}."},
                 "path": _string("Optional directory prefix to search under.")},
                []),
            "grep": _definition(
                "grep",
                "Search text files with a regular expression. Returns path:line: text lines. "
                "Supports an include glob and 0..20 context lines.",
                {"pattern": _string("Regular expression."),
                 "path": _string("Optional directory prefix or single file to search."),
                 "include": _string("Optional glob filter for file paths."),
                 "context": _integer("Number of context lines before and after each match.",
                                     minimum=0, maximum=20, default=0)},
                ["pattern"]),
            "bash": _definition(
                "bash",
                "Run a shell command in the workspace. Output is truncated to the first 12 KB plus "
                "the last 20 KB; the full output is written to a spill file. The result ends with "
                "[exit code: N]. Use a larger timeout_ms for compilers and test suites.",
                {"command": _string("Shell command to run."),
                 "timeout_ms": _integer("Timeout in milliseconds.", minimum=1,
                                        maximum=MAX_BASH_TIMEOUT_MS, default=120_000)},
                ["command"]),
        }
        return [definitions[name] for name in TOOL_NAMES if name in self.allowed]

    def is_exclusive(self, name: str) -> bool:
        return name in EXCLUSIVE_TOOLS

    # -- invocation construction ------------------------------------------

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if name not in self.allowed:
            raise ValueError(f"tool is not available in this view: {name}")
        if not isinstance(arguments, dict):
            raise ValueError("tool arguments must be a JSON object")
        if name == "bash":
            return self._bash_invocation(arguments, task_id)

        async def run() -> str:
            try:
                return self._dispatch(name, arguments)
            except Exception as exc:  # noqa: BLE001 - tool errors are plain text
                return f"Error: {exc}"

        return Invocation(TaskSpec(task_id, run, 30.0), self._finish_task)

    @staticmethod
    def _finish_task(record: TaskRecord) -> str:
        if record.state is TaskState.SUCCEEDED:
            return str(record.result) if record.result is not None else ""
        if record.state is TaskState.FAILED:
            return f"Error: {record.error}" if record.error is not None else "Error: tool failed"
        if record.state is TaskState.TIMEOUT:
            return "Error: tool timed out"
        if record.state is TaskState.CANCELLED:
            return "Error: tool cancelled"
        return "Error: tool did not finish"

    def _error_invocation(self, task_id: str, message: str) -> Invocation:
        async def run() -> str:
            return message

        return Invocation(TaskSpec(task_id, run, 1.0), lambda _record: message)

    def _bash_invocation(self, arguments: dict, task_id: str) -> Invocation:
        command = arguments.get("command")
        if not isinstance(command, str) or not command.strip():
            raise ValueError("bash requires a non-empty command string")
        timeout_ms = arguments.get("timeout_ms", 120_000)
        if timeout_ms is None:
            timeout_ms = 120_000
        if type(timeout_ms) is not int or not 1 <= timeout_ms <= MAX_BASH_TIMEOUT_MS:
            raise ValueError(f"timeout_ms must be an integer between 1 and {MAX_BASH_TIMEOUT_MS}")
        if self.workspace is None:
            return self._error_invocation(task_id, "Error: bash requires a physical workspace")

        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", task_id)[:60] or "bash"
        token = uuid.uuid4().hex[:8]
        spill = self.spill_dir / f"bash-{safe}-{token}.log"
        script_path = self.spill_dir / f"cmd-{safe}-{token}.sh"
        script_path.write_text(command, encoding="utf-8")
        script = 'exec >"$1" 2>&1; bash "$2"'
        argv = [sys.executable, "-c", _CHDIR_EXEC, str(self.workspace),
                "bash", "-lc", script, "steward-bash", str(spill), str(script_path)]
        env = dict(os.environ)
        for key in SENSITIVE_ENV_KEYS:
            if key not in self.env:
                env.pop(key, None)
        env.update(self.env)
        if "GIT_PAGER" not in self.env:
            env["GIT_PAGER"] = "cat"
        if "PAGER" not in self.env:
            env["PAGER"] = "cat"
        env["STEWARD_WORKSPACE"] = str(self.workspace)
        env["PWD"] = str(self.workspace)
        spec = CommandSpec(task_id, argv, timeout_ms / 1000.0, env=env, grace=2.0)
        return Invocation(spec, lambda record: self._finish_bash(record, spill))

    def _finish_bash(self, record: TaskRecord, spill: Path) -> str:
        result = record.result
        rc = int(getattr(result, "returncode", -1))
        note = ""
        if record.state is TaskState.TIMEOUT:
            note = f"[command timed out after {record.timeout:.1f}s]\n"
            rc = -1
        elif record.state is TaskState.CANCELLED:
            note = "[command cancelled]\n"
            rc = -1
        elif record.state is TaskState.FAILED and result is None:
            note = f"[command failed: {record.error}]\n"
            rc = -1

        data = b""
        size = 0
        try:
            if spill.exists() and spill.is_file():
                size = spill.stat().st_size
                if size <= MAX_BASH_BYTES:
                    data = spill.read_bytes()
                else:
                    with spill.open("rb") as stream:
                        head = stream.read(BASH_HEAD_BYTES)
                        stream.seek(size - BASH_TAIL_BYTES)
                        tail = stream.read()
                    text = (head.decode("utf-8", errors="replace")
                            + f"\n...[truncated {size - BASH_HEAD_BYTES - BASH_TAIL_BYTES} bytes; "
                              f"full output at {spill}]...\n"
                            + tail.decode("utf-8", errors="replace"))
                    return self._with_exit_code(note + text, rc)
        except OSError:
            data = b""

        if not data:
            stdout = getattr(result, "stdout", b"") or b""
            stderr = getattr(result, "stderr", b"") or b""
            data = bytes(stdout) + bytes(stderr)
            size = len(data)
        if size > MAX_BASH_BYTES:
            head = data[:BASH_HEAD_BYTES]
            tail = data[-BASH_TAIL_BYTES:]
            text = (head.decode("utf-8", errors="replace")
                    + f"\n...[truncated {size - BASH_HEAD_BYTES - BASH_TAIL_BYTES} bytes; "
                      f"full output at {spill}]...\n"
                    + tail.decode("utf-8", errors="replace"))
        else:
            text = data.decode("utf-8", errors="replace")
        return self._with_exit_code(note + text, rc)

    @staticmethod
    def _with_exit_code(text: str, rc: int) -> str:
        if text and not text.endswith("\n"):
            text += "\n"
        return f"{text}[exit code: {rc}]"

    # -- dispatch ----------------------------------------------------------

    def _dispatch(self, name: str, arguments: dict) -> str:
        if name == "read":
            return self._read(arguments)
        if name == "edit":
            return self._edit(arguments)
        if name == "write":
            return self._write(arguments)
        if name == "glob":
            return self._glob(arguments)
        if name == "grep":
            return self._grep(arguments)
        raise ValueError(f"unknown tool: {name}")

    # -- path safety -------------------------------------------------------

    def _resolve_read_path(self, file_path: str) -> tuple[Path, bool]:
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("file_path must be a non-empty string")
        candidate = Path(file_path)
        if candidate.is_absolute():
            resolved = candidate.resolve(strict=False)
            spill_root = self.spill_dir.resolve()
            if resolved == spill_root or resolved.is_relative_to(spill_root):
                return resolved, True
            raise ValueError("absolute paths are only allowed for session spill files")
        if self.workspace is None:
            raise ValueError("no physical workspace; use the snapshot view")
        relative = snapshots.normalise_path(file_path)
        path = self.workspace / relative
        if path.is_symlink():
            raise ValueError(f"refusing to follow a symlink: {file_path}")
        resolved = path.resolve(strict=False)
        if not resolved.is_relative_to(self.workspace):
            raise ValueError(f"path escapes the workspace: {file_path}")
        if resolved in self.protected:
            raise ValueError(f"refusing to access a protected file: {file_path}")
        return resolved, False

    def _resolve_write_path(self, file_path: str) -> Path:
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("file_path must be a non-empty string")
        if Path(file_path).is_absolute():
            raise ValueError("writing absolute paths is not allowed")
        if self.workspace is None:
            raise ValueError("editing requires a physical workspace")
        relative = snapshots.normalise_path(file_path)
        path = self.workspace / relative
        if path.is_symlink():
            raise ValueError(f"refusing to follow a symlink: {file_path}")
        resolved = path.resolve(strict=False)
        if not resolved.is_relative_to(self.workspace):
            raise ValueError(f"path escapes the workspace: {file_path}")
        if resolved in self.protected:
            raise ValueError(f"refusing to access a protected file: {file_path}")
        return resolved

    # -- read --------------------------------------------------------------

    def _read(self, arguments: dict) -> str:
        file_path = arguments.get("file_path")
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("read requires file_path")
        offset = arguments.get("offset", 1)
        if offset is None:
            offset = 1
        if type(offset) is not int or offset < 1:
            raise ValueError("offset must be a positive integer")
        limit = arguments.get("limit", MAX_READ_LINES)
        if limit is None:
            limit = MAX_READ_LINES
        if type(limit) is not int or limit < 1:
            raise ValueError("limit must be a positive integer")
        limit = min(limit, MAX_READ_LINES)

        absolute = Path(file_path).is_absolute()
        if absolute:
            path, is_spill = self._resolve_read_path(file_path)
            if not path.exists():
                raise ValueError(f"file not found: {file_path}")
            if path.is_dir():
                raise ValueError(f"not a file: {file_path}")
            lines = self._iter_lines(path, is_spill)
        elif self.workspace is None:
            if self.tree_id is None:
                raise ValueError("no snapshot is available for this view")
            lines = iter(snapshots.read_text(self.db, self.tree_id, file_path).splitlines())
        else:
            path, is_spill = self._resolve_read_path(file_path)
            if not path.exists():
                raise ValueError(f"file not found: {file_path}")
            if path.is_dir():
                raise ValueError(f"not a file: {file_path}")
            lines = self._iter_lines(path, is_spill)

        selected: list[tuple[int, str]] = []
        total = 0
        used = 0
        for line_number, line in enumerate(lines, 1):
            total += 1
            if line_number < offset or len(selected) >= limit:
                continue
            original_length = len(line)
            if original_length > MAX_LINE_CHARS:
                line = line[:MAX_LINE_CHARS] + f" ... [line truncated from {original_length} chars]"
            size = len(line.encode("utf-8"))
            if selected and used + size > MAX_READ_BYTES:
                continue
            selected.append((line_number, line))
            used += size
        if total == 0:
            return "(End of file - total 0 lines)"
        if not selected:
            raise ValueError(f"offset {offset} is beyond end of file ({total} lines)")
        first = selected[0][0]
        last = selected[-1][0]
        footer = (f"(End of file - total {total} lines)" if last >= total
                  else f"(Showing lines {first}-{last} of {total}. Use offset={last + 1} to continue.)")
        body = "\n".join(f"{number}: {line}" for number, line in selected)
        return f"{body}\n\n{footer}"

    @staticmethod
    def _iter_lines(path: Path, is_spill: bool):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError(f"not a regular file: {path}")
            for raw in stream:
                yield raw.decode("utf-8", errors="replace" if is_spill else "strict").rstrip("\r\n")

    # -- edit and write ----------------------------------------------------

    def _edit(self, arguments: dict) -> str:
        file_path = arguments.get("file_path")
        old_string = arguments.get("old_string")
        new_string = arguments.get("new_string")
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("edit requires file_path")
        if not isinstance(old_string, str) or not old_string:
            raise ValueError("edit requires a non-empty old_string")
        if not isinstance(new_string, str):
            raise ValueError("edit requires new_string")
        replace_all = arguments.get("replace_all", False)
        if replace_all is None:
            replace_all = False
        if type(replace_all) is not bool:
            raise ValueError("replace_all must be a boolean")
        path = self._resolve_write_path(file_path)
        if not path.exists():
            raise ValueError(f"file not found: {file_path}")
        if path.is_dir():
            raise ValueError(f"not a file: {file_path}")
        try:
            text = self._read_text(path)
        except UnicodeDecodeError as exc:
            raise ValueError(f"file is not valid UTF-8 text: {file_path}") from exc
        old, new = old_string, new_string
        if old not in text and "\r\n" in text and "\r\n" not in old:
            converted = old.replace("\n", "\r\n")
            if converted in text:
                old = converted
        if old not in text and "\r\n" not in text and "\r\n" in old:
            converted = old.replace("\r\n", "\n")
            if converted in text:
                old = converted
        if "\r\n" in text and "\r\n" not in new and "\n" in new:
            new = new.replace("\n", "\r\n")
        elif "\r\n" not in text and "\r\n" in new:
            new = new.replace("\r\n", "\n")
        count = text.count(old)

        def write_updated(updated: str) -> None:
            if updated == text:
                raise ValueError("edit produced no change")
            mode = stat.S_IMODE(os.stat(path, follow_symlinks=False).st_mode)
            self._atomic_write(path, updated.encode("utf-8"), mode)

        if count == 0 and not replace_all:
            lines = text.splitlines(keepends=True)
            old_lines = old.splitlines()
            width = len(old_lines)
            if width:
                file_bodies = [_line_body(line).rstrip(" \t") for line in lines]
                old_bodies = [line.rstrip(" \t") for line in old_lines]
                hits = [index for index in range(len(file_bodies) - width + 1)
                        if file_bodies[index:index + width] == old_bodies]
                if len(hits) == 1:
                    updated, begin, replacement = _replace_window(
                        text, lines, hits[0], width, new)
                    write_updated(updated)
                    return _edit_preview(file_path, updated, begin, replacement)
                if len(hits) > 1:
                    raise ValueError(f"old_string matched {len(hits)} locations in {file_path}; "
                                     "use replace_all=true or provide more context")
                if width >= 2 and any(line.strip() for line in old_lines):
                    old_min = min(_leading_spaces(line) for line in old_lines if line.strip())
                    old_norm = [line[old_min:].rstrip(" \t") if line.strip() else ""
                                for line in old_lines]
                    hits = []
                    for index in range(len(lines) - width + 1):
                        window = [_line_body(line) for line in lines[index:index + width]]
                        nonempty = [line for line in window if line.strip()]
                        if not nonempty:
                            continue
                        file_min = min(_leading_spaces(line) for line in nonempty)
                        normalized = [line[file_min:].rstrip(" \t") if line.strip() else ""
                                      for line in window]
                        if normalized == old_norm:
                            hits.append((index, file_min))
                    if len(hits) == 1:
                        index, file_min = hits[0]
                        adjusted = _shift_new_string(new, file_min - old_min)
                        updated, begin, replacement = _replace_window(
                            text, lines, index, width, adjusted)
                        write_updated(updated)
                        return _edit_preview(file_path, updated, begin, replacement)
                    if len(hits) > 1:
                        raise ValueError(f"old_string matched {len(hits)} locations in {file_path}; "
                                         "use replace_all=true or provide more context")
            raise ValueError(f"old_string not found in {file_path}")
        if count == 0:
            raise ValueError(f"old_string not found in {file_path}")
        if count > 1 and not replace_all:
            raise ValueError(f"old_string matched {count} locations in {file_path}; "
                             "use replace_all=true or provide more context")
        updated = text.replace(old, new) if replace_all else text.replace(old, new, 1)
        write_updated(updated)
        if replace_all and count > 1:
            return f"Updated {file_path} ({count} replacements)"
        return _edit_preview(file_path, updated, text.index(old), new)

    def _write(self, arguments: dict) -> str:
        file_path = arguments.get("file_path")
        content = arguments.get("content")
        if not isinstance(file_path, str) or not file_path.strip():
            raise ValueError("write requires file_path")
        if not isinstance(content, str):
            raise ValueError("write requires string content")
        path = self._resolve_write_path(file_path)
        if path.exists() and path.is_dir():
            raise ValueError(f"not a file: {file_path}")
        mode = stat.S_IMODE(os.stat(path, follow_symlinks=False).st_mode) if path.exists() else 0o644
        path.parent.mkdir(parents=True, exist_ok=True)
        self._atomic_write(path, content.encode("utf-8"), mode)
        return f"Wrote {file_path} ({len(content.splitlines())} lines)"

    @staticmethod
    def _read_text(path: Path) -> str:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
        with os.fdopen(fd, "rb") as stream:
            return stream.read().decode("utf-8")

    @staticmethod
    def _atomic_write(path: Path, data: bytes, mode: int) -> None:
        fd, temporary = tempfile.mkstemp(prefix=".steward-", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary, mode)
            os.replace(temporary, path)
        except BaseException:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise

    # -- glob --------------------------------------------------------------

    def _glob(self, arguments: dict) -> str:
        pattern = arguments.get("pattern", "*")
        if pattern is None:
            pattern = "*"
        if not isinstance(pattern, str):
            raise ValueError("pattern must be a string")
        base = arguments.get("path")
        if base is None:
            base = None
        if base is not None and not isinstance(base, str):
            raise ValueError("path must be a string")
        if self.workspace is None:
            if self.tree_id is None:
                raise ValueError("no snapshot is available for this view")
            files = snapshots.list_files(self.db, self.tree_id)
        else:
            files = [relative for relative, _ in
                     snapshots.workspace_files(self.workspace, protected=self.protected,
                                               db=self.db)]
        prefix = None if base in (None, "", ".", "./") else snapshots.normalise_path(base)
        if prefix is not None:
            files = [relative for relative in files
                     if relative == prefix or relative.startswith(prefix + "/")]
        matches: list[str] = []
        for relative in files:
            candidate = relative[len(prefix) + 1:] if prefix and relative.startswith(prefix + "/") else relative
            if _match_glob(relative, pattern) or (candidate != relative and _match_glob(candidate, pattern)):
                matches.append(relative)
        matches.sort()
        total = len(matches)
        if not matches:
            return "(no matches)"
        shown = matches[:MAX_GLOB_MATCHES]
        text = "\n".join(shown)
        if total > MAX_GLOB_MATCHES:
            text += f"\n... (showing first {MAX_GLOB_MATCHES} of {total} matches)"
        return text

    # -- grep --------------------------------------------------------------

    def _grep(self, arguments: dict) -> str:
        pattern = arguments.get("pattern")
        if not isinstance(pattern, str) or not pattern:
            raise ValueError("grep requires a non-empty regular expression")
        try:
            regex = re.compile(pattern)
        except re.error as exc:
            raise ValueError(f"invalid regular expression: {exc}") from exc
        base = arguments.get("path")
        if base is None:
            base = None
        if base is not None and not isinstance(base, str):
            raise ValueError("path must be a string")
        include = arguments.get("include")
        if include is None:
            include = None
        if include is not None and not isinstance(include, str):
            raise ValueError("include must be a string")
        context = arguments.get("context", 0)
        if context is None:
            context = 0
        if type(context) is not int or not 0 <= context <= 20:
            raise ValueError("context must be an integer between 0 and 20")

        if base is not None and Path(base).is_absolute():
            path, is_spill = self._resolve_read_path(base)
            if not is_spill:
                raise ValueError("absolute grep paths are only allowed for session spill files")
            if not path.is_file():
                raise ValueError(f"not a file: {base}")
            try:
                text = path.read_text(encoding="utf-8", errors="replace")
            except OSError as exc:
                raise ValueError(f"cannot read {base}: {exc}") from exc
            chunks: list[str] = []
            match_count, used, truncated = self._grep_block(
                str(path), text, regex, context, chunks, 0, 0)
            if not chunks:
                return "(no matches)"
            result = "\n".join(chunks)
            if truncated:
                result += f"\n... (truncated; showing {match_count} matches / {used} bytes)"
            return result

        if self.workspace is None:
            if self.tree_id is None:
                raise ValueError("no snapshot is available for this view")
            files = snapshots.list_files(self.db, self.tree_id)
        else:
            files = [relative for relative, _ in
                     snapshots.workspace_files(self.workspace, protected=self.protected,
                                               db=self.db)]
        prefix = None if base in (None, "", ".", "./") else snapshots.normalise_path(base)
        if prefix is not None:
            files = [relative for relative in files
                     if relative == prefix or relative.startswith(prefix + "/")]
        if include is not None:
            files = [relative for relative in files if _match_glob(relative, include)]
        files.sort()

        chunks: list[str] = []
        used = 0
        match_count = 0
        truncated = False
        for relative in files:
            text = self._grep_text(relative)
            if text is None:
                continue
            match_count, used, truncated = self._grep_block(
                relative, text, regex, context, chunks, used, match_count)
            if truncated:
                break
        if not chunks:
            return "(no matches)"
        result = "\n".join(chunks)
        if truncated:
            result += f"\n... (truncated; showing {match_count} matches / {used} bytes)"
        return result

    @staticmethod
    def _grep_block(display: str, text: str, regex, context: int,
                    chunks: list[str], used: int, match_count: int) -> tuple[int, int, bool]:
        lines = text.splitlines()
        selected: dict[int, bool] = {}
        truncated = False
        for index, line in enumerate(lines):
            if not regex.search(line):
                continue
            match_count += 1
            selected[index + 1] = True
            for offset in range(max(1, index + 1 - context),
                                min(len(lines), index + 1 + context) + 1):
                selected.setdefault(offset, False)
            if match_count >= MAX_GREP_MATCHES:
                truncated = True
                break
        for number in sorted(selected):
            line = lines[number - 1]
            if len(line) > 500:
                line = line[:500] + " ... [line truncated]"
            marker = ":" if selected[number] else "-"
            chunk = f"{display}{marker}{number}{marker} {line}"
            size = len(chunk.encode("utf-8"))
            if used + size > MAX_GREP_BYTES:
                return match_count, used, True
            chunks.append(chunk)
            used += size
        return match_count, used, truncated

    def _grep_text(self, relative: str) -> str | None:
        if self.workspace is None:
            try:
                return snapshots.read_text(self.db, self.tree_id, relative)
            except (FileNotFoundError, ValueError, UnicodeDecodeError):
                return None
        path = self.workspace / PurePosixPath(relative)
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
        except OSError:
            return None
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_GREP_FILE_BYTES:
                return None
            data = stream.read(MAX_GREP_FILE_BYTES + 1)
        if b"\0" in data:
            return None
        return data.decode("utf-8", errors="replace")


# ---------------------------------------------------------------------------
# Glob matching: braces, directory prefixes and zero-or-more **/
# ---------------------------------------------------------------------------

def _split_brace(inner: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    depth = 0
    for char in inner:
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    return parts


def _expand_braces(pattern: str) -> list[str]:
    start = pattern.find("{")
    if start < 0:
        return [pattern]
    depth = 0
    for index in range(start, len(pattern)):
        if pattern[index] == "{":
            depth += 1
        elif pattern[index] == "}":
            depth -= 1
            if depth == 0:
                inner = pattern[start + 1:index]
                parts = _split_brace(inner)
                if len(parts) <= 1:
                    return [pattern]
                expanded: list[str] = []
                for part in parts:
                    expanded.extend(_expand_braces(pattern[:start] + part + pattern[index + 1:]))
                return expanded
    return [pattern]


def _glob_regex(pattern: str) -> str:
    output = ["^"]
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if char == "*":
            if pattern[index:index + 3] == "**/":
                output.append("(?:.*/)?")
                index += 3
                continue
            if pattern[index:index + 2] == "**":
                output.append(".*")
                index += 2
                continue
            output.append("[^/]*")
            index += 1
        elif char == "?":
            output.append("[^/]")
            index += 1
        elif char == "[":
            end = pattern.find("]", index + 1)
            if end < 0:
                output.append(r"\[")
                index += 1
            else:
                cls = pattern[index:end + 1]
                if cls.startswith("[!"):
                    cls = "[^" + cls[2:]
                output.append(cls)
                index = end + 1
        else:
            output.append(re.escape(char))
            index += 1
    output.append("$")
    return "".join(output)


def _match_glob(path: str, pattern: str) -> bool:
    for sub in _expand_braces(pattern):
        while sub.startswith("./"):
            sub = sub[2:]
        if not sub:
            continue
        if not any(char in sub for char in "*?["):
            prefix = sub.rstrip("/")
            if path == prefix or path.startswith(prefix + "/"):
                return True
            continue
        regex = _glob_regex(sub)
        if "/" not in sub:
            if re.fullmatch(regex, PurePosixPath(path).name) or re.fullmatch(regex, path):
                return True
        elif re.fullmatch(regex, path):
            return True
    return False
