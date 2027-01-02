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

import asyncio
import codecs
import copy
import difflib
import errno
import hashlib
import json
import os
import re
import stat
import sys
import tempfile
import threading
import time
import uuid
from collections import Counter, deque
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from enum import IntFlag
from functools import lru_cache
from pathlib import Path, PurePosixPath
from re import _parser
from typing import Callable, Iterable, Mapping

from agent_runtime.batch import CommandSpec, TaskSpec
from agent_runtime.task_state import Cleanup, TaskRecord, TaskState

from . import artifacts, config, logstream, media, snapshots
from .bridge import resolve_binary
from .llm import ToolCall, _ACTIVE_ROLE
from .paths import (DEFAULT_PERMISSIONS, READ_FLAGS, ExecutionPolicy, ReadMount, absolute_parent, file_parent,
                     is_read_only_permission, mount_read_roots, mount_write_roots, normalise_permissions, open_directory,
                     validate_path_prepend, validate_relative_parts, workspace_relative)

DEFAULT_SYSTEM_PROMPT = """You are a pragmatic software engineer working in the repository at the current working directory.
- Use `read`, `glob`, and `grep` for file inspection and search. During unknown-code investigation, follow the trail with parallel `read`/`glob`/`grep` calls in a single turn; on large files, use `read(..., outline=true)` to map symbol line numbers before reading target `offset`/`limit` slices.
- Use `edit` for targeted replacements (including multi-hunk `edits` or multi-file `*** Begin Patch` via `patch`) and `write` for new files or full rewrites. Any file modification must go through `edit` or `write`.
- Use `bash` for compilers, typechecks, test suites, git status/diff, or CLI tools. Long `bash` output is automatically saved to a session spill file (`full output at <path>`) that `read` and `grep` can inspect directly — do not redirect command logs to `/tmp`. Never pipe tests, builds or checks to `head` or `tail`. Always check `[exit code: N]`.
- Batch independent searches and targeted reads. When behavior, callers, edge cases and existing work are clear, edit. Investigate further for specific gaps. Combine related changes in one `edit(patch=...)` or `edit(file_path=..., edits=[...])` call.
- Fix the root cause cleanly with minimal, idiomatic code, run the relevant checks/tests to verify, and stop with a concise summary once checks pass."""

TOOL_NAMES = ("read", "edit", "write", "glob", "grep", "bash")
EXCLUSIVE_TOOLS = frozenset({"edit", "write", "bash"})
_PROBE_ERROR = 'read-only probe worldline; only read, glob, and grep are allowed.'
NOGIT_BASH_HINT = (
    "[steward: this snapshot workspace has no .git repository; "
    "kernel snapshots track changes automatically — use read/grep/glob directly.]"
)
SENSITIVE_ENV_KEYS = frozenset({
    "STEWARD_API_KEY",
    "OPENAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
})

MAX_READ_LINES = 2000
MAX_READ_BYTES = 50_000
MAX_LINE_CHARS = 2000
MAX_GLOB_MATCHES = 200
MAX_GREP_MATCHES = 200
MAX_GREP_CONTEXT = 20
MAX_GREP_BYTES = 32 * 1024
MAX_GREP_FILE_BYTES = 2 * 1024 * 1024
_ARTIFACT_BINARY_MAX_TEXT = 2 * 1024 * 1024
_ARTIFACT_TEXT_SUFFIXES = frozenset({
    ".log", ".txt", ".md", ".markdown", ".mdx", ".csv", ".tsv",
    ".json", ".jsonl", ".ndjson", ".xml", ".yaml", ".yml", ".toml",
    ".html", ".htm", ".css", ".js", ".ts", ".py", ".sh", ".svg",
})
MAX_MOUNT_ENTRIES = 50_000
MAX_MOUNT_DEPTH = 32
MAX_MOUNT_GREP_FILES = 10_000
MAX_MOUNT_GREP_BYTES = 512 * 1024 * 1024
SOFT_SCAN_DEADLINE_S = 15.0
BASH_HEAD_BYTES = 2 * 1024
BASH_TAIL_BYTES = 6 * 1024
MAX_BASH_BYTES = BASH_HEAD_BYTES + BASH_TAIL_BYTES
_DEFAULT_SPILL = object()
_SPILL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}-[0-9a-f]{32}\.log")
_SPILL_GREP_TIP = " To search, use the parallel `grep` tool, not `bash`."
_EXIT_CODE = re.compile(r"\[exit code: (-?\d+)\]\s*$")
_SGR = re.compile(rb"\x1b\[[0-9:;]*m")
DEFAULT_BASH_TIMEOUT_MS = 300_000
MAX_BASH_TIMEOUT_MS = 1_800_000

_CHDIR_EXEC = "import os,sys; os.chdir(sys.argv[1]); os.execvpe(sys.argv[2], sys.argv[2:], os.environ)"


@lru_cache(maxsize=4)
def _sandbox_supported(binary: Path) -> bool:
    """Probe once per executable, outside the store's synchronous JSONL pipe."""
    if not sys.platform.startswith('linux'):
        return False
    reader, writer = os.pipe()
    with os.fdopen(reader, 'rb') as stream:
        try:
            pid = os.posix_spawn(binary, [str(binary), '--sandbox-probe'], os.environ,
                                 file_actions=[(os.POSIX_SPAWN_DUP2, writer, 1),
                                               (os.POSIX_SPAWN_OPEN, 2, os.devnull, os.O_WRONLY, 0)])
        except OSError:
            return False
        finally:
            os.close(writer)
        try:
            report = json.load(stream)
        except ValueError:
            return False
        finally:
            _, status = os.waitpid(pid, 0)
        return status == 0 and isinstance(report, dict) and report.get('supported') is True


def _terminal_line(raw: bytes) -> bytes:
    frame = raw.rstrip(b"\r\n").rsplit(b"\r", 1)[-1]
    return _SGR.sub(b"", frame)


def slice_build_policy(policy: ExecutionPolicy | None, fanout: int) -> ExecutionPolicy:
    """Cap default Cargo/CMake build parallelism across K concurrent slices when unset."""
    base = policy or ExecutionPolicy()
    if fanout < 2:
        return base
    jobs = str(max(1, (os.cpu_count() or 4) // fanout))
    extra = {
        k: jobs
        for k in ("CARGO_BUILD_JOBS", "CMAKE_BUILD_PARALLEL_LEVEL")
        if k not in os.environ and k not in base.env_dict()
    }
    return base.with_env(extra) if extra else base


def _bash_preview(stream, spill: Path, max_bytes: int = MAX_BASH_BYTES) -> tuple[str, bool]:
    return logstream.bash_preview_stream(
        stream,
        spill,
        max_bytes=max_bytes,
        head_bytes=BASH_HEAD_BYTES,
        tail_bytes=BASH_TAIL_BYTES,
        tip=_SPILL_GREP_TIP,
    )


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


class Write(IntFlag):
    TREE = 1
    EXTERNAL = 2


@dataclass(frozen=True)
class ApprovalRequest:
    title: str
    kind: str = 'execute'
    scope: str | None = None
    meta: dict | None = None


@dataclass(frozen=True)
class Effect:
    writes: Write = Write(0)
    check: str | None = None
    approval: ApprovalRequest | None = None
    exclusive: bool = False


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


def _req_str(arguments: dict, key: str, error: str) -> str:
    value = arguments.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(error)
    return value


def _opt_str(arguments: dict, key: str, default: str | None = None) -> str | None:
    value = arguments.get(key, default)
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


def _int_arg(arguments: dict, key: str, default: int, *,
             minimum: int, maximum: int | None = None) -> int:
    value = arguments.get(key, default)
    if value is None:
        return default
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        if maximum is not None:
            raise ValueError(f"{key} must be an integer between {minimum} and {maximum}")
        raise ValueError(f"{key} must be a positive integer")
    return value


def _required_literals(pattern: str) -> list[str]:
    """Return exact substrings that every match must contain."""
    def runs(nodes, flags):
        run = []
        for op, arg in nodes:
            if (op is _parser.LITERAL and not flags & re.IGNORECASE
                    and arg not in (0, 10, 13) and not 0xD800 <= arg <= 0xDFFF):
                run.append(chr(arg))
                continue
            if run:
                yield "".join(run)
                run.clear()
            if op is _parser.SUBPATTERN:
                _, add, remove, child = arg
                yield from runs(child, (flags | add) & ~remove)
            elif op in (_parser.MIN_REPEAT, _parser.MAX_REPEAT) and arg[0] >= 1:
                yield from runs(arg[2], flags)
        if run:
            yield "".join(run)

    parsed = _parser.parse(pattern, 0)
    return sorted(dict.fromkeys(runs(parsed, parsed.state.flags)), key=len, reverse=True)[:3]


def write_targets(name: str, arguments: dict) -> Iterable[str]:
    patch = arguments.get('patch')
    if name == 'edit' and isinstance(patch, str) and patch.strip():
        for op in _parse_codex_patch(patch):
            yield op['path']
            if op.get('move_to') is not None:
                yield op['move_to']
    elif isinstance(arguments.get('file_path'), str):
        yield arguments['file_path']


class Tools:
    """Tool definitions and executions bound to one branch view."""

    def __init__(self, *, db, workspace: str | Path | None = None, tree_id: str | None = None,
                 logical_workspace: Path | None = None,
                 snapshot_root: str | Path | None = None,
                 spill_dir: str | Path | None = _DEFAULT_SPILL, policy: ExecutionPolicy | None = None,
                 env: dict[str, str] | None = None,
                 protected: Iterable[str | Path] = (), allowed: Iterable[str] | None = None,
                 read_roots: Iterable[ReadMount | str | Path] | None = None,
                 path_prepend: Iterable[str | Path] | None = None, context_notes: tuple[str, ...] | None = None,
                 read_only_probe: bool = False, wire_definitions: list[dict] | None = None,
                 permissions: str = DEFAULT_PERMISSIONS,
                 verification_commands: Iterable[str] = (),
                 writable: Write = Write.TREE | Write.EXTERNAL, authorizer=None,
                 artifact_dir: str | Path | None = None) -> None:
        self.db = db
        self._media: dict[str, list[dict]] = {}
        self._media_lock = threading.Lock()
        self.permissions = normalise_permissions(permissions)
        self.tree_id = tree_id
        self.workspace: Path | None = None
        self.snapshot_root: Path | None = (
            Path(os.path.abspath(Path(snapshot_root).expanduser()))
            if snapshot_root is not None else None
        )
        if workspace is not None:
            root = Path(workspace)
            if root.is_symlink():
                raise ValueError("tool workspace must not be a symlink")
            root = root.resolve(strict=True)
            if not root.is_dir():
                raise ValueError("tool workspace must be a directory")
            self.workspace = root
        self.logical_workspace = Path(logical_workspace).resolve(strict=True) if logical_workspace else None
        policy = (policy or ExecutionPolicy()).with_env(env)
        # Omitted keeps the standalone Tools scratch space; explicit None is diskless.
        if spill_dir is _DEFAULT_SPILL:
            spill_dir = tempfile.mkdtemp(prefix="steward-spill-")
        self.spill_dir = Path(spill_dir).absolute() if spill_dir is not None else None
        sensitive = {Path(path).absolute() for path in config.sensitive_paths()}
        self.protected = sensitive | snapshots.database_files(db)
        self.protected.update((self.workspace or Path()) / path for path in protected)
        if self.workspace and self.logical_workspace:
            self.protected |= {self.workspace / path.relative_to(self.logical_workspace)
                               for path in self.protected if path.is_relative_to(self.logical_workspace)}
        self.protected |= {p.resolve() for p in self.protected if p.is_absolute()}
        # A published log can live inside a snapshot exclusion, never inside
        # private Steward state or a caller's explicit sensitive paths.
        self._log_exclusions = self.protected.copy()
        if self.spill_dir is not None:
            parent = self.spill_dir.parent
            if parent.name == 'spill' and parent in sensitive and self.spill_dir.name.startswith('s-'):
                config.validate_session_id(self.spill_dir.name[2:])
                self._log_exclusions.discard(parent)
            if '..' in self.spill_dir.parts or any(self.spill_dir.is_relative_to(p) for p in self._log_exclusions):
                raise ValueError(f'protected spill directory: {self.spill_dir}')
            self.protected.add(self.spill_dir)
        for root in policy.published_log_roots:
            if self._is_protected(root) or any(p.is_relative_to(root) for p in self.protected):
                raise ValueError(f'protected published log root: {root}')
        self.protected.update(policy.published_log_roots)
        self.protected.update(policy.protected_for(self.workspace))
        if self.workspace is not None:
            self._checked(self.workspace)
        else:
            # Snapshot names are rooted at a virtual '/', not the process cwd.
            self.protected |= {path.relative_to(path.anchor) for path in self.protected if path.is_absolute()}
            if self.snapshot_root is not None:
                self.protected |= {
                    path.relative_to(self.snapshot_root) for path in self.protected
                    if path.is_absolute() and path != self.snapshot_root and path.is_relative_to(self.snapshot_root)
                }
        roots = mount_read_roots(policy.read_roots if read_roots is None else read_roots,
                                 workspace=self.workspace or self.snapshot_root,
                                 protected=(p for p in self.protected if p.is_absolute()))
        writable_roots = mount_write_roots(policy.write_roots, workspace=self.workspace or self.snapshot_root,
                                           read_roots=roots, protected=(p for p in self.protected if p.is_absolute()))
        prepend = validate_path_prepend(policy.path_prepend if path_prepend is None else path_prepend)
        notes = policy.context_notes if context_notes is None else tuple(context_notes)
        if (roots, writable_roots, prepend, notes) != (
            policy.read_roots, policy.write_roots, policy.path_prepend, policy.context_notes
        ):
            policy = replace(policy, read_roots=roots, write_roots=writable_roots,
                             path_prepend=prepend, context_notes=notes)
        self.policy: ExecutionPolicy = policy
        raw_artifact_dir = artifact_dir if artifact_dir is not None else self.policy.artifact_dir
        self._artifact_dir: Path | None = (
            Path(os.path.abspath(Path(raw_artifact_dir).expanduser()))
            if raw_artifact_dir is not None else None
        )
        self._external_artifact_writes: list[str] = []
        self._mounts = {p: m for m in (*roots, *writable_roots) for p in (m.alias, m.canon)}
        if self.spill_dir is not None:
            with absolute_parent(self.spill_dir / 'logs' / 'entry', create=True, mode=0o700):
                pass  # Pin each component with O_NOFOLLOW, including the session namespace.
        self.read_only_probe = read_only_probe
        read_only = is_read_only_permission(self.permissions)
        self.writable = Write(0) if read_only_probe or read_only else writable
        self.authorizer = authorizer
        self._wire_definitions = wire_definitions
        self.allowed = frozenset(allowed) if allowed is not None else frozenset(TOOL_NAMES)
        self.verification_commands = tuple(dict.fromkeys(verification_commands))
        if any(not isinstance(command, str) or not command.strip() or len(command) >= 4000
               for command in self.verification_commands):
            raise ValueError("verification commands must be 1–3999 characters of shell text")
        unknown = self.allowed - set(TOOL_NAMES)
        if unknown and wire_definitions:
            unknown -= {d['function']['name'] for d in wire_definitions}
        if unknown:
            raise ValueError(f"unknown tools: {sorted(unknown)}")
        if read_only:
            self.allowed -= EXCLUSIVE_TOOLS if read_only_probe or self.permissions == 'read-only' else {'edit', 'write'}
            self.verification_commands = ()

    @property
    def env(self) -> dict[str, str]:
        return self.policy.env_dict()

    @property
    def read_roots(self) -> tuple[ReadMount, ...]:
        return self.policy.read_roots

    @property
    def write_roots(self) -> tuple[ReadMount, ...]:
        return self.policy.write_roots

    @property
    def path_prepend(self) -> tuple[Path, ...]:
        return self.policy.path_prepend

    @property
    def context_notes(self) -> tuple[str, ...]:
        return self.policy.context_notes

    @property
    def artifact_dir(self) -> Path | None:
        return self._artifact_dir

    def _is_trunk_writable(self) -> bool:
        return (
            bool(self.writable & Write.EXTERNAL)
            and not self.read_only_probe
            and _ACTIVE_ROLE.get() in (None, "trunk")
        )

    def _can_read_artifacts(self) -> bool:
        return (
            self._artifact_dir is not None
            and not self.read_only_probe
            and _ACTIVE_ROLE.get() != "probe"
        )

    def _record_artifact_writes(self, paths: Iterable[str]) -> None:
        items = [p for p in paths if p]
        if items:
            with self._media_lock:
                self._external_artifact_writes.extend(items)

    def consume_external_artifact_writes(self) -> list[str]:
        with self._media_lock:
            changed = list(dict.fromkeys(self._external_artifact_writes))
            self._external_artifact_writes.clear()
            return changed

    def subprocess_env(self, *, overrides: dict[str, str] | None = None, prepend_path: bool = True) -> dict[str, str]:
        """Build a fresh domain subprocess environment without exporting it process-wide."""
        env = {k: v for k, v in os.environ.items() if k not in SENSITIVE_ENV_KEYS}
        env.update(self.policy.env)
        env.pop(artifacts.ARTIFACT_ENV, None)
        env.update(overrides or {})
        if (self.workspace is not None and not (self.workspace / ".git").exists()
                and "GIT_CEILING_DIRECTORIES" not in env):
            ceilings = [str(self.workspace.parent)]
            if self.logical_workspace is not None and self.logical_workspace.parent != self.workspace.parent:
                ceilings.append(str(self.logical_workspace.parent))
            env["GIT_CEILING_DIRECTORIES"] = os.pathsep.join(ceilings)
        if prepend_path and self.path_prepend:
            prefix = os.pathsep.join(map(str, self.path_prepend))
            env['PATH'] = prefix + (os.pathsep + env['PATH'] if env.get('PATH') else '')
        return env

    # -- declarations ------------------------------------------------------

    def definitions(self) -> list[dict]:
        if self._wire_definitions is not None:
            return list(self._wire_definitions)
        definitions = {
            "read": _definition(
                "read",
                "Read a UTF-8 text file with 1-based line numbers. Returns at most 2000 lines or 50 KB; "
                "use offset/limit to paginate, or set outline=true on large files to inspect symbol declarations "
                "and line numbers before reading specific slices. Also previews images, timestamped GIF/video "
                "contact sheets and audio waveforms/spectrograms. SVG remains text.",
                {"file_path": _string("File path (absolute and ~/ paths when permitted), or session spill path."),
                 "offset": _integer("First 1-based line to return.", minimum=1, default=1),
                 "limit": _integer("Maximum number of lines (or outline symbols) to return.", minimum=1,
                                   maximum=MAX_READ_LINES, default=MAX_READ_LINES),
                 "crop": {"type": "array", "items": {"type": "integer", "minimum": 0}, "minItems": 4, "maxItems": 4,
                          "description": "1:1 detail [x, y, width, height] in source pixels (image or single frame)."},
                 "start_sec": {"type": "number", "minimum": 0, "description": "Start time for GIF, video or audio."},
                 "end_sec": {"type": "number", "exclusiveMinimum": 0, "description": "End time after start_sec."},
                 "frames": _integer("GIF/video samples; 1 for a full frame at start_sec.", minimum=1, maximum=16, default=9),
                 "outline": {"type": "boolean", "default": False,
                             "description": "Return a compact line-numbered symbol map (classes, functions, types, methods, headings) instead of full text."}},
                ["file_path"]),
            "edit": _definition(
                "edit",
                "Modify UTF-8 text files atomically via (1) `patch` (`*** Begin Patch` ... `*** End Patch` "
                "supporting `*** Add File:`, `*** Update File:` + optional `*** Move to:`, and `*** Delete File:` "
                "across multiple files/hunks), (2) `file_path` + `edits` list of `{old_string, new_string, replace_all?}`, "
                "or (3) `file_path` + `old_string` + `new_string`. Prefer `patch` or `edits` over separate `edit` calls "
                "for changes across multiple regions or files. Permissions and CRLF line endings are preserved.",
                {"file_path": _string("Target file path (used with old_string/new_string or edits)."),
                 "old_string": _string("Exact text to replace (single-replacement mode)."),
                 "new_string": _string("Replacement text (single-replacement mode)."),
                 "replace_all": {"type": "boolean", "default": False,
                                 "description": "Replace every occurrence instead of requiring uniqueness."},
                 "edits": {
                     "type": "array",
                     "description": "Ordered replacements applied atomically to file_path in one write.",
                     "items": {
                         "type": "object",
                         "properties": {
                             "old_string": _string("Exact text to replace."),
                             "new_string": _string("Replacement text."),
                             "replace_all": {"type": "boolean", "default": False},
                         },
                         "required": ["old_string", "new_string"],
                         "additionalProperties": False,
                     },
                 },
                 "patch": _string(
                     "Codex-style multi-file/multi-hunk patch starting with `*** Begin Patch` and ending with "
                     "`*** End Patch` (`*** Add File: path`, `*** Update File: path` with `@@` hunks and "
                     "space/`+`/`-` lines, `*** Delete File: path`). Validated in full before any disk change.")},
                []),
            "write": _definition(
                "write",
                "Create or fully replace a UTF-8 text file atomically. Parent directories are created.",
                {"file_path": _string("Target file path; external writes require full-access."),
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
                                      minimum=0, maximum=MAX_GREP_CONTEXT, default=0)},
                ["pattern"]),
            "bash": _definition(
                "bash",
                "Run a shell command in the workspace. Long output shows opening and closing lines; "
                "the full output is written to a spill file. The result ends with "
                "[exit code: N]. Pass a larger timeout_ms for compilers, test suites, and package "
                "installs or large dependency downloads (uv, pip, npm, pnpm, cargo).",
                {"command": _string("Shell command to run."),
                 "timeout_ms": _integer("Timeout in milliseconds.", minimum=1,
                                        maximum=MAX_BASH_TIMEOUT_MS, default=DEFAULT_BASH_TIMEOUT_MS)},
                ["command"]),
        }
        return [definitions[name] for name in TOOL_NAMES if name in self.allowed]

    def is_exclusive(self, name: str) -> bool:
        return name in EXCLUSIVE_TOOLS

    def mutates_state(self, name: str) -> bool:
        return not self.read_only_probe and name in ("edit", "write")

    def resolve_call(self, name: str, arguments: dict) -> tuple[str, dict]:
        return name, arguments

    def effect(self, name: str, arguments: dict) -> Effect:
        exclusive = self.is_exclusive(name)
        if name == 'bash' and name in self.allowed and not self.read_only_probe:
            scope = None if self.permissions == 'read-only-exec' else 'bash'
            return Effect(check=arguments.get('command'), approval=ApprovalRequest('bash', scope=scope),
                          exclusive=exclusive)
        writes = Write(0)
        if name in ('edit', 'write') and (
            self.write_roots or self._artifact_dir is not None or self.permissions == 'full-access'
        ):
            for path in write_targets(name, arguments):
                if self._artifact_rel(path) is not None:
                    writes |= Write.EXTERNAL
                elif self.write_roots or self.permissions == 'full-access':
                    writes |= Write.EXTERNAL if Path(self.write_cache_key(path)).is_absolute() else Write.TREE
                elif self.mutates_state(name):
                    writes |= Write.TREE
        elif self.mutates_state(name):
            writes = Write.TREE
        return Effect(writes, exclusive=exclusive)

    async def resolve_effect(self, name: str, arguments: dict) -> Effect:
        return self.effect(name, arguments)

    def write_denied(self, name: str) -> str:
        if name in TOOL_NAMES and name not in self.allowed:
            return f'tool is not available in this view: {name}'
        return 'read-only mode forbids this write; external actions are trunk-only'

    def has_verifier(self) -> bool:
        return not self.read_only_probe and not is_read_only_permission(self.permissions) and 'bash' in self.allowed

    def extract_receipt(self, call, text: str) -> tuple[str, int] | None:
        from .context import exit_code

        if self.read_only_probe or call.name != "bash":
            return None
        rc = exit_code(text)
        return (str(call.arguments.get("command", "")), rc) if rc is not None else None

    def bash_hint(self, command: str, output: str, exit_code: int) -> str | None:
        """Optional domain advice, separate from the immutable command observation."""
        if (exit_code != 0 and self.workspace is not None
                and not (self.workspace / ".git").exists()
                and "not a git repository" in (output or "").lower()):
            return NOGIT_BASH_HINT
        return None

    def write_hint(self, name: str) -> str | None:
        """Optional condition explaining when a routed tool requires the write route."""
        return None

    # -- invocation construction ------------------------------------------

    def attach_media(self, task_id: str, images: list[dict]) -> None:
        if images:
            with self._media_lock:
                self._media[task_id] = images

    def pop_media(self, task_id: str) -> list[dict]:
        with self._media_lock:
            return self._media.pop(task_id, [])

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if self.read_only_probe and name not in ("read", "glob", "grep"):
            return self._error_invocation(task_id, f'Error: {_PROBE_ERROR}')
        if name not in self.allowed:
            raise ValueError(f"tool is not available in this view: {name}")
        if not isinstance(arguments, dict):
            raise ValueError("tool arguments must be a JSON object")
        if name == "bash":
            return self._bash_invocation(arguments, task_id)

        async def run() -> str:
            try:
                if name in ("glob", "grep"):
                    return await self._search(name, arguments)
                if name == 'read':
                    path = _req_str(arguments, 'file_path', 'read requires file_path')
                    suffix = Path(path.strip()).suffix.lower()
                    if suffix in media.SUPPORTED:
                        data, source_key = await asyncio.to_thread(self._read_media_source, path)
                        text, images = await media.inspect(
                            self.db, suffix, data, arguments, self.subprocess_env(),
                            source_key=source_key,
                        )
                        self.attach_media(task_id, images)
                        return text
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

    def spill_output(self, text: str | bytes, *, source: str = 'tool', max_bytes: int = MAX_BASH_BYTES) -> str:
        """Bound UTF-8 output, retaining the original bytes for published logs.

        Count the marker in the budget whenever it fits. For a budget smaller
        than the absolute locator itself, only the locator is extra.
        """
        if type(max_bytes) is not int or max_bytes < 1:
            raise ValueError('max_bytes must be a positive integer')
        data = text if isinstance(text, bytes) else text.encode()
        preview = data
        if isinstance(text, bytes) and len(data) <= max_bytes:
            text = data.decode(errors='replace')
            preview = text.encode()
        if len(preview) <= max_bytes:
            return text

        marker = '\n...[truncated]...\n'
        if self.spill_dir is not None:
            log = self._publish_output(data, source)
            marker = f'\n...[truncated; full output at {log}]...\n'
            if len((marker + _SPILL_GREP_TIP).encode()) + 8 <= max_bytes:
                marker = marker[:-1] + _SPILL_GREP_TIP + '\n'
        elif len(marker) + 8 > max_bytes:  # Leave room for two full UTF-8 codepoints.
            marker = '...' if max_bytes >= 11 else ''

        # Never cut a codepoint or a locator, even for a budget shorter than the path.
        budget = max_bytes - len(marker.encode())
        if budget < 0:
            budget = max_bytes
        head = min(budget // 2, 4 * 1024)
        tail = len(preview) - (budget - head)
        return preview[:head].decode(errors='ignore') + marker + preview[tail:].decode(errors='ignore')

    def _publish_output(self, data: bytes, source: str) -> Path:
        label = re.sub(r'[^A-Za-z0-9_-]', '-', source).strip('-_')[:32] or 'tool'
        log = self.spill_dir / 'logs' / f'{label}-{uuid.uuid4().hex}.log'
        part = self.spill_dir / 'work' / f'{log.stem}.part'
        with absolute_parent(part, create=True, mode=0o700) as (src, name), absolute_parent(log) as (dst, target):
            fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=src)
            try:
                with os.fdopen(fd, 'wb') as stream:
                    stream.write(data)
                os.replace(name, target, src_dir_fd=src, dst_dir_fd=dst)
            except BaseException:
                with suppress(FileNotFoundError):
                    os.unlink(name, dir_fd=src)
                raise
        return log

    def _bash_invocation(self, arguments: dict, task_id: str) -> Invocation:
        command = _req_str(arguments, "command", "bash requires a non-empty command string")
        timeout_ms = _int_arg(
            arguments, "timeout_ms", DEFAULT_BASH_TIMEOUT_MS, minimum=1, maximum=MAX_BASH_TIMEOUT_MS)
        if self.workspace is None:
            return self._error_invocation(task_id, "Error: bash requires a physical workspace")
        if self.spill_dir is None:
            return self._error_invocation(task_id, "Error: bash requires a spill directory")

        token = uuid.uuid4().hex
        work = self.spill_dir / 'work' / token
        script_path = work / f'cmd-{token}.sh'
        part = work / f'out-{token}.part'
        log = self.spill_dir / 'logs' / f'bash-{token}.log'
        text, truncated = '', False

        # The wrapper prepends PATH after login initialization, not before /etc/profile.
        env = self.subprocess_env(prepend_path=False)
        expose_artifacts = (
            self._artifact_dir is not None
            and self._is_trunk_writable()
            and self.workspace is not None
        )
        if expose_artifacts:
            env[artifacts.ARTIFACT_ENV] = str(artifacts.ensure_artifact_dir(self._artifact_dir))
        before_art: dict[str, tuple[int, str]] | None = None

        @contextmanager
        def resources(record):
            nonlocal text, truncated, before_art
            if expose_artifacts:
                before_art = artifacts.snapshot_artifacts(self._artifact_dir)
            # Allocate only after permission is granted, and clean up even if the
            # batch is cancelled and its result formatter is never called.
            with absolute_parent(part, create=True, mode=0o700) as (fd, name):
                try:
                    self._atomic_write(script_path, command.encode(), 0o600)
                    os.close(os.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600, dir_fd=fd))
                    yield
                    if record.cleanup is Cleanup.INCOMPLETE:
                        text = '[command children not fenced; output not published]\n'
                    else:
                        captured = (getattr(record.result, 'stdout', b'') or b'') + (getattr(record.result, 'stderr', b'') or b'')
                        if captured and not part.stat().st_size:
                            self._atomic_write(part, captured, 0o600)
                        with self._open_binary(part) as stream:
                            # Non-empty previews already include their final newline.
                            overhead = len(self._finish_bash(record, '').encode())
                            text, truncated = _bash_preview(stream, log, MAX_BASH_BYTES - overhead)
                finally:
                    with suppress(FileNotFoundError):
                        os.unlink(script_path.name, dir_fd=fd)
                    if not truncated and record.cleanup is not Cleanup.INCOMPLETE:
                        with suppress(FileNotFoundError):
                            os.unlink(name, dir_fd=fd)
                        work.rmdir()
                    if expose_artifacts and before_art is not None:
                        after_art = artifacts.snapshot_artifacts(self._artifact_dir)
                        changed = sorted(
                            rel for rel in (before_art.keys() | after_art.keys())
                            if before_art.get(rel) != after_art.get(rel)
                        )
                        self._record_artifact_writes(changed)

        def finish(record):
            if truncated:
                with absolute_parent(part) as (src, name), absolute_parent(log) as (dst, target):
                    os.replace(name, target, src_dir_fd=src, dst_dir_fd=dst)
                work.rmdir()
            return self._finish_bash(record, text)

        no_login = env.get("STEWARD_BASH_LOGIN") == "0"
        wrapper = [sys.executable, '-c', _CHDIR_EXEC, str(self.workspace)]
        redirect = 'exec </dev/null >"$1" 2>&1; '
        output, source = str(part), str(script_path)
        if self.logical_workspace and self.logical_workspace != self.workspace:
            binary = resolve_binary()
            env['STEWARD_SANDBOX_BACKEND'] = 'none'
            if env.get('STEWARD_SANDBOX') != 'off' and _sandbox_supported(binary):
                wrapper = [str(binary), '--sandbox-exec', '--probed', '--physical-root', str(self.workspace),
                           '--logical-cwd', str(self.logical_workspace), '--private-tmp',
                           '--bash-files', source, output, '--mask', str(config.config_path().absolute().parent)]
                db_path = Path(self.db.db_path).absolute()
                if db_path.parent.name == 'sessions':
                    wrapper.extend(['--mask', str(db_path.parent.parent)])
                wrapper.append('--')
                # Rust pre-opens stdin/stdout before masking the store. Preserve the
                # script on fd 3 and give the command its usual empty stdin.
                redirect = 'exec 3<&0 </dev/null; '
                output, source = '', '/dev/fd/3'
            elif env.get('STEWARD_SANDBOX') == 'require':
                return self._error_invocation(task_id, 'Error: required workspace sandbox is unavailable')
        script = redirect + 'BASH_BIN="$BASH"; [ -n "$3" ] && export PATH="$3${PATH:+:$PATH}"; exec "$BASH_BIN" "$2"'
        argv = [*wrapper, 'bash', '-c' if no_login else '-lc', script, 'steward-bash', output, source,
                os.pathsep.join(str(p) for p in self.path_prepend)]
        if self.read_roots:
            env["STEWARD_READ_ROOTS_JSON"] = json.dumps([str(m.canon) for m in self.read_roots], ensure_ascii=False)
        else:
            env.pop("STEWARD_READ_ROOTS_JSON", None)
        if "GIT_PAGER" not in self.env:
            env["GIT_PAGER"] = "cat"
        if "PAGER" not in self.env:
            env["PAGER"] = "cat"
        fanout = getattr(self, "_build_fanout", 1)
        if fanout >= 2:
            jobs = str(max(1, (os.cpu_count() or 4) // fanout))
            for k in ("CARGO_BUILD_JOBS", "CMAKE_BUILD_PARALLEL_LEVEL"):
                if k not in env and k not in self.env:
                    env[k] = jobs
        env["STEWARD_WORKSPACE"] = str(self.workspace)
        env["PWD"] = str(self.workspace)
        spec = CommandSpec(task_id, argv, timeout_ms / 1000.0, env=env, grace=2.0, resources=resources)
        return Invocation(spec, finish)

    def _finish_bash(self, record: TaskRecord, text: str) -> str:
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

        if record.cleanup is Cleanup.INCOMPLETE:
            rc = -1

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
        raise ValueError(f"unknown tool: {name}")

    async def _search(self, name, arguments):
        base = _opt_str(arguments, "path")
        if name == "glob":
            base, query = _glob_target(base, _opt_str(arguments, "pattern", "*") or "*")
            scan = _scan_mount_glob
        else:
            query, scan = arguments, _scan_mount_grep
        if self._mounts and base and base != "." and self._spill_path(base) is None:
            mount, rel = await asyncio.to_thread(self._mount_target, base)
            if mount:
                return await asyncio.to_thread(scan, mount, rel, query, self.protected)
        return self._glob(base, query) if name == "glob" else self._grep(arguments)

    # -- path safety -------------------------------------------------------

    def _allowed_roots_hint(self, *, write: bool = False, mounts_only: bool = False) -> str:
        roots: list[str] = []
        if not mounts_only:
            roots.append(str(self.workspace) if self.workspace is not None else 'snapshot-relative paths')
        if not write:
            roots.extend(str(m.canon) for m in self.read_roots)
        roots.extend(str(m.canon) for m in self.write_roots)
        if not write and not mounts_only and (self.spill_dir is not None or self.policy.published_log_roots):
            roots.append('session spill logs')
        return f"Allowed roots: {', '.join(roots)}" if roots else 'Allowed roots: (none)'

    def _boundary_error(self, message: str, *, write: bool = False, mounts_only: bool = False) -> ValueError:
        if any(marker in message for marker in ('outside workspace', 'snapshot-relative', 'not under an authorized mount')):
            sep = ' ' if message.endswith('.') else '. '
            message = f'{message}{sep}{self._allowed_roots_hint(write=write, mounts_only=mounts_only)}'
        return ValueError(message)

    def _workspace_relative(self, raw: str, workspace: Path | None, *, snapshot_root: Path | None = None,
                            write: bool = False) -> str:
        try:
            return workspace_relative(raw, workspace, snapshot_root=snapshot_root)
        except ValueError as exc:
            raise self._boundary_error(str(exc), write=write) from exc

    def _workspace_alias(self, raw: str, *, write: bool = False) -> str:
        """Translate Bash's canonical workspace before host resolution or authorization."""
        if self.workspace is None or self.logical_workspace in (None, self.workspace):
            return raw
        path = Path(raw.strip().replace('\\', '/'))
        if not path.is_relative_to(self.logical_workspace):
            return raw
        relative = path.relative_to(self.logical_workspace)
        mapped = str(self.workspace / relative)
        if '..' in relative.parts:
            # Never turn a logical parent traversal into access to a sibling scratch tree.
            self._workspace_relative(mapped, self.workspace, write=write)
        return mapped

    def _is_allowed_spill_file(self, path: Path) -> bool:
        return bool(_SPILL_NAME.fullmatch(path.name)
                    and ((self.spill_dir is not None and path.parent == self.spill_dir / 'logs')
                         or path.parent in self.policy.published_log_roots)
                    and not any(path.is_relative_to(p) for p in self._log_exclusions))

    def _spill_path(self, raw: str) -> Path | None:
        raw = raw.strip().replace("\\", "/")
        path = Path(raw).expanduser() if raw.startswith("~/") else Path(raw)
        if not path.is_absolute() and (self.workspace or self.snapshot_root):
            path = (self.workspace or self.snapshot_root) / path
        if ((self.spill_dir is not None and path.is_relative_to(self.spill_dir))
                or any(path.is_relative_to(root) for root in self.policy.published_log_roots)):
            if not self._is_allowed_spill_file(path):
                raise ValueError(f'protected spill path: {path}; expected a published session log file')
            return path  # _open_binary verifies regular file and refuses symlinks in every component.
        return None

    def resolve_read_path(self, raw: str, *, mounts_only: bool = False) -> Path:
        """Resolve a scoped physical read, never falling back to unrestricted host I/O."""
        path = None if mounts_only else self._spill_path(raw)
        if path is None:
            raw = self._workspace_alias(raw)
            mount, rel = self._mount_target(raw)
            if mount:
                path = self._checked(mount.canon / rel)
            elif mounts_only or self.workspace is None:
                raise self._boundary_error(f'not under an authorized mount: {raw}', mounts_only=mounts_only)
            else:
                path = self._checked(self.workspace / self._workspace_relative(raw, self.workspace))
        if path.resolve(strict=True) != path:
            raise ValueError(f'refusing to follow a symlink: {raw}')
        return path

    def _artifact_rel(self, raw_path: str) -> str | None:
        if self._artifact_dir is None or not isinstance(raw_path, str):
            return None
        cleaned = raw_path.strip().replace("\\", "/")
        if not cleaned:
            return None
        if "\0" in cleaned:
            raise ValueError(f"invalid relative file path: {raw_path!r}")
        requested = Path(self._workspace_alias(cleaned)).expanduser()
        if not requested.is_absolute():
            if self.workspace is None:
                return None
            requested = self.workspace / requested
        art_root = self._artifact_dir
        path = Path(requested.anchor)
        in_art = False
        for part in requested.parts[1:]:
            if part in ("", "."):
                continue
            if part == "..":
                if in_art and path == art_root:
                    raise ValueError(f"path escapes artifact directory: {raw_path}")
                path = path.parent
                continue
            path /= part
            if not in_art:
                if path == art_root:
                    if art_root.parent.is_symlink() or path.is_symlink():
                        raise ValueError(f"refusing to follow a symlink in artifact directory: {raw_path}")
                    in_art = True
            elif path.is_symlink():
                raise ValueError(f"refusing to follow a symlink in artifact directory: {raw_path}")
        if not in_art or path == art_root:
            return None
        rel = path.relative_to(art_root).as_posix()
        validate_relative_parts(rel)
        return rel

    def _artifact_path_rel(self, path: Path) -> str | None:
        if self._artifact_dir is None:
            return None
        try:
            rel = path.relative_to(self._artifact_dir).as_posix()
        except ValueError:
            return None
        if rel in ("", "."):
            return None
        validate_relative_parts(rel)
        return rel

    @staticmethod
    def _fdopen_regular(fd: int, label: str, *, reject_hardlinks: bool = False):
        try:
            st = os.fstat(fd)
            if stat.S_ISDIR(st.st_mode):
                raise ValueError(f"not a file: {label}")
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"not a regular file: {label}")
            if reject_hardlinks and st.st_nlink != 1:
                raise ValueError(f"refusing to read hardlinked artifact: {label}")
            return os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise

    def _open_artifact_binary(self, rel: str, label: str):
        if not self._can_read_artifacts():
            raise ValueError("artifact directory reads are not allowed in read-only probe")
        assert self._artifact_dir is not None
        try:
            with artifacts.open_artifact_dir(self._artifact_dir, create=False) as art_fd:
                with file_parent(art_fd, rel) as (parent, name):
                    fd = os.open(name, READ_FLAGS, dir_fd=parent)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise FileNotFoundError(f"file not found: {label}") from exc
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(f"refusing to follow a symlink: {label}") from exc
            raise
        return self._fdopen_regular(fd, label, reject_hardlinks=True)

    @contextmanager
    def open_readable(self, raw: str, *, mounts_only: bool = False):
        """Pin each ancestor, then check and read the same regular file descriptor."""
        if not mounts_only and (art_rel := self._artifact_rel(raw)) is not None:
            with self._open_artifact_binary(art_rel, raw) as stream:
                yield stream
            return
        path = self.resolve_read_path(raw, mounts_only=mounts_only)
        with self._open_binary(path, raw) as stream:
            yield stream

    def _classify_mount(self, raw: str) -> tuple[str, ReadMount | None, str]:
        if not self._mounts:
            return "none", None, ""
        requested = Path(self._workspace_alias(raw).strip().replace("\\", "/")).expanduser()
        if not requested.is_absolute():
            if self.workspace is None:
                return "none", None, ""
            requested = self.workspace / requested
        path = Path(requested.anchor)
        mount = None
        label = ''
        # Normalize one component at a time: '..' must never erase a denial.
        for part in requested.parts[1:]:
            if part == "..":
                if mount and path == mount.canon:
                    return "denied", mount, f"path escapes {label} mount: {raw}"
                path = path.parent
                continue
            path /= part
            if mount is None:
                mount = self._mounts.get(path)
                if mount:
                    label = 'writable' if mount in self.write_roots else 'read-only'
                    path = mount.canon
            elif path.is_symlink():
                return "denied", mount, f"refusing to follow symlink inside {label} mount: {raw}"
            elif self._is_protected(path):
                return "denied", mount, f"refusing to access a protected path: {path}"
        if mount is None:
            return "none", None, ""
        return "mount", mount, path.relative_to(mount.canon).as_posix() if path != mount.canon else ""

    def _mount_target(self, raw, *, write=False):
        kind, mount, rel = self._classify_mount(raw)
        if write and mount in self.read_roots:
            raise ValueError(f"cannot modify read-only mount: {raw}")
        if kind == "denied":
            raise ValueError(rel)
        return mount, rel

    def _is_protected(self, path: Path) -> bool:
        return path in self.protected or not self.protected.isdisjoint(path.parents)

    def _checked(self, path: Path) -> Path:
        if self._is_protected(path):
            raise ValueError(f"refusing to access a protected path: {path}")
        return path

    def _snapshot_path(self, raw: str) -> str:
        relative = self._workspace_relative(raw, None, snapshot_root=self.snapshot_root)
        return str(self._checked(Path(relative)))

    def _physical_path(self, raw: str) -> Path:
        if self.workspace is None:
            raise ValueError("editing requires a physical workspace")
        raw = self._workspace_alias(raw)
        if is_read_only_permission(self.permissions):
            return self._checked(self.workspace / self._workspace_relative(raw, self.workspace))
        path = self._checked(self.workspace / Path(raw.strip().replace("\\", "/")).expanduser())
        resolved = path.resolve()
        if self._write_mount(resolved):
            raise ValueError(f"use a direct mounted path; refusing to follow a symlink: {raw}")
        return self._checked(resolved)

    def _write_mount(self, path: Path) -> ReadMount | None:
        return next((m for m in self.write_roots if path.is_relative_to(m.canon)), None)

    def _writable_path(self, raw: str) -> Path:
        if (art_rel := self._artifact_rel(raw)) is not None:
            if not self._is_trunk_writable():
                raise ValueError("artifact directory writes are allowed on writable Trunk only")
            assert self._artifact_dir is not None
            return self._artifact_dir / art_rel
        path = self._write_path(raw)
        writes = Write.TREE if self.workspace and path.is_relative_to(self.workspace) else Write.EXTERNAL
        if writes & ~self.writable:
            raise ValueError(self.write_denied('write'))
        return path

    def _write_path(self, raw: str) -> Path:
        if (art_rel := self._artifact_rel(raw)) is not None:
            assert self._artifact_dir is not None
            return self._artifact_dir / art_rel
        raw = self._workspace_alias(raw, write=True)
        mount, rel = self._mount_target(raw, write=True)
        if mount:
            if not rel:
                raise ValueError(f"not a file: {raw}")
            return self._checked(mount.canon / rel)
        if self.workspace is None:
            raise ValueError("editing requires a physical workspace")
        if self.permissions != "full-access":
            return self._checked(self.workspace / self._workspace_relative(raw, self.workspace, write=True))
        path = self._checked(self.workspace / Path(raw.strip().replace("\\", "/")).expanduser())
        path = Path(os.path.normpath(path.parent.resolve() / path.name))
        if self._mount_target(str(path), write=True)[0]:
            raise ValueError(f"use a direct mounted path; refusing to follow a symlink: {raw}")
        if path.is_symlink():
            if self.read_roots:
                self._mount_target(str(path.resolve()), write=True)
            raise ValueError(f"refusing to replace a symlink: {raw}")
        return self._checked(path)

    @contextmanager
    def _write_parent(self, path: Path, *, create=False):
        if (art_rel := self._artifact_path_rel(path)) is not None:
            assert self._artifact_dir is not None
            with artifacts.open_artifact_dir(self._artifact_dir, create=create) as art_fd:
                with file_parent(art_fd, art_rel, create=create, mode=0o700) as leaf:
                    yield leaf
        elif mount := self._write_mount(path):
            # A grant never allows recreating a missing root or any of its ancestors.
            with absolute_parent(mount.canon) as (parent, name), open_directory(name, parent) as fd:
                with file_parent(fd, path.relative_to(mount.canon).as_posix(), create=create) as leaf:
                    yield leaf
        else:
            with absolute_parent(path, create=create) as leaf:
                yield leaf

    def _display(self, path: Path) -> str:
        return str(path.relative_to(self.workspace) if self.workspace and path.is_relative_to(self.workspace) else path)

    def read_cache_key(self, raw: str) -> str | None:
        if (art_rel := self._artifact_rel(raw)) is not None:
            return f"artifact:{art_rel}"
        if self._spill_path(raw) is not None:
            return None
        mount, rel = self._mount_target(raw)
        if mount:
            return str(mount.canon / rel)
        if self.workspace is None:
            return self._snapshot_path(raw)
        return self._display(self._physical_path(raw))

    def write_cache_key(self, raw: str) -> str:
        return self._display(self._write_path(raw))

    def _walk_files(self, root: Path) -> Iterable[str]:
        mounts = {m.canon for m in self._mounts.values()}
        if mounts:
            root = root.resolve()
        if ".git" in root.parts or any(root.is_relative_to(p) for p in mounts):
            return

        def onerror(exc):
            if not isinstance(exc, (FileNotFoundError, PermissionError)) or Path(exc.filename) == root:
                raise exc

        for parent, dirs, files in os.walk(root, followlinks=False, onerror=onerror):
            directory = Path(parent)
            dirs[:] = sorted(d for d in dirs if d != ".git" and not self._is_protected(directory / d)
                             and directory / d not in mounts)
            for name in sorted(files):
                path = directory / name
                with suppress(FileNotFoundError, PermissionError):
                    if name != ".git" and not self._is_protected(path) and stat.S_ISREG(path.lstat().st_mode):
                        yield self._display(path)

    def _search_files(self, raw: str) -> tuple[str, Iterable[str]]:
        if self.workspace is None:
            prefix = self._snapshot_path(raw)
            if self.tree_id is None:
                raise ValueError("no snapshot is available for this view")
            all_files = snapshots.list_files(self.db, self.tree_id)
            if prefix != ".":
                matched = [p for p in all_files if p == prefix or p.startswith(prefix + "/")]
                if not matched:
                    raise FileNotFoundError(f"path not found: {raw}")
                return prefix, [p for p in matched if not self._is_protected(Path(p))]
            return prefix, (p for p in all_files if not self._is_protected(Path(p)))
        raw = self._workspace_alias(raw).strip().replace("\\", "/")
        read_only = is_read_only_permission(self.permissions)
        if not read_only:
            raw = str(Path(raw).expanduser())
        try:
            prefix = self._workspace_relative(raw, self.workspace)
        except ValueError:
            if read_only:
                raise
            root = self._physical_path(raw)
            prefix = None  # An explicit host path, outside the workspace index.
        else:
            root = self._checked(self.workspace / prefix)
        if prefix != ".":
            mode = root.stat().st_mode
            if stat.S_ISREG(mode):
                shown = self._display(root)
                return shown, (shown,)
            if not stat.S_ISDIR(mode):
                raise ValueError(f"not a regular file: {raw}")
            if prefix is None:
                return self._display(root), self._walk_files(root)
        files = (relative for relative, _ in snapshots.workspace_files(
            self.workspace, protected=self.protected, db=self.db))
        if prefix == ".":
            return prefix, files
        selected = [p for p in files if p == prefix or p.startswith(prefix + "/")]
        if not selected and not read_only:
            return prefix, self._walk_files(root)
        return prefix, selected

    # -- read --------------------------------------------------------------

    def _read_media_source(self, raw: str) -> tuple[bytes, str]:
        data = self._media_bytes(raw)
        key = self.read_cache_key(raw)
        return data, str(key) if key is not None else raw.strip()

    def _media_bytes(self, raw: str) -> bytes:
        if (art_rel := self._artifact_rel(raw)) is not None:
            with self._open_artifact_binary(art_rel, raw) as stream:
                if os.fstat(stream.fileno()).st_size > media.MAX_BYTES:
                    raise ValueError('media exceeds the 256 MiB read limit')
                return stream.read(media.MAX_BYTES + 1)
        spill = self._spill_path(raw)
        raw = self._workspace_alias(raw)
        mount, rel = self._mount_target(raw) if spill is None else (None, "")
        if mount:
            if not rel:
                raise ValueError('not a file')
            path = self._checked(mount.canon / rel)
        elif spill is not None:
            path = spill
        elif self.workspace is None:
            if self.tree_id is None:
                raise ValueError('no snapshot is available for this view')
            return snapshots.read_bytes(self.db, self.tree_id, self._snapshot_path(raw), media.MAX_BYTES)
        elif not is_read_only_permission(self.permissions):
            path = self._checked(Path(os.path.normpath(
                self.workspace.resolve() / Path(raw.strip().replace('\\', '/')).expanduser())))
            if path.exists() and path.resolve(strict=True) != path or path.is_symlink():
                raise ValueError(f'refusing to follow a symlink: {raw}')
        else:
            path = self._checked(self.workspace / self._workspace_relative(raw, self.workspace))
        with self._open_binary(path, raw) as stream:
            if os.fstat(stream.fileno()).st_size > media.MAX_BYTES:
                raise ValueError('media exceeds the 256 MiB read limit')
            return stream.read(media.MAX_BYTES + 1)

    def _read(self, arguments: dict) -> str:
        file_path = _req_str(arguments, "file_path", "read requires file_path")
        offset = _int_arg(arguments, "offset", 1, minimum=1)
        limit = min(_int_arg(arguments, "limit", MAX_READ_LINES, minimum=1), MAX_READ_LINES)
        outline = arguments.get("outline", False)
        if outline is None:
            outline = False
        if type(outline) is not bool:
            raise ValueError("outline must be a boolean")

        markdown = Path(file_path).suffix.lower() in {".md", ".markdown", ".mdx"}
        if (art_rel := self._artifact_rel(file_path)) is not None:
            return self._read_artifact(
                art_rel, file_path, offset=offset, limit=limit, outline=outline, markdown=markdown
            )
        spill = self._spill_path(file_path)
        mount, rel = self._mount_target(file_path) if spill is None else (None, "")
        if mount:
            if not rel:
                raise ValueError("not a file")
            return logstream.read_stream_paged(
                self._open_binary(mount.canon / rel, file_path),
                is_spill=False,
                offset=offset,
                limit=limit,
                max_read_bytes=MAX_READ_BYTES,
                max_line_chars=MAX_LINE_CHARS,
                outline=outline,
                markdown=markdown,
                outline_fn=_outline_symbol,
            )
        if spill is None and self.workspace is None:
            if self.tree_id is None:
                raise ValueError("no snapshot is available for this view")
            relative = self._snapshot_path(file_path)
            lines = iter(snapshots.read_text(self.db, self.tree_id, relative).splitlines())
        else:
            path = spill or self._physical_path(file_path)
            return logstream.read_stream_paged(
                self._open_binary(path, file_path),
                is_spill=spill is not None,
                offset=offset,
                limit=limit,
                max_read_bytes=MAX_READ_BYTES,
                max_line_chars=MAX_LINE_CHARS,
                outline=outline,
                markdown=markdown,
                outline_fn=_outline_symbol,
            )

        if outline:
            return _format_outline(lines, offset=offset, limit=limit, markdown=markdown)

        selected: list[tuple[int, str]] = []
        total = 0
        used = 0
        for line_number, line in enumerate(lines, 1):
            total += 1
            if line_number < offset:
                continue
            original_length = len(line)
            if original_length > MAX_LINE_CHARS:
                line = line[:MAX_LINE_CHARS] + f" ... [line truncated from {original_length} chars]"
            size = len(f"{line_number}: {line}\n".encode("utf-8"))
            if len(selected) == limit or used + size > MAX_READ_BYTES:
                total += sum(1 for _ in lines)
                break
            selected.append((line_number, line))
            used += size
        if total == 0:
            return "(End of file - total 0 lines)"
        if not selected:
            raise ValueError(f"offset {offset} is beyond end of file ({total} lines)")
        first = selected[0][0]
        last = selected[-1][0]
        footer = (
            f"(End of file - total {total} lines)" if last >= total
            else f"(Showing lines {first}-{last} of {total}. Use offset={last + 1} to continue, or outline=true for symbol map.)"
        )
        body = "\n".join(f"{number}: {line}" for number, line in selected)
        return f"{body}\n\n{footer}"

    def _read_artifact(self, art_rel: str, file_path: str, *, offset: int, limit: int,
                       outline: bool, markdown: bool) -> str:
        suffix = Path(art_rel).suffix.lower()
        with self._open_artifact_binary(art_rel, file_path) as stream:
            st = os.fstat(stream.fileno())
            sample = stream.read(65_536)
            is_binary = b"\0" in sample
            if not is_binary:
                decoder = codecs.getincrementaldecoder("utf-8")("strict")
                try:
                    decoder.decode(sample, final=(len(sample) >= st.st_size))
                except UnicodeDecodeError:
                    is_binary = True
            if not is_binary and st.st_size > _ARTIFACT_BINARY_MAX_TEXT and suffix not in _ARTIFACT_TEXT_SUFFIXES:
                is_binary = True
            if is_binary:
                digest = hashlib.sha256(sample)
                while chunk := stream.read(1024 * 1024):
                    digest.update(chunk)
                return f"Binary artifact {art_rel}: {st.st_size} bytes, sha256={digest.hexdigest()[:16]}..."
            stream.seek(0)
            return logstream.read_stream_paged(
                stream,
                is_spill=False,
                offset=offset,
                limit=limit,
                max_read_bytes=MAX_READ_BYTES,
                max_line_chars=MAX_LINE_CHARS,
                outline=outline,
                markdown=markdown,
                outline_fn=_outline_symbol,
            )

    def _open_binary(self, path: Path, label: str = ""):
        shown = label or str(path)
        if (art_rel := self._artifact_path_rel(path)) is not None:
            return self._open_artifact_binary(art_rel, shown)
        try:
            with absolute_parent(path) as (parent, name):
                fd = os.open(name, READ_FLAGS, dir_fd=parent)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise FileNotFoundError(f"file not found: {shown}") from exc
        return self._fdopen_regular(fd, shown)

    # -- edit and write ----------------------------------------------------

    def _read_utf8_file(self, path: Path, label: str) -> str:
        with self._open_binary(path, label) as stream:
            raw = stream.read()
        if b"\0" in raw:
            raise ValueError(f"cannot edit binary file: {label}")
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"file is not valid UTF-8 text: {label}") from exc

    def _edit(self, arguments: dict) -> str:
        raw_patch = arguments.get("patch")
        if raw_patch is not None and not isinstance(raw_patch, str):
            raise ValueError("patch must be a string")
        patch = raw_patch if isinstance(raw_patch, str) and raw_patch.strip() else None

        raw_file = arguments.get("file_path")
        if raw_file is not None and not isinstance(raw_file, str):
            raise ValueError("edit requires file_path or patch")
        file_path = raw_file if isinstance(raw_file, str) and raw_file.strip() else None

        raw_edits = arguments.get("edits")
        if raw_edits is not None and not isinstance(raw_edits, list):
            raise ValueError("edits must be a non-empty list")
        edits = raw_edits if isinstance(raw_edits, list) and raw_edits else None

        raw_old = arguments.get("old_string")
        has_old = raw_old is not None and (not isinstance(raw_old, str) or bool(raw_old))
        raw_new = arguments.get("new_string")
        has_new = raw_new is not None and (not isinstance(raw_new, str) or bool(raw_new))

        if patch is not None:
            if file_path is not None or edits is not None or has_old or has_new:
                raise ValueError("edit `patch` cannot be combined with file_path/old_string/edits")
            return self._edit_patch(patch)

        if raw_patch is not None and file_path is None:
            raise ValueError("edit requires a non-empty patch string")
        if file_path is None:
            raise ValueError("edit requires file_path or patch")

        if edits is not None:
            if has_old or has_new:
                raise ValueError("edit `edits` cannot be combined with top-level old_string/new_string")
            items = edits
        else:
            if isinstance(raw_edits, list) and not has_old:
                raise ValueError("edits must be a non-empty list")
            items = [arguments]

        path = self._writable_path(file_path)
        original = self._read_utf8_file(path, file_path)
        current = original
        first_begin = 0
        first_ins = ""
        total_replacements = 0
        for idx, entry in enumerate(items):
            if not isinstance(entry, dict):
                raise ValueError(f"edits[{idx}] must be an object")
            old_string = entry.get("old_string")
            new_string = entry.get("new_string")
            if not isinstance(old_string, str) or not old_string:
                raise ValueError("edit requires a non-empty old_string")
            if not isinstance(new_string, str):
                raise ValueError("edit requires new_string")
            replace_all = entry.get("replace_all", False)
            if replace_all is None:
                replace_all = False
            if type(replace_all) is not bool:
                raise ValueError("replace_all must be a boolean")
            updated, begin, ins, count = _apply_one_replacement(
                file_path, current, old_string, new_string, replace_all)
            if updated == current:
                raise ValueError("edit produced no change")
            if idx == 0:
                first_begin, first_ins = begin, ins
            total_replacements += count
            current = updated

        if current == original:
            raise ValueError("edit produced no change")
        self._atomic_write(path, current.encode("utf-8"))
        if len(items) > 1:
            return f"Updated {file_path} ({len(items)} edits applied)"
        if items[0].get("replace_all") and total_replacements > 1:
            return f"Updated {file_path} ({total_replacements} replacements)"
        return _edit_preview(file_path, current, first_begin, first_ins)

    def _edit_patch(self, patch_text: str) -> str:
        ops = _parse_codex_patch(patch_text)
        if not ops:
            return "Success. No operations in patch."
        states: dict[Path, tuple[str | None, int]] = {}
        summary: list[str] = []

        def load_state(path: Path, label: str) -> tuple[str | None, int]:
            if path in states:
                return states[path]
            try:
                with self._write_parent(path) as (parent, name):
                    st = os.stat(name, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                state = (None, 0o644)
            else:
                if stat.S_ISLNK(st.st_mode):
                    raise ValueError(f"cannot patch symbolic link: {label}")
                if not stat.S_ISREG(st.st_mode):
                    raise ValueError(f"not a regular file: {label}")
                if self._artifact_path_rel(path) is not None and st.st_nlink > 1:
                    raise ValueError(f"refusing to modify hardlinked artifact: {label}")
                state = (self._read_utf8_file(path, label), stat.S_IMODE(st.st_mode))
            states[path] = state
            return state

        for op in ops:
            kind = op["kind"]
            raw_path = op["path"]
            path = self._writable_path(raw_path)
            rel_display = self._display(path)
            text, mode = load_state(path, raw_path)
            if kind == "add":
                if text is not None:
                    raise ValueError(f"cannot add '{raw_path}': file already exists (use Update File)")
                states[path] = (op["content"], 0o644)
                summary.append(f"A {rel_display}")
            elif kind == "delete":
                if text is None:
                    raise ValueError(f"cannot delete '{raw_path}': file not found")
                states[path] = (None, mode)
                summary.append(f"D {rel_display}")
            else:
                if text is None:
                    raise ValueError(f"cannot update '{raw_path}': file not found")
                newline = "\r\n" if "\r\n" in text else "\n"
                after_lf = _apply_codex_hunks(text.replace("\r\n", "\n"), op["hunks"], raw_path)
                after = after_lf.replace("\n", newline) if newline == "\r\n" else after_lf
                move_raw = op.get("move_to")
                if move_raw is not None:
                    dest = self._writable_path(move_raw)
                    if dest != path:
                        load_state(dest, move_raw)
                        states[dest] = (after, mode)
                        states[path] = (None, mode)
                        summary.append(f"M {self._display(dest)}")
                        continue
                states[path] = (after, mode)
                summary.append(f"M {rel_display}")

        # A move must publish its destination before retiring its source.
        for path, (content, mode) in states.items():
            if content is not None:
                self._atomic_write(path, content.encode("utf-8"), mode, create_parents=True)
        for path, (content, _) in states.items():
            if content is None:
                art_rel = self._artifact_path_rel(path)
                with self._write_parent(path) as (parent, name):
                    self._target_mode(parent, name, reject_hardlinks=art_rel is not None)
                    with suppress(FileNotFoundError):
                        os.unlink(name, dir_fd=parent)
                if art_rel is not None:
                    self._record_artifact_writes((art_rel,))
        return "Success. Updated the following files:\n" + "\n".join(summary)

    def _write(self, arguments: dict) -> str:
        file_path = _req_str(arguments, "file_path", "write requires file_path")
        content = arguments.get("content")
        if not isinstance(content, str):
            raise ValueError("write requires string content")
        path = self._writable_path(file_path)
        self._atomic_write(path, content.encode("utf-8"), create_parents=True)
        return f"Wrote {file_path} ({len(content.splitlines())} lines)"

    @staticmethod
    def _target_mode(parent: int, name: str, *, reject_hardlinks: bool = False) -> int:
        try:
            st = os.stat(name, dir_fd=parent, follow_symlinks=False)
        except FileNotFoundError:
            return 0o644
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"not a regular file: {name}")
        if reject_hardlinks and st.st_nlink > 1:
            raise ValueError(f"refusing to modify hardlinked artifact: {name}")
        return stat.S_IMODE(st.st_mode)

    def _atomic_write(self, path: Path, data: bytes, mode: int | None = None, *, create_parents: bool = False) -> None:
        art_rel = self._artifact_path_rel(path)
        reject_hardlinks = art_rel is not None
        with self._write_parent(path, create=create_parents) as (parent, name):
            old_mode = self._target_mode(parent, name, reject_hardlinks=reject_hardlinks)
            temporary = f".steward-{uuid.uuid4().hex}"
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=parent)
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fchmod(fd, old_mode if mode is None else mode)
                    os.fsync(fd)
                self._target_mode(parent, name, reject_hardlinks=reject_hardlinks)  # Reject a symlink/hardlink installed while staging.
                os.replace(temporary, name, src_dir_fd=parent, dst_dir_fd=parent)
            except BaseException:
                with suppress(FileNotFoundError):
                    os.unlink(temporary, dir_fd=parent)
                raise
        if art_rel is not None:
            self._record_artifact_writes((art_rel,))

    # -- glob --------------------------------------------------------------

    def _glob(self, base, pattern) -> str:
        if base and self._spill_path(base) is not None:
            raise ValueError('glob is not available for session spill files')
        prefix, files = self._search_files(base or ".")
        directory = prefix.rstrip("/") + "/"
        match = _compile_glob(pattern)
        matches: list[str] = []
        for relative in files:
            candidate = relative.removeprefix(directory)
            if match(relative) or (candidate != relative and match(candidate)):
                matches.append(relative)
                if len(matches) > MAX_GLOB_MATCHES:
                    return "\n".join(matches[:-1]) + f"\n... (showing first {MAX_GLOB_MATCHES} matches)"
        if not matches:
            return "(no matches)"
        return "\n".join(matches)

    # -- grep --------------------------------------------------------------

    def _grep(self, arguments: dict) -> str:
        regex, include, context = _grep_options(arguments)
        base = _opt_str(arguments, "path")
        chunks: list[str] = []
        used = match_count = 0
        truncated = False
        spill = self._spill_path(base) if base else None
        if spill is not None:
            with self._open_binary(spill, base) as stream:
                match_count, used, truncated = logstream.grep_stream_file(
                    stream,
                    str(spill),
                    regex,
                    context,
                    chunks,
                    used,
                    match_count,
                    is_spill=True,
                    max_matches=MAX_GREP_MATCHES,
                    max_grep_bytes=MAX_GREP_BYTES,
                )
        else:
            search_prefix, files = self._search_files(base or ".")
            if include:
                files = (
                    relative for relative in files
                    if include(relative) or include(relative.removeprefix(search_prefix.rstrip("/") + "/"))
                )
            if self.workspace is None:
                for display, text in self._grep_snapshot(list(files), _required_literals(regex.pattern)):
                    if text is None:
                        continue
                    match_count, used, truncated = self._grep_block(
                        display, text.splitlines(), regex, context, chunks, used, match_count)
                    if truncated:
                        break
            else:
                deadline = time.monotonic() + SOFT_SCAN_DEADLINE_S
                for relative in files:
                    explicit = relative == search_prefix
                    if not explicit and time.monotonic() >= deadline:
                        truncated = True
                        break
                    path = self.workspace / PurePosixPath(relative)
                    try:
                        stream = self._open_binary(path, relative)
                    except (FileNotFoundError, PermissionError):
                        if explicit:
                            raise
                        continue
                    with stream:
                        match_count, used, truncated = logstream.grep_stream_file(
                            stream,
                            relative,
                            regex,
                            context,
                            chunks,
                            used,
                            match_count,
                            is_spill=False,
                            max_matches=MAX_GREP_MATCHES,
                            max_grep_bytes=MAX_GREP_BYTES,
                        )
                    if truncated:
                        break
        if not chunks:
            return "(no matches)"
        result = "\n".join(chunks)
        if truncated:
            result += f"\n... (truncated; showing {match_count} matches / {used} bytes)"
        return result

    @staticmethod
    def _grep_block(display: str, lines: Iterable[str], regex, context: tuple[int, int],
                    chunks: list[str], used: int, match_count: int) -> tuple[int, int, bool]:
        before, after = context
        pending = deque(maxlen=before)
        through = 0

        def emit(number, line, marker='-'):
            nonlocal used
            chunk = f"{display}{marker}{number}{marker} {line}"
            size = len(chunk.encode("utf-8"))
            if used + size > MAX_GREP_BYTES:
                return False
            chunks.append(chunk)
            used += size
            return True

        for number, line in enumerate(lines, 1):
            hit = match_count < MAX_GREP_MATCHES and regex.search(line)
            if not hit and number > through and not before:
                continue
            if len(line) > 500:
                line = line[:500] + " ... [line truncated]"
            if hit:
                match_count += 1
                through = number + after
                # Only unprinted lines enter pending, so overlapping windows coalesce.
                while pending:
                    if not emit(*pending.popleft()):
                        return match_count, used, True
            elif number > through:
                pending.append((number, line))
                continue
            if not emit(number, line, ':' if hit else '-'):
                return match_count, used, True
            if match_count >= MAX_GREP_MATCHES and number >= through:
                break
        return match_count, used, match_count >= MAX_GREP_MATCHES

    def _grep_snapshot(self, files: list[str], literals: list[str]) -> Iterable[tuple[str, str]]:
        chunk_size = 128 if literals else 64
        for start in range(0, len(files), chunk_size):
            blobs, matched = snapshots.grep_candidates(
                self.db, self.tree_id, paths=files[start:start + chunk_size],
                literals=literals, max_bytes=MAX_GREP_FILE_BYTES)
            remaining = Counter(sha for _, sha in matched)
            for relative, sha in matched:
                text = blobs[sha]
                remaining[sha] -= 1
                if remaining[sha] <= 0:
                    blobs.pop(sha, None)
                yield relative, text


class _ToolView:
    """Keep branch state on the underlying tools when composing views."""

    def __init__(self, base: Tools):
        self._base = base

    def __getattr__(self, name):
        return getattr(self._base, name)

    @property
    def tree_id(self):
        return self._base.tree_id

    @tree_id.setter
    def tree_id(self, value):
        self._base.tree_id = value

    @property
    def writable(self):
        return self._base.writable

    @writable.setter
    def writable(self, value):
        self._base.writable = value


_UNROUTED = frozenset((*TOOL_NAMES, 'mcp_list', 'mcp_call', 'dsbot_list_tools', 'dsbot_call_tool',
                       'dsbot_list', 'dsbot_call', 'ask_host'))


def _compact_definition(name, schema, original):
    """Accept a complete function tool, a function override, or its parameters alone."""
    error = f'invalid compact schema for {name}'
    if not isinstance(schema, dict):
        raise ValueError(error)
    if schema.get('type') == 'function':
        fn = schema.get('function')
    else:
        override = schema if 'parameters' in schema else {'parameters': schema}
        fn = {'name': name, **original.get('function', {}), **override}
    if not isinstance(fn, dict) or fn.get('name') != name or not isinstance(fn.get('description', ''), str):
        raise ValueError(error)
    params = fn.get('parameters')
    if (not isinstance(params, dict) or params.get('type') != 'object'
            or not isinstance(params.get('properties', {}), dict) or not isinstance(params.get('required', []), list)):
        raise ValueError(error)
    return {'type': 'function', 'function': fn}


class RoutedTools(_ToolView):
    """Expose hot domain tools directly and discover the full catalog on demand."""

    def __init__(self, base: Tools, *, prefix: str = 'extension', hot: Iterable[str] = (),
                 compact: Mapping[str, dict] | None = None, groups: Mapping[str, str] | None = None,
                 split_writes: bool = False, write_hints: Mapping[str, str] | None = None):
        super().__init__(base)
        if not isinstance(prefix, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', prefix):
            raise ValueError('tool prefix must be an ASCII identifier')
        self.help_name, self.call_name = f'{prefix}_help', f'{prefix}_call'
        self.split_writes = split_writes
        self.write_name = f'{prefix}_write'
        self._routes = (self.call_name, self.write_name) if split_writes else (self.call_name,)
        meta = {self.help_name, *self._routes}
        self._hot = frozenset(hot)
        compact, groups, write_hints = compact or {}, groups or {}, write_hints or {}
        configured = self._hot | compact.keys() | groups.keys() | write_hints.keys()
        if reserved := (meta & _UNROUTED) | (configured & (_UNROUTED | meta)):
            raise ValueError(f'reserved tool names: {sorted(reserved)}')

        # A frozen wire is preserved unchanged rather than re-routed.
        frozen = self._wire_definitions is not None
        self._definitions = []
        self._catalog = {}
        for item in (() if frozen else base.definitions()):
            name = item['function']['name']
            if name in meta or name in self._catalog:
                raise ValueError(f'tool name collision: {name}')
            if name in _UNROUTED:
                self._definitions.append(item)
            else:
                self._catalog[name] = item

        # Read-only factories may omit some of the configured write tools.
        unknown = configured - self._catalog.keys()
        if unknown and not frozen and not is_read_only_permission(self.permissions):
            raise ValueError(f'unknown domain tools: {sorted(unknown)}')
        if any(not isinstance(group, str) or not group.strip() for group in groups.values()):
            raise ValueError('tool groups must be non-empty strings')
        if any(not isinstance(hint, str) or not hint.strip() for hint in write_hints.values()):
            raise ValueError('write hints must be non-empty strings')
        self._groups = {name: group for name, group in groups.items() if name in self._catalog}
        self._write_hints = {name: hint for name, hint in write_hints.items() if name in self._catalog}
        overrides = {name: _compact_definition(name, schema, self._catalog.get(name, {}))
                     for name, schema in compact.items()}
        if self._catalog:
            self._definitions.extend(overrides.get(name, item) for name, item in self._catalog.items()
                                     if name in self._hot)
            self._definitions.append(_definition(
                self.help_name, f"List or search {prefix} tools, or inspect a tool's full schema.",
                {'tool': {'type': 'string'}, 'group': {'type': 'string'}, 'query': {'type': 'string'}}, []))
            descriptions = {self.call_name: f'Call a {prefix} tool with its full arguments. See {self.help_name}.'}
            if split_writes:
                descriptions[self.call_name] = f'Call a read-only {prefix} tool requiring no approval. See {self.help_name}.'
                descriptions[self.write_name] = f'Call a {prefix} tool that mutates state or requires approval. See {self.help_name}.'
            for name, description in descriptions.items():
                self._definitions.append(_definition(
                    name, description, {'tool': {'type': 'string'}, 'arguments': {'type': 'object'}}, ['tool']))

    @property
    def authorizer(self):
        return self._base.authorizer

    @authorizer.setter
    def authorizer(self, value):
        self._base.authorizer = value

    def definitions(self) -> list[dict]:
        if self._wire_definitions is not None:
            return list(self._wire_definitions)
        return list(self._definitions)

    def _write_hint(self, name: str) -> str:
        return ' '.join((self._write_hints.get(name) or self._base.write_hint(name) or '').split())[:120]

    def _tool_write_info(self, name: str) -> tuple[str, str]:
        hint = self._write_hint(name)
        if hint:
            return 'mixed', hint
        try:
            effect = self._base.effect(name, {})
        except Exception:
            return 'unknown', ''
        return ('write' if self._requires_write(effect) else 'read'), ''

    def _write_route_suffix(self, target: str) -> str:
        hint = self._write_hint(target)
        return f' (not {self.call_name}; write when: {hint})' if hint else f' (not {self.call_name})'

    def _suggest_tools(self, tool: str) -> list[str]:
        tool_cf = tool.strip().casefold()
        if not tool_cf:
            return []
        matches = sorted(
            (name for name in self._catalog if tool_cf in name.casefold()),
            key=lambda name: (len(name), name),
        )[:3]
        if len(matches) < 3 and len(tool_cf) <= 128 and len(self._catalog) <= 2000:
            folded_map: dict[str, list[str]] = {}
            for name in sorted(self._catalog):
                folded_map.setdefault(name.casefold(), []).append(name)
            seen = set(matches)
            for key in difflib.get_close_matches(tool_cf, folded_map.keys(), n=3, cutoff=0.5):
                for name in folded_map[key]:
                    if name not in seen:
                        matches.append(name)
                        seen.add(name)
                        if len(matches) == 3:
                            return matches
        return matches

    def _help_line(self, name: str, *, max_desc: int = 160) -> str:
        label = self._groups.get(name, '')
        description = ' '.join(self._catalog[name]['function'].get('description', '').split())
        tags = f' [{label}]' if label else ''
        if name in self._hot:
            tags += ' [hot]'
        if self.split_writes:
            mode, hint = self._tool_write_info(name)
            if mode == 'write':
                tags += ' [write]'
            elif mode == 'mixed':
                tags += ' [read/write]'
                description = f'(write when: {hint}) {description}' if description else f'(write when: {hint})'
            elif mode == 'unknown':
                tags += ' [write?]'
        return f'{name}{tags}: {description[:max_desc]}'

    def _help(self, arguments):
        tool = _opt_str(arguments, 'tool')
        if tool is not None:
            if tool not in self._catalog:
                matches = self._suggest_tools(tool)
                suffix = f". Did you mean: {', '.join(matches)}?" if matches else ''
                return f'Error: unknown domain tool: {tool}{suffix}'
            item = dict(self._catalog[tool])
            if tool in self._groups:
                item['group'] = self._groups[tool]
            if self.split_writes:
                mode, hint = self._tool_write_info(tool)
                item['route'] = (self.write_name if mode == 'write'
                                 else self.call_name if mode == 'read'
                                 else f'{self.call_name} (read) | {self.write_name} (write)')
                if hint:
                    item['write_hint'] = hint
            return json.dumps(item, ensure_ascii=False)

        group = _opt_str(arguments, 'group', '').strip().casefold()
        tokens = _opt_str(arguments, 'query', '').casefold().split()
        lines = []
        for name, item in sorted(self._catalog.items()):
            label = self._groups.get(name, '')
            if group and group != label.casefold():
                continue
            description = ' '.join(item['function'].get('description', '').split())
            haystack = f'{name} {label} {description}'.casefold()
            if not all(tok in haystack for tok in tokens):
                continue
            lines.append(self._help_line(name))
        group_names = sorted(set(self._groups.values()))
        header = 'Groups: ' + ', '.join(group_names) if group_names else ''
        if not lines:
            parts = ['No matching tools.']
            if header:
                parts.append(header)
            if group:
                fallback = [name for name in sorted(self._catalog)
                            if self._groups.get(name, '').casefold() == group]
                if not fallback and group_names and len(group) <= 128 and len(group_names) <= 2000:
                    folded_groups = {g.casefold(): g for g in group_names}
                    close = [folded_groups[k]
                             for k in difflib.get_close_matches(group, folded_groups.keys(), n=3, cutoff=0.5)]
                    if close:
                        parts.append(f"Did you mean group: {', '.join(close)}?")
                if not fallback:
                    fallback = sorted(self._catalog)
            else:
                fallback = sorted(self._catalog)
            if fallback:
                shown = [self._help_line(name, max_desc=100) for name in fallback[:30]]
                if len(fallback) > 30:
                    shown.append(f'... ({len(fallback) - 30} more)')
                parts.append('Available tools:\n' + '\n'.join(shown))
            text = '\n'.join(parts)
        else:
            if header:
                lines.insert(0, header)
            text = '\n'.join(lines)
        return self.spill_output(text, source=self.help_name)

    def _unwrap(self, arguments: dict) -> tuple[str, dict]:
        if not isinstance(arguments, dict):
            raise ValueError('tool arguments must be an object')
        target = _req_str(arguments, 'tool', 'tool must be a non-empty string')
        if target not in self._catalog:
            raise ValueError(f'unknown domain tool: {target}')
        payload = arguments.get('arguments')
        if payload is not None and not isinstance(payload, dict):
            raise ValueError('arguments must be an object')
        return target, payload or {}

    def resolve_call(self, name: str, arguments: dict) -> tuple[str, dict]:
        if name not in self._routes:
            return self._base.resolve_call(name, arguments)
        target, payload = self._unwrap(arguments)
        return self._base.resolve_call(target, payload)

    @staticmethod
    def _requires_write(effect: Effect) -> bool:
        return bool(effect.writes or effect.approval is not None)

    def _checked_effect(self, name: str, target: str, effect: Effect) -> Effect:
        if self.split_writes and name == self.call_name and self._requires_write(effect):
            raise ValueError(
                f"{target} mutates state or requires approval; call it via {self.write_name}"
                f"{self._write_route_suffix(target)}"
            )
        return effect

    def effect(self, name, arguments):
        if name == self.help_name:
            return Effect()
        if name not in self._routes:
            return self._base.effect(name, arguments)
        target, payload = self._unwrap(arguments)
        return self._checked_effect(name, target, self._base.effect(target, payload))

    async def resolve_effect(self, name, arguments):
        if name == self.help_name:
            return Effect()
        if name not in self._routes:
            return await self._base.resolve_effect(name, arguments)
        target, payload = self._unwrap(arguments)
        return self._checked_effect(name, target, await self._base.resolve_effect(target, payload))

    def extract_receipt(self, call, text):
        if call.name == self.help_name:
            return None
        if call.name in self._routes:
            try:
                call = ToolCall(call.call_id, *self._unwrap(call.arguments))
            except ValueError:
                return None
        return self._base.extract_receipt(call, text)

    def invocation(self, name: str, arguments: dict, task_id: str) -> Invocation:
        if self.read_only_probe and name not in ('read', 'glob', 'grep'):
            return self._error_invocation(task_id, f'Error: {_PROBE_ERROR}')
        if name == self.help_name:
            if not isinstance(arguments, dict):
                raise ValueError('tool arguments must be an object')
            async def run():
                return self._help(arguments)

            return Invocation(TaskSpec(task_id, run, 30), self._finish_task)
        if name not in self._routes:
            return self._base.invocation(name, arguments, task_id)
        target, payload = self._unwrap(arguments)
        guard = self.split_writes and name == self.call_name
        route_arguments = arguments
        if guard:
            # The deferred effect check and prepared invocation must see the same
            # caller-independent payload, even if the caller later reuses args.
            payload = copy.deepcopy(payload)
            route_arguments = {'tool': target, 'arguments': payload}
        if guard:
            self._checked_effect(name, target, self._base.effect(target, payload))
        inner = self._base.invocation(target, payload, task_id)
        spec = inner.spec
        if guard and getattr(self._base.resolve_effect, '__func__', None) is not Tools.resolve_effect:
            # A direct invocation may bypass the loop's asynchronous preflight.
            if isinstance(spec, CommandSpec):
                raise ValueError(
                    f'{target} requires async effect resolution before CommandSpec; '
                    f'call it via {self.write_name}{self._write_route_suffix(target)}'
                )

            async def guarded():
                await self.resolve_effect(name, route_arguments)
                return await inner.spec.tool()

            spec = replace(spec, tool=guarded)

        def finish(record):
            text = inner.finish(record)
            match = _EXIT_CODE.search(text)
            end = match.start() if match else len(text)
            suffix = text[end:]
            budget = max(1, MAX_BASH_BYTES - len(suffix.encode()))
            return self.spill_output(text[:end], source=target, max_bytes=budget) + suffix

        return Invocation(spec, finish)


def route_tools(factory, *, prefix='extension', hot=(), compact=None, groups=None, split_writes: bool = False,
                write_hints=None):
    """Bind routing configuration once for all branch views of a tools factory."""
    hot = tuple(hot)
    compact = dict(compact) if compact is not None else None
    groups = dict(groups) if groups is not None else None
    write_hints = dict(write_hints) if write_hints is not None else None

    def build(**kwargs):
        return RoutedTools(factory(**kwargs), prefix=prefix, hot=hot, compact=compact, groups=groups,
                           split_writes=split_writes, write_hints=write_hints)

    return build


# ---------------------------------------------------------------------------
# Structural outline extraction & Glob matching
# ---------------------------------------------------------------------------

_OUTLINE_DECL_RE = re.compile(
    r"^[ ]{0,8}(?:"
    r"(?:async\s+def|def|class)\s+[A-Za-z_]\w*"
    r"|(?:pub(?:\([^)]*\))?\s+)?(?:async\s+|unsafe\s+|const\s+)*(?:fn|struct|enum|trait|impl|mod|type)\b"
    r"|(?:export\s+)?(?:default\s+)?(?:declare\s+)?(?:abstract\s+)?"
    r"(?:public\s+|private\s+|protected\s+|internal\s+|static\s+|readonly\s+|async\s+|suspend\s+|data\s+|sealed\s+|open\s+)*"
    r"(?:function\*?|func|class|interface|type|enum|namespace|object|fun)\s+[A-Za-z_$][\w$]*"
    r"|export\s+(?:const|let|var)\s+[A-Za-z_$][\w$]*"
    r"|(?:const|let|var)\s+[A-Za-z_$][\w$]*\s*(?::[^=\n]+)?=\s*(?:async\s*)?(?:\([^)\n]*\)\s*=>|[A-Za-z_$][\w$]*\s*=>|function\b)"
    r"|\[[A-Za-z0-9_.\"-]+\]\s*$"
    r")"
)
_OUTLINE_METHOD_RE = re.compile(
    r"^[ ]{2,6}(?:(?:public|private|protected|readonly|static|async|override|get|set)\s+)*"
    r"([A-Za-z_$][\w$]*)\s*(?:<[^>\n]{1,80}>)?\s*\([^;\n]{0,160}\)\s*(?::\s*[^{;=\n]{1,100})?\{\s*$"
)
_OUTLINE_SKIP_WORDS = frozenset({
    "if", "else", "for", "while", "switch", "catch", "return", "throw",
    "try", "finally", "do", "with", "new", "super", "import", "export",
    "describe", "it", "test", "expect", "beforeEach", "afterEach",
})


def _outline_symbol(line: str, markdown: bool) -> str | None:
    expanded = line.expandtabs(4).rstrip()
    if not expanded or len(expanded) - len(expanded.lstrip(" ")) > 8:
        return None
    stripped = expanded.lstrip(" ")
    if stripped.startswith(("//", "/*", "*", "*/")):
        return None
    if _OUTLINE_DECL_RE.match(expanded) or (markdown and re.match(r"#{1,4}\s+\S", stripped)):
        return expanded[:160] + (" …" if len(expanded) > 160 else "")
    method = _OUTLINE_METHOD_RE.match(expanded)
    if method and method.group(1) not in _OUTLINE_SKIP_WORDS:
        return expanded[:160] + (" …" if len(expanded) > 160 else "")
    return None


def _format_outline(lines: Iterable[str], *, offset: int, limit: int, markdown: bool) -> str:
    selected: list[tuple[int, str]] = []
    total = 0
    used = 0
    more_symbols = False
    for line_number, line in enumerate(lines, 1):
        total += 1
        if line_number < offset:
            continue
        sig = _outline_symbol(line, markdown)
        if sig is None:
            continue
        size = len(f"{line_number}: {sig}\n".encode("utf-8"))
        if len(selected) == limit or used + size > MAX_READ_BYTES:
            more_symbols = True
            total += sum(1 for _ in lines)
            break
        selected.append((line_number, sig))
        used += size
    if total == 0:
        return "(End of file - total 0 lines)"
    if offset > total:
        raise ValueError(f"offset {offset} is beyond end of file ({total} lines)")
    if not selected:
        return f"(No structural symbols found in lines {offset}-{total} of {total}; call read without outline=true.)"
    last = selected[-1][0]
    body = "\n".join(f"{num}: {sig}" for num, sig in selected)
    footer = (
        f"(Outline showing {len(selected)} symbols through line {last} of {total} lines. "
        f"Use offset={last + 1} for more symbols, or read with offset/limit to inspect code.)"
        if more_symbols
        else f"(Outline complete - {len(selected)} symbols across {total} lines. Use read with offset/limit to inspect code.)"
    )
    return f"{body}\n\n{footer}"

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


def _expand_braces(pattern: str, *, _limit: int = 64) -> list[str]:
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
                    expanded.extend(_expand_braces(pattern[:start] + part + pattern[index + 1:], _limit=_limit))
                    if len(expanded) > _limit:
                        raise ValueError(f"glob brace expansion exceeds {_limit} patterns")
                return expanded
    return [pattern]


def _glob_regex(pattern: str) -> str:
    output = []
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
    return "".join(output)


def _compile_glob(pattern: str):
    alternatives = []
    for sub in _expand_braces(pattern):
        while sub.startswith("./"):
            sub = sub[2:]
        if not sub:
            continue
        if not any(char in sub for char in "*?["):
            prefix = sub.rstrip("/")
            alternatives.append(re.escape(prefix) + r"(?:/[\s\S]*)?")
            if "/" not in prefix:
                alternatives.append(r"[\s\S]*/" + re.escape(prefix))
        else:
            expr = _glob_regex(sub)
            alternatives.append((r"(?:[\s\S]*/)?" if "/" not in sub else "") + expr)
    return re.compile("|".join(alternatives) or "(?!)").fullmatch


def _glob_target(base, pattern):
    pattern = pattern.strip().replace("\\", "/")
    parts = Path(pattern).parts
    absolute = Path(pattern).is_absolute() or pattern.startswith("~/")
    if absolute or ".." in parts:
        if base and absolute:
            raise ValueError("use a relative glob pattern with an explicit path")
        split = next((i for i, part in enumerate(parts) if any(c in part for c in "*?[{")), len(parts))
        if not split or ".." in parts[split:]:
            raise ValueError("glob '..' must precede the first wildcard")
        base = str(Path(base or ".") / Path(*parts[:split]))
        pattern = str(Path(*parts[split:])) if split < len(parts) else "*"
    return base, pattern


def _grep_options(arguments):
    pattern = arguments.get("pattern")
    if not isinstance(pattern, str) or not pattern:
        raise ValueError("grep requires a non-empty regular expression")
    try:
        regex = re.compile(pattern)
    except re.error as exc:
        raise ValueError(f"invalid regular expression: {exc}") from exc
    include = _opt_str(arguments, "include")
    context = _int_arg(arguments, "context", 0, minimum=0)
    context = _int_arg(arguments, "-C", context, minimum=0)
    before = min(_int_arg(arguments, "-B", context, minimum=0), MAX_GREP_CONTEXT)
    after = min(_int_arg(arguments, "-A", context, minimum=0), MAX_GREP_CONTEXT)
    return regex, _compile_glob(include) if include else None, (before, after)


class _PartialScan(Exception):
    pass


def _scan_mount(mount, rel, protected, visit, chunks):
    """Keep each directory pinned until its last child's visit finishes."""
    deadline = time.monotonic() + SOFT_SCAN_DEADLINE_S
    entries = 0

    def tick():
        if time.monotonic() >= deadline:
            raise _PartialScan("deadline")

    def walk(fd, path, depth):
        nonlocal entries
        if depth > MAX_MOUNT_DEPTH:
            raise _PartialScan("depth limit")
        children = []
        with os.scandir(fd) as it:
            for entry in it:
                tick()
                entries += 1
                if entries > MAX_MOUNT_ENTRIES:
                    raise _PartialScan("entry limit")
                children.append(entry)
        for entry in sorted(children, key=lambda e: e.name):
            tick()
            child = path / entry.name
            if entry.name == ".git" or child in protected:
                continue
            with suppress(FileNotFoundError, NotADirectoryError, PermissionError):
                if entry.is_dir(follow_symlinks=False):
                    with open_directory(entry.name, fd) as sub:
                        walk(sub, child, depth + 1)
                elif entry.is_file(follow_symlinks=False):
                    visit(fd, entry.name, child)

    base = mount.canon / rel
    if ".git" in base.parts or base in protected or not protected.isdisjoint(base.parents):
        return "(no matches)"
    try:
        tick()
        with absolute_parent(base) as (parent, name):
            mode = os.stat(name, dir_fd=parent, follow_symlinks=False).st_mode
            if stat.S_ISDIR(mode):
                with open_directory(name, parent) as fd:
                    walk(fd, base, 0)
            elif rel and stat.S_ISREG(mode):
                visit(parent, name, base)
            else:
                raise ValueError(f"not a {'regular file' if rel else 'directory'}: {base}")
        tick()
    except _PartialScan as exc:
        note = f"partial scan: {exc} — narrow path or include"
        if not chunks:
            return f"(no matches; {note})"
        chunks.append(f"... (truncated; {note})")
    return "\n".join(chunks) or "(no matches)"


def _scan_mount_glob(mount, rel, pattern, protected):
    match = _compile_glob(pattern)
    chunks = []

    def visit(fd, name, path):
        if match(str(path)) or match(str(path.relative_to(mount.canon / rel))):
            if len(chunks) >= MAX_GLOB_MATCHES:
                raise _PartialScan("glob match limit")
            chunks.append(str(path))

    return _scan_mount(mount, rel, protected, visit, chunks)


def _scan_mount_grep(mount, rel, arguments, protected):
    regex, include, context = _grep_options(arguments)
    chunks = []
    files = scanned = used = matches = 0
    deadline = time.monotonic() + SOFT_SCAN_DEADLINE_S
    base = mount.canon / rel
    explicit_file = bool(rel) and base.is_file() and not base.is_symlink()

    def tick():
        if time.monotonic() >= deadline:
            raise _PartialScan("deadline")

    def charge_bytes(n: int) -> None:
        nonlocal scanned
        scanned += n
        if (not explicit_file or MAX_MOUNT_GREP_BYTES <= 0) and scanned > MAX_MOUNT_GREP_BYTES:
            raise _PartialScan("byte limit")

    def visit(parent, name, path):
        nonlocal files, used, matches
        if include and not (include(str(path)) or include(str(path.relative_to(mount.canon / rel)))):
            return
        if files >= MAX_MOUNT_GREP_FILES:
            raise _PartialScan("file limit")
        files += 1
        fd = os.open(name, READ_FLAGS, dir_fd=parent)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return
            matches, used, truncated = logstream.grep_stream_file(
                stream,
                str(path),
                regex,
                context,
                chunks,
                used,
                matches,
                is_spill=False,
                max_matches=MAX_GREP_MATCHES,
                max_grep_bytes=MAX_GREP_BYTES,
                on_chunk_bytes=charge_bytes,
                tick=tick,
            )
        if truncated:
            raise _PartialScan("grep output limit")

    return _scan_mount(mount, rel, protected, visit, chunks)


# ---------------------------------------------------------------------------
# Single-replacement & Codex/DSH `*** Begin Patch` helpers
# ---------------------------------------------------------------------------

def _apply_one_replacement(file_path: str, text: str, old_string: str, new_string: str,
                           replace_all: bool) -> tuple[str, int, str, int]:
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
                updated, begin, replacement = _replace_window(text, lines, hits[0], width, new)
                return updated, begin, replacement, 1
            if len(hits) > 1:
                raise ValueError(f"old_string matched {len(hits)} locations in {file_path}; "
                                 "use replace_all=true or provide more context")
            if width >= 2 and any(line.strip() for line in old_lines):
                old_min = min(_leading_spaces(line) for line in old_lines if line.strip())
                old_norm = [line[old_min:].rstrip(" \t") if line.strip() else ""
                            for line in old_lines]
                ind_hits = []
                for index in range(len(lines) - width + 1):
                    window = [_line_body(line) for line in lines[index:index + width]]
                    nonempty = [line for line in window if line.strip()]
                    if not nonempty:
                        continue
                    file_min = min(_leading_spaces(line) for line in nonempty)
                    normalized = [line[file_min:].rstrip(" \t") if line.strip() else ""
                                  for line in window]
                    if normalized == old_norm:
                        ind_hits.append((index, file_min))
                if len(ind_hits) == 1:
                    index, file_min = ind_hits[0]
                    adjusted = _shift_new_string(new, file_min - old_min)
                    updated, begin, replacement = _replace_window(text, lines, index, width, adjusted)
                    return updated, begin, replacement, 1
                if len(ind_hits) > 1:
                    raise ValueError(f"old_string matched {len(ind_hits)} locations in {file_path}; "
                                     "use replace_all=true or provide more context")
        raise ValueError(f"old_string not found in {file_path}")
    if count == 0:
        raise ValueError(f"old_string not found in {file_path}")
    if count > 1 and not replace_all:
        raise ValueError(f"old_string matched {count} locations in {file_path}; "
                         "use replace_all=true or provide more context")
    if replace_all:
        return text.replace(old, new), text.index(old), new, count
    pos = text.index(old)
    return text.replace(old, new, 1), pos, new, 1


_PATCH_PUNCT_TABLE = str.maketrans({
    "\u2010": "-", "\u2011": "-", "\u2012": "-", "\u2013": "-", "\u2014": "-", "\u2015": "-", "\u2212": "-",
    "\u2018": "'", "\u2019": "'", "\u201a": "'", "\u201b": "'",
    "\u201c": '"', "\u201d": '"', "\u201e": '"', "\u201f": '"',
    "\u00a0": " ", "\u2002": " ", "\u2003": " ", "\u2009": " ", "\u202f": " ", "\u3000": " ",
})


def _parse_codex_patch(patch: str) -> list[dict]:
    stripped = patch.strip()
    if not stripped:
        raise ValueError("Invalid patch at line 1: Expected '*** Begin Patch'")
    leading_ws = patch[:len(patch) - len(patch.lstrip())]
    offset = leading_ws.count("\n")
    lines = [(text.rstrip("\r"), offset + idx + 1) for idx, text in enumerate(stripped.splitlines())]
    if len(lines) >= 4 and lines[0][0] in {"<<EOF", "<<'EOF'", '<<"EOF"'} and lines[-1][0].endswith("EOF"):
        lines = lines[1:-1]
    if not lines or lines[0][0].strip() != "*** Begin Patch":
        ln = lines[0][1] if lines else 1
        raise ValueError(f"Invalid patch at line {ln}: Expected '*** Begin Patch'")
    if lines[-1][0].strip() != "*** End Patch":
        raise ValueError(f"Invalid patch at line {lines[-1][1]}: Expected '*** End Patch'")

    def ensure_update(op: dict | None, line_no: int) -> None:
        if op is None or op["kind"] != "update":
            return
        if not op["hunks"]:
            raise ValueError(f"Invalid patch at line {op['line']}: Update for '{op['path']}' requires at least one hunk")
        last = op["hunks"][-1]
        if not last["old"] and not last["new"]:
            raise ValueError(f"Invalid patch at line {line_no}: Update hunk must contain context, added, or removed lines")

    ops: list[dict] = []
    ended = False
    for idx, (raw, line_no) in enumerate(lines[1:], 1):
        op = ops[-1] if ops else None
        is_last = idx == len(lines) - 1
        header = raw.rstrip() if (op and op["kind"] == "update" and not is_last) else raw.strip()
        if ended and not is_last:
            if raw.strip():
                raise ValueError(f"Invalid patch at line {line_no}: Unexpected content after '*** End Patch'")
            continue
        if header == "*** End Patch":
            ensure_update(op, line_no)
            ended = True
        elif header.startswith("*** Add File: "):
            ensure_update(op, line_no)
            ops.append({"kind": "add", "path": header[14:], "line": line_no, "content": ""})
        elif header.startswith("*** Delete File: "):
            ensure_update(op, line_no)
            ops.append({"kind": "delete", "path": header[17:], "line": line_no})
        elif header.startswith("*** Update File: "):
            ensure_update(op, line_no)
            ops.append({"kind": "update", "path": header[17:], "line": line_no, "hunks": [], "move_to": None})
        elif op and op["kind"] == "add" and raw.startswith("+"):
            op["content"] += raw[1:] + "\n"
        elif op and op["kind"] == "update":
            text = raw.rstrip()
            prev = op["hunks"][-1] if op["hunks"] else None
            marker = text == "@@" or text.startswith("@@ ")
            if prev and prev["eof"]:
                if not text:
                    continue
                if not marker:
                    raise ValueError(f"Invalid patch at line {line_no}: Expected '@@' after '*** End of File'")
            if prev is None and op["move_to"] is None and text.startswith("*** Move to: "):
                op["move_to"] = text[13:]
                continue
            if marker:
                if prev and not prev["old"] and not prev["new"]:
                    raise ValueError(f"Invalid patch at line {line_no}: Update hunk must contain context, added, or removed lines")
                op["hunks"].append({
                    "line": line_no, "old": [], "new": [], "eof": False,
                    "context": text[3:] if text.startswith("@@ ") else None,
                })
                continue
            if text == "*** End of File":
                if prev is not None:
                    if not prev["old"] and not prev["new"]:
                        raise ValueError(f"Invalid patch at line {line_no}: Update hunk must contain context, added, or removed lines")
                    prev["eof"] = True
                continue
            prefix = raw[:1]
            if raw != "" and prefix not in {" ", "+", "-"}:
                raise ValueError(f"Invalid patch at line {line_no}: Expected a context (' '), added ('+'), removed ('-') line, or '@@'")
            if prev is None:
                prev = {"line": line_no, "old": [], "new": [], "eof": False, "context": None}
                op["hunks"].append(prev)
            body = raw[1:] if raw else ""
            if prefix == "+":
                prev["new"].append(body)
            elif prefix == "-":
                prev["old"].append(body)
            else:
                prev["old"].append(body)
                prev["new"].append(body)
        else:
            raise ValueError(f"Invalid patch at line {line_no}: Expected an Add File, Delete File, or Update File header")
    return ops


def _seek_sequence(lines: list[str], pattern: list[str], start: int, eof: bool) -> int | None:
    if not pattern:
        return start
    if len(pattern) > len(lines):
        return None
    last = len(lines) - len(pattern)
    first = last if eof else start
    for norm in (
        lambda s: s,
        lambda s: s.rstrip(),
        lambda s: s.strip(),
        lambda s: s.strip().translate(_PATCH_PUNCT_TABLE),
    ):
        expected = [norm(p) for p in pattern]
        for idx in range(first, last + 1):
            if all(norm(lines[idx + off]) == expected[off] for off in range(len(pattern))):
                return idx
    return None


def _apply_codex_hunks(before_lf: str, hunks: list[dict], display_path: str) -> str:
    original = before_lf.split("\n")
    if original and original[-1] == "":
        original.pop()
    replacements: list[tuple[int, int, list[str]]] = []
    cursor = 0
    for hunk in hunks:
        if hunk["context"] is not None:
            found_ctx = _seek_sequence(original, [hunk["context"]], cursor, False)
            if found_ctx is None:
                preview = hunk["context"][:80]
                raise ValueError(
                    f"cannot patch '{display_path}': hunk at patch line {hunk['line']} (context) does not match — {preview}")
            cursor = found_ctx + 1
        if not hunk["old"]:
            replacements.append((len(original), 0, hunk["new"]))
            continue
        pattern = list(hunk["old"])
        new_lines = list(hunk["new"])
        found = _seek_sequence(original, pattern, cursor, hunk["eof"])
        if found is None and pattern and pattern[-1] == "":
            pattern = pattern[:-1]
            if new_lines and new_lines[-1] == "":
                new_lines = new_lines[:-1]
            found = _seek_sequence(original, pattern, cursor, hunk["eof"])
        if found is None:
            preview = (hunk["old"][0] if hunk["old"] else "")[:80]
            raise ValueError(
                f"cannot patch '{display_path}': hunk at patch line {hunk['line']} (oldLines) does not match — {preview}")
        replacements.append((found, len(pattern), new_lines))
        cursor = found + len(pattern)

    replacements.sort(key=lambda item: item[0])
    for (s1, l1, _), (s2, _, _) in zip(replacements, replacements[1:]):
        if s1 + l1 > s2:
            raise ValueError(f"cannot patch '{display_path}': overlapping hunks")
    lines = list(original)
    for r_start, old_len, new_seg in reversed(replacements):
        lines[r_start:r_start + old_len] = new_seg
    if not lines or lines[-1] != "":
        lines.append("")
    return "\n".join(lines)
