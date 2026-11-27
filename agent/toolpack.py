"""Opt-in workspace tools built as BatchRunner tasks."""
import errno
import hashlib
import os
import re
import stat
import uuid
from contextlib import contextmanager
from fnmatch import fnmatchcase
from itertools import islice

from .artifacts import files_under, ignore_rules
from .context_tools import _definition
from .snapshots import MAX_BLOB_BYTES, relative_path
from .tools import Tool


@contextmanager
def _directory(root, parents):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(root, flags)
    try:
        for component in parents:
            try:
                child = os.open(component, flags, dir_fd=fd)
            except OSError as error:
                if error.errno in {errno.ELOOP, errno.ENOTDIR}:
                    raise PermissionError("workspace path must not traverse symlinks") from error
                raise
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mode, info.st_mtime_ns, info.st_ctime_ns


def _read(fd, name, *, cap=None):
    raw = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    with os.fdopen(raw, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise PermissionError("workspace tools require a regular file")
        if cap is not None and info.st_size > cap:
            return None, info
        data = stream.read() if cap is None else stream.read(cap + 1)
        if _identity(info) != _identity(os.fstat(stream.fileno())):
            raise ValueError("file changed during read")
    return data, info


def _replace(fd, filename, payload, previous):
    tmp = ".steward-patch-" + uuid.uuid4().hex
    raw = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
    try:
        with os.fdopen(raw, "wb") as stream:
            stream.write(payload)
            stream.flush()
            if previous:
                os.fchmod(stream.fileno(), stat.S_IMODE(previous.st_mode) & 0o777)
        try:
            current = os.stat(filename, dir_fd=fd, follow_symlinks=False)
        except FileNotFoundError:
            current = None
        if (current is None) != (previous is None) or (current and _identity(current) != _identity(previous)):
            raise ValueError("file changed before atomic replacement")
        os.replace(tmp, filename, src_dir_fd=fd, dst_dir_fd=fd)
    finally:
        try:
            os.unlink(tmp, dir_fd=fd)
        except FileNotFoundError:
            pass


def _edited(text, edits):
    if not isinstance(edits, list) or not edits:
        raise ValueError("edits must be a nonempty list")
    for edit in edits:
        if not isinstance(edit, dict) or edit.keys() - {"old", "new", "replace_all"}:
            raise ValueError("invalid edit fields")
        old, new, all_ = edit.get("old"), edit.get("new"), edit.get("replace_all", False)
        if not isinstance(old, str) or not old or not isinstance(new, str) or type(all_) is not bool:
            raise ValueError("each edit requires nonempty old text, new text and an optional boolean replace_all")
        first = text.find(old)
        if first < 0 or (not all_ and text.find(old, first + 1) >= 0):
            raise ValueError("edit old text must match uniquely unless replace_all is enabled")
        text = text.replace(old, new) if all_ else text.replace(old, new, 1)
    return text


def _patch(workspace, args, protected):
    if args.keys() - {"path", "expected_sha256", "edits", "content"} or not {"path", "expected_sha256"} <= args.keys():
        raise ValueError("patch_file requires path and expected_sha256")
    path = relative_path(args["path"])
    if workspace / path in protected:
        raise PermissionError("patch_file cannot modify the context database or its sidecars")
    edits, content = args.get("edits"), args.get("content")
    if (edits is None) == (content is None) or (content is not None and not isinstance(content, str)):
        raise ValueError("provide exactly one of edits or text content")
    expected = args["expected_sha256"]
    with _directory(workspace, path.parts[:-1]) as directory:
        try:
            data, info = _read(directory, path.name)
        except FileNotFoundError:
            data, info = b"", None
        except OSError as error:
            if error.errno == errno.ELOOP:
                raise PermissionError("patch_file must not follow symlinks") from error
            raise
        if data.startswith(b"SQLite format 3\x00"):
            raise PermissionError("patch_file cannot modify a SQLite database")
        sha = hashlib.sha256(data).hexdigest() if info else None
        if sha != expected:
            raise ValueError("file SHA-256 does not match expected_sha256")
        if info is None and content is None:
            raise ValueError("creating a file requires full text content")
        payload = (content if content is not None else _edited(data.decode("utf-8"), edits)).encode("utf-8")
        _replace(directory, path.name, payload, info)
    return {"path": path.as_posix(), "old_sha256": sha, "new_sha256": hashlib.sha256(payload).hexdigest()}


def _files(workspace, protected):
    return sorted((path.relative_to(workspace).as_posix(), info.st_size)
                  for path, info in files_under(workspace, ignore_rules(workspace), protected))


def _page(args, default):
    offset, limit = args.get("offset", 0), args.get("limit", default)
    if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 1000:
        raise ValueError("invalid page bounds")
    return offset, limit


def _paginated(rows, offset, limit, key):
    page = list(islice(rows, offset, offset + limit + 1))
    return {key: page[:limit], "next_offset": offset + limit if len(page) > limit else None}


def _glob(workspace, args, protected):
    pattern = args.get("pattern", "*")
    if args.keys() - {"pattern", "offset", "limit"} or not isinstance(pattern, str):
        raise ValueError("invalid glob arguments")
    offset, limit = _page(args, 100)
    rows = ({"path": path, "size": size} for path, size in _files(workspace, protected) if fnmatchcase(path, pattern))
    return _paginated(rows, offset, limit, "files")


def _matching_lines(workspace, protected, path_glob, matches):
    for name, size in _files(workspace, protected):
        if size > MAX_BLOB_BYTES or (path_glob is not None and not fnmatchcase(name, path_glob)):
            continue
        path = relative_path(name)
        with _directory(workspace, path.parts[:-1]) as directory:
            data, _ = _read(directory, path.name, cap=MAX_BLOB_BYTES)
        if data is None or len(data) > MAX_BLOB_BYTES or b"\x00" in data:
            continue
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            continue
        for index, line in enumerate(text.splitlines(), 1):
            if matches(line):
                yield {"path": name, "line_number": index, "text": line[:300]}


def _grep(workspace, args, protected):
    pattern, path_glob, regex = args.get("pattern"), args.get("path_glob"), args.get("regex", False)
    if (args.keys() - {"pattern", "path_glob", "regex", "offset", "limit"}
            or not isinstance(pattern, str) or not pattern or type(regex) is not bool
            or (path_glob is not None and not isinstance(path_glob, str))):
        raise ValueError("invalid grep arguments")
    offset, limit = _page(args, 50)
    matches = re.compile(pattern).search if regex else lambda line: pattern in line
    return _paginated(_matching_lines(workspace, protected, path_glob, matches), offset, limit, "matches")


def register_standard_tools(registry):
    text = {"type": "string"}
    page = {"offset": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 1000}}
    edit = {"type": "object", "properties": {"old": text, "new": text, "replace_all": {"type": "boolean"}},
            "required": ["old", "new"], "additionalProperties": False}
    specs = (
        ("patch_file", "Atomically edit text under a SHA-256 version lock. Use null only to create a file.",
         {"path": text, "expected_sha256": {"type": ["string", "null"]},
          "edits": {"type": ["array", "null"], "items": edit}, "content": {"type": ["string", "null"]}},
         ["path", "expected_sha256"], _patch),
        ("grep_files", "Search text files with optional regex and path glob. Use next_offset to page.",
         {"pattern": text, "path_glob": {"type": ["string", "null"]}, "regex": {"type": "boolean"}, **page},
         ["pattern"], _grep),
        ("glob_files", "List matching workspace files and byte sizes. Use next_offset to page.",
         {"pattern": text, **page}, [], _glob),
    )
    for name, description, properties, required, operation in specs:
        schema = _definition(name, properties, required)["function"]["parameters"]
        registry.register(Tool(name, description, parameters=schema, workspace=operation))
