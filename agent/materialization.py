"""Recreate a selected immutable file tree in a quiescent workspace."""
import os
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile

from .artifacts import _raise, ignore_rules, ignored, parse_rules
from .snapshots import blob, database_files, entries_for, relative_path


def _mode(path):
    try:
        return path.lstat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        return 0


def _inventory(root, rules, excluded):
    files, directories = set(), set()
    for directory, children, names in root.walk(on_error=_raise, follow_symlinks=False):
        children[:] = [name for name in children if not ignored((directory / name).relative_to(root), rules)]
        directories.update(directory / name for name in children)
        files.update(path for name in names if (path := directory / name) not in excluded
            and not ignored(path.relative_to(root), rules) and stat.S_ISREG(_mode(path)))
    return files, directories


def _check_destination(path, removed, replaced_dirs):
    mode = _mode(path)
    if mode and not stat.S_ISREG(mode) and path not in replaced_dirs:
        raise PermissionError(f"cannot replace workspace path: {path}")
    for parent in path.parents:
        mode = _mode(parent)
        if mode and not stat.S_ISDIR(mode) and parent not in removed:
            raise PermissionError(f"cannot traverse workspace path: {parent}")


def _write(path, payload, mode):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(payload)
            stream.flush()
            os.fchmod(stream.fileno(), mode)
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def restore(store, tree_id, target, *, paths, clean):
    root = Path(os.path.abspath(target))
    # Resolve only after checking the original path for symlink components.
    for directory in (*reversed(root.parents), root):
        mode = _mode(directory)
        if mode and not stat.S_ISDIR(mode):
            raise PermissionError(f"materialization target must be a regular directory: {directory}")
    if isinstance(paths, (str, bytes)):
        raise ValueError("paths must be a sequence of relative paths")
    prefixes = None if paths is None else {relative_path(os.fspath(path)) for path in paths}
    selected = {}
    protected = database_files(store)
    for entry in entries_for(store, tree_id):
        path = relative_path(entry["path"])
        if prefixes is not None and path not in prefixes and not prefixes.intersection(path.parents):
            continue
        destination = root / path
        if destination in protected:
            raise PermissionError("materialization cannot replace the open database")
        if entry.get("external") or not store.db.execute(
                "SELECT 1 FROM artifact_blobs WHERE sha256=?", (entry["sha256"],)).fetchone():
            blob(store, entry)  # Raise the same error as read_file, before changing any files.
        selected[destination] = entry

    removed, replaced_dirs = set(), set()
    if clean:
        rule_entry = selected.get(root / ".stewardignore")
        if (root / ".stewardignore").is_symlink():
            raise PermissionError(".stewardignore must not be a symlink")
        if rule_entry:
            rules = parse_rules(blob(store, rule_entry).decode("utf-8"))
        else:
            rules = () if prefixes is None else ignore_rules(root)
        files, directories = _inventory(root, rules, protected)
        removed = files - selected.keys()
        for directory in directories & selected.keys():
            # Only remove directories whose complete contents are scheduled for removal.
            for item in directory.rglob("*"):
                if item not in directories and item not in removed:
                    raise PermissionError(f"cannot replace directory containing unselected files: {directory}")
            replaced_dirs.add(directory)

    for path in selected:
        _check_destination(path, removed, replaced_dirs)
    root.mkdir(parents=True, exist_ok=True)
    for path in sorted(removed):
        path.unlink()
    for directory in replaced_dirs:
        # Directories were checked above. Remove now empty descendants first.
        for child in sorted((item for item in directories if item.is_relative_to(directory)),
                            key=lambda item: len(item.parts), reverse=True):
            child.rmdir()
    for path, entry in selected.items():
        _write(path, blob(store, entry), entry["mode"])
    return [path.relative_to(root).as_posix() for path in selected]
