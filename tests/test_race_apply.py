from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from steward import Store, snapshots
from steward import race_apply
from steward.race_apply import WorkspaceConflict, apply_tree_delta

pytestmark = pytest.mark.skipif(os.name != "posix", reason="POSIX race publication")


def _write(root: Path, path: str, contents: str) -> None:
    file = root / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(contents, encoding="utf-8")


@pytest.fixture
def trees(tmp_path):
    host = tmp_path / "host"
    candidate = tmp_path / "candidate"
    host.mkdir()
    candidate.mkdir()
    with Store(tmp_path / "sessions.db") as store:
        yield store.db, host, candidate


def test_race_apply_only_writes_delta_and_captures_the_merged_tree(trees):
    db, host, candidate = trees
    for root in (host, candidate):
        _write(root, "other.txt", "unchanged in the candidate")
    _write(host, "updated.txt", "before")
    _write(candidate, "updated.txt", "candidate")
    _write(host, "removed.txt", "before")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)
    _write(host, "other.txt", "concurrent save")
    _write(host, "new-from-editor.txt", "new from editor")
    untouched_inode = (host / "other.txt").stat().st_ino
    published = []

    merged = apply_tree_delta(db, host, base, winner, published.append)

    assert published == [merged]
    assert merged != winner
    assert not (host / "removed.txt").exists()
    assert (host / "other.txt").stat().st_ino == untouched_inode
    assert snapshots.read_text(db, merged, "updated.txt") == "candidate"
    assert snapshots.read_text(db, merged, "other.txt") == "concurrent save"
    assert snapshots.read_text(db, merged, "new-from-editor.txt") == "new from editor"


def test_manifest_precedes_moves_and_cleanup_failure_warns(trees, monkeypatch, caplog):
    db, host, candidate = trees
    _write(host, 'a', 'old')
    _write(host, 'dir/b', 'old')
    _write(candidate, 'a', 'new')
    base, target = snapshots.capture(db, host), snapshots.capture(db, candidate)
    rename = os.rename
    moves = []

    def check_manifest(src, dst, **kwargs):
        journal, = host.parent.glob('.steward-race-apply-*')
        assert json.loads((journal / 'manifest.json').read_text()) == {
            'base_tree': base, 'target_tree': target, 'moved': {'a': 'original-0', 'dir/b': 'original-1'}}
        moves.append(dst)
        return rename(src, dst, **kwargs)

    def busy(path):
        raise OSError('directory not empty (.nfs1234)')

    monkeypatch.setattr(os, 'rename', check_manifest)
    monkeypatch.setattr(race_apply.shutil, 'rmtree', busy)
    published = []
    assert apply_tree_delta(db, host, base, target, published.append) == target
    assert moves == ['original-0', 'original-1'] and published == [target]
    assert '.steward-race-apply-' in caplog.text and '.nfs1234' in caplog.text


def test_race_base_keeps_regular_venv_files_through_publication(trees):
    db, host, candidate = trees
    for path in (".venv", "pkg/.venv"):
        _write(host, path, "tracked file")
    base = snapshots.capture(db, host)
    snapshots.materialize(db, snapshots.race_base(db, base), candidate)
    _write(candidate, "unrelated", "winner")
    winner = snapshots.capture(db, candidate)

    assert apply_tree_delta(db, host, base, winner, lambda _: None) == winner
    for path in (".venv", "pkg/.venv"):
        assert (host / path).read_text() == "tracked file"


@pytest.mark.parametrize("collision", ["same-path", "untracked", "ignored", "symlink", "topology"])
def test_race_apply_fails_closed_on_host_collision(trees, collision):
    db, host, candidate = trees
    _write(host, ".gitignore", "blocked.txt\nlocal/secret.txt\n")
    _write(candidate, ".gitignore", "")
    _write(host, "removed.txt", "original")
    if collision == "same-path":
        _write(host, "blocked.txt", "original")
        base = snapshots.capture(db, host, base_tree_id=snapshots.capture(db, candidate))
        # Keep the path in the base snapshot by removing the ignore at capture.
        _write(host, ".gitignore", "")
        base = snapshots.capture(db, host, base_tree_id=base)
        _write(host, "blocked.txt", "edited")
        _write(candidate, "blocked.txt", "winner")
    else:
        if collision == "topology":
            _write(host, "local/known.txt", "known")
        base = snapshots.capture(db, host)
        if collision == "untracked":
            _write(host, "new.txt", "created while racing")
            _write(candidate, "new.txt", "winner")
        elif collision == "ignored":
            _write(host, "blocked.txt", "ignored content")
            _write(candidate, "blocked.txt", "winner")
        elif collision == "symlink":
            (host / "redirect").symlink_to(candidate, target_is_directory=True)
            _write(candidate, "redirect/file", "winner")
        else:
            _write(host, "local/secret.txt", "ignored content")
            _write(candidate, "local", "winner")
    winner = snapshots.capture(db, candidate)
    before = {str(path.relative_to(host)): path.read_bytes()
              for path in host.rglob("*") if path.is_file()}
    with pytest.raises(WorkspaceConflict):
        apply_tree_delta(db, host, base, winner, lambda _: pytest.fail("published a conflict"))
    assert {str(path.relative_to(host)): path.read_bytes()
            for path in host.rglob("*") if path.is_file()} == before


def test_race_apply_supports_file_directory_transitions(trees):
    db, host, candidate = trees
    _write(host, "dir-to-file/child/deep", "before")
    _write(host, "file-to-dir", "before")
    _write(candidate, "dir-to-file", "after")
    _write(candidate, "file-to-dir/child/deep", "after")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)

    assert apply_tree_delta(db, host, base, winner, lambda _: None) == winner
    assert (host / "dir-to-file").read_text() == "after"
    assert (host / "file-to-dir/child/deep").read_text() == "after"


def test_race_apply_stages_external_file_failure_before_deleting_host(trees):
    db, host, candidate = trees
    _write(host, "removed.txt", "keep")
    data = b"x" * (2 * 1024 * 1024 + 1)
    (candidate / "large.bin").write_bytes(data)
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)

    (candidate / "large.bin").unlink()
    with pytest.raises(ValueError, match="did not materialize the full tree delta"):
        apply_tree_delta(db, host, base, winner, lambda _: pytest.fail("published an incomplete delta"))
    assert (host / "removed.txt").read_text() == "keep"

    (candidate / "large.bin").write_bytes(data)
    assert apply_tree_delta(db, host, base, winner, lambda _: None) == winner
    assert (host / "large.bin").read_bytes() == data
    assert not (host / "removed.txt").exists()


@pytest.mark.parametrize("problem", [RuntimeError, KeyboardInterrupt])
def test_race_apply_rolls_back_publication_failure_and_interrupt(trees, problem):
    db, host, candidate = trees
    _write(host, "directory/original", "before")
    _write(host, "file", "before")
    _write(host, "a.txt", "old")
    _write(candidate, "directory", "file")
    _write(candidate, "file/created", "new")
    _write(candidate, "a.txt", "new")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)

    def fail(_):
        assert (host / "directory").read_text() == "file"
        raise problem("injected publication error")

    with pytest.raises(problem):
        apply_tree_delta(db, host, base, winner, fail)
    assert (host / "directory/original").read_text() == "before"
    assert (host / "file").read_text() == "before"
    assert (host / "a.txt").read_text() == "old"
    assert not list(host.parent.glob(".steward-race-apply-*"))


@pytest.mark.parametrize("atomic", [True, False])
def test_race_rollback_preserves_editor_save_and_retains_original(trees, atomic):
    db, host, candidate = trees
    _write(host, "file.txt", "original")
    _write(host, "remove.txt", "original too")
    _write(candidate, "file.txt", "winner")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)

    def concurrent_edit(_):
        if atomic:
            _write(host, "editor.tmp", "saved while applying")
            (host / "editor.tmp").replace(host / "file.txt")
        else:
            _write(host, "file.txt", "saved while applying")
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt) as failure:
        apply_tree_delta(db, host, base, winner, concurrent_edit)

    assert (host / "file.txt").read_text() == "saved while applying"
    assert (host / "remove.txt").read_text() == "original too"
    journal, = host.parent.glob(".steward-race-apply-*")
    assert str(journal) in failure.value.__notes__[0]
    recovery = json.loads((journal / "recovery.json").read_text())
    assert recovery["unresolved"] == ["file.txt"]
    assert (journal / recovery["originals"]["file.txt"]).read_text() == "original"


def test_race_apply_revalidates_source_after_move(trees, monkeypatch):
    db, host, candidate = trees
    _write(host, "file.txt", "original")
    _write(candidate, "file.txt", "winner")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)
    real_rename = os.rename

    def race_rename(src, dst, **kwargs):
        if src == "file.txt" and dst == "original-0":
            _write(host, "editor.tmp", "just saved")
            os.replace(host / "editor.tmp", host / "file.txt")
        return real_rename(src, dst, **kwargs)

    monkeypatch.setattr(race_apply.os, "rename", race_rename)
    with pytest.raises(WorkspaceConflict, match="file.txt"):
        apply_tree_delta(db, host, base, winner, lambda _: pytest.fail("published a conflict"))
    assert (host / "file.txt").read_text() == "just saved"
    assert not list(host.parent.glob(".steward-race-apply-*"))


@pytest.mark.parametrize("terminate", [False, True], ids=["sigint", "sigterm"])
def test_race_apply_rolls_back_after_a_signal_in_a_file_operation(trees, monkeypatch, terminate):
    import signal

    db, host, candidate = trees
    _write(host, "file.txt", "before")
    _write(candidate, "file.txt", "winner")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)
    link = os.link
    signum = signal.SIGTERM if terminate else signal.SIGINT

    class Interrupted(KeyboardInterrupt):
        pass

    def original_handler(received, _frame):
        assert received == signum
        raise Interrupted

    def interrupt_after_install(src, dst, **kwargs):
        link(src, dst, **kwargs)
        if src == dst == "file.txt":
            signal.raise_signal(signum)

    monkeypatch.setattr(race_apply.os, "link", interrupt_after_install)
    previous = signal.signal(signum, original_handler)
    try:
        with pytest.raises(Interrupted):
            apply_tree_delta(db, host, base, winner, lambda _: pytest.fail("published after interruption"))
        assert signal.getsignal(signum) is original_handler
    finally:
        signal.signal(signum, previous)
    assert (host / "file.txt").read_text() == "before"
    assert not list(host.parent.glob(".steward-race-apply-*"))


def test_race_apply_never_removes_an_ignored_save_during_directory_retirement(trees, monkeypatch):
    db, host, candidate = trees
    for root in (host, candidate):
        _write(root, ".gitignore", "pkg/local\n")
    _write(host, "pkg/source", "tracked")
    _write(candidate, "pkg", "winner")
    base = snapshots.capture(db, host)
    winner = snapshots.capture(db, candidate)
    rmdir = os.rmdir

    def save_before_removal(path, **kwargs):
        if path == "pkg":
            _write(host, "pkg/local", "editor data")
        rmdir(path, **kwargs)

    monkeypatch.setattr(race_apply.os, "rmdir", save_before_removal)
    with pytest.raises(OSError):
        apply_tree_delta(db, host, base, winner, lambda _: pytest.fail("published after collision"))
    assert (host / "pkg/source").read_text() == "tracked"
    assert (host / "pkg/local").read_text() == "editor data"
