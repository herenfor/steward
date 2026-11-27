"""Offline Stage 5 tests for SQLite evidence and workspace recovery."""
import asyncio
import json
import os
import shutil
import sqlite3
import sys
import time
import zlib

import pytest

from agent import snapshots
from agent.context import ContextNotReady, ContextStore
from agent.context_tools import ContextReader
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import digest, encode
from agent.tools import Tool, ToolRegistry
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Stage 5 tests are offline")
    monkeypatch.setattr("socket.socket.connect", forbidden)
    monkeypatch.setattr("agent.model.urlopen", forbidden)


def call(name, arguments):
    return ModelReply(tool_calls=[ToolCall(name, name, arguments)])


def step(store, head, reply):
    return asyncio.run(Agent(FakeModel([reply]), ToolRegistry(), BatchRunner(1)).step(store, head))


def stored_tree(store, tree):
    return json.loads(store.db.execute("SELECT entries FROM artifact_trees WHERE tree_id=?", (tree,)).fetchone()[0])


def test_bonsai_checkpoints_restore_every_historical_version_and_path_causality(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    path = root / "value.txt"
    path.write_text("0")
    (root / "obsolete").write_text("delete me")
    with ContextStore(tmp_path / "store.db") as store:
        head = store.create([], root)
        versions = [(head, store.node_tree(head))]
        for index in range(1, 38):
            path.write_text(str(index))
            if index == 6:
                (root / "obsolete").unlink()
                (root / "new").write_text("added")
            head = store.advance(head, [])
            versions.append((head, store.node_tree(head)))
        same = store.advance(head, [])
        assert store.node_tree(same) == versions[-1][1]
        assert store.db.execute("SELECT COUNT(*) FROM artifact_trees").fetchone()[0] == len(versions)
    shutil.rmtree(root)
    with ContextStore(tmp_path / "store.db") as store:
        for index, (node, tree) in enumerate(versions):
            raw = stored_tree(store, tree)
            if index in {0, 32}:
                assert isinstance(raw, list)
            else:
                assert raw["base"] == versions[index - 1][1]
                assert raw["depth"] == index % 32
                assert any(entry["path"] == "value.txt" for entry in raw["upserts"])
                assert raw["deletes"] == (["obsolete"] if index == 6 else [])
            entries = snapshots.entries_for(store, tree)
            assert tree == digest(encode(entries))
            assert [entry["path"] for entry in entries] == (["obsolete", "value.txt"] if index < 6 else ["new", "value.txt"])
            assert snapshots.read_file(store, node, "value.txt")[0] == str(index).encode()
        assert store.tree_diff(versions[5][1], versions[6][1]) == [
            {"path": "new", "kind": "added", "old_sha256": None, "new_sha256": digest("added")},
            {"path": "obsolete", "kind": "deleted", "old_sha256": digest("delete me"), "new_sha256": None},
            {"path": "value.txt", "kind": "modified", "old_sha256": digest("5"), "new_sha256": digest("6")},
        ]
        assert [item["context_id"] for item in store.file_history("value.txt", head_id=versions[8][0])] == [
            node for node, _ in reversed(versions[:9])]
        assert len(store.file_history("value.txt")) == len(versions)
        assert store.tree_diff(versions[7][1], versions[7][1]) == []
        assert not store.db.execute("PRAGMA foreign_key_check").fetchall()


def test_injected_change_index_failure_rolls_back_node_tree_blobs_and_cache(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    path = root / "x"
    path.write_text("base")
    with ContextStore(tmp_path / "store.db") as store:
        head = store.create([], root)
        tables = ("context_nodes", "artifact_trees", "artifact_blobs", "context_node_trees",
                  "context_file_changes", "workspace_stat_cache", "context_message_blobs")
        before = {name: list(store.db.execute(f"SELECT * FROM {name}")) for name in tables}
        store.db.execute("""CREATE TRIGGER reject_file_change AFTER INSERT ON context_file_changes
            WHEN NEW.kind='modified' BEGIN SELECT RAISE(ABORT, 'injected index failure'); END""")
        path.write_text("changed")
        with pytest.raises(sqlite3.IntegrityError, match="injected index failure"):
            store.advance(head, [{"role": "user", "content": "中" * 3000}])
        assert before == {name: list(store.db.execute(f"SELECT * FROM {name}")) for name in tables}
        assert not store.db.execute("PRAGMA foreign_key_check").fetchall()


def test_stat_cache_uses_old_metadata_but_rereads_racy_clean_files(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    old, recent = root / "old", root / "recent"
    old.write_text("keep")
    recent.write_text("aaaa")
    old_ns = time.time_ns() - 5_000_000_000
    os.utime(old, ns=(old_ns, old_ns))
    real_stat, real_read = snapshots._stat, snapshots._read
    initial = real_stat(recent.stat())
    read = []

    def tracked(path, expected):
        read.append(path.name)
        return real_read(path, expected)

    monkeypatch.setattr(snapshots, "_read", tracked)
    with ContextStore(tmp_path / "store.db") as store:
        head = store.create([], root)
        read.clear()
        recent.write_text("bbbb")
        os.utime(recent, ns=(initial[4], initial[4]))

        def coarse_stat(info):
            # Simulate a filesystem whose mtime and ctime cannot distinguish the equal-size rewrite.
            value = real_stat(info)
            return initial if value[1] == initial[1] else value

        monkeypatch.setattr(snapshots, "_stat", coarse_stat)
        changed = store.advance(head, [])
        assert read == ["recent"]
        assert snapshots.read_file(store, changed, "recent")[0] == b"bbbb"
        assert snapshots.read_file(store, head, "recent")[0] == b"aaaa"
        assert store.tree_diff(store.node_tree(head), store.node_tree(changed))[0]["path"] == "recent"
        # A matching cache record cannot substitute for an absent stored blob.
        with store.db:
            store.db.execute("DELETE FROM artifact_blobs WHERE sha256=?", (digest("keep"),))
        read.clear()
        recovered = store.advance(changed, [])
        assert read == ["old", "recent"]
        assert snapshots.read_file(store, recovered, "old")[0] == b"keep"


def test_ignore_external_hash_and_attestation(tmp_path):
    registry = ToolRegistry()
    registry.register(Tool("check", "check large file",
        lambda _: [sys.executable, "-c", "from pathlib import Path; assert Path('large.bin').is_file()"],
        verifier=True))
    work = tmp_path / "work"
    with ContextStore(tmp_path / "store.db") as store:
        root = store.compose("check files", work, tools=("check",), required_verifiers=("check",))
        (work / ".stewardignore").write_text("# artifacts\n\n*.log\ncache/*\n.stewardignore\n")
        (work / "debug.log").write_text("excluded")
        (work / "cache").mkdir()
        (work / "cache/data").write_text("excluded")
        for name in ("node_modules", ".mypy_cache", ".ruff_cache", "dist", "build", ".tox", ".nox"):
            (work / name).mkdir()
            (work / name / "ignored").write_text("excluded")
        large = work / "large.bin"
        large.write_bytes(b"a" * (snapshots.MAX_BLOB_BYTES + 1))
        equal = work / "limit.bin"
        equal.write_bytes(b"x" * snapshots.MAX_BLOB_BYTES)
        executor = Agent(FakeModel([call("check", {})]), registry, BatchRunner(1))
        head = asyncio.run(executor.step(store, root)).context_id
        receipt = store.db.execute("SELECT id FROM context_attestations").fetchone()[0]
        tree = store.node_tree(head)
        entries = snapshots.entries_for(store, tree)
        assert [item["path"] for item in entries] == [".stewardignore", "large.bin", "limit.bin"]
        assert entries[1]["external"] is True
        assert "external" not in entries[2]
        assert store.attestation_status(receipt, tree)["status"] == "VALID"
        assert not store.db.execute("SELECT 1 FROM artifact_blobs WHERE sha256=?", (entries[1]["sha256"],)).fetchone()
        assert store.db.execute("SELECT max(size) FROM artifact_blobs").fetchone()[0] == snapshots.MAX_BLOB_BYTES
        with pytest.raises(ValueError, match="external snapshot file"):
            snapshots.read_file(store, head, "large.bin")
        target = tmp_path / "rejected"
        with pytest.raises(ValueError, match="external snapshot file"):
            snapshots.materialize(store, tree, target)
        assert not target.exists()
        with large.open("r+b") as stream:
            stream.write(b"b")
        revised = store.capture_tree(work)
        assert revised != tree
        assert store.attestation_status(receipt, revised)["status"] == "STALE"
        assert store.tree_diff(tree, revised)[0]["path"] == "large.bin"


def test_symlink_ignore_file_is_rejected(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    external = tmp_path / "outside"
    external.write_text("*.txt")
    (root / ".stewardignore").symlink_to(external)
    with ContextStore(":memory:") as store, pytest.raises(PermissionError, match="stewardignore"):
        store.create([], root)


def test_large_messages_deduplicate_and_round_trip_at_utf8_boundary(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    exact = "中" * 1365 + "a"
    long = "中文 repeated output\n" * 500
    tool = {"role": "tool", "tool_call_id": "read", "content": long}
    with ContextStore(tmp_path / "store.db") as store:
        base = store.create([{"role": "user", "content": exact}], source)
        nodes = []
        for name in ("a", "b"):
            branch = store.fork(base, name, tmp_path / name)
            store.start(branch)
            nodes.append(store.append(branch, [tool]))
        raw = json.loads(store.db.execute("SELECT messages FROM context_nodes WHERE id=?", (base,)).fetchone()[0])
        assert raw[0]["content"] == exact
        blobs = list(store.db.execute("SELECT sha256, size, content FROM context_message_blobs"))
        assert len(blobs) == 1
        sha, size, packed = blobs[0]
        assert sha == digest(long) and size == len(long.encode()) and len(packed) < size
        assert zlib.decompress(packed).decode() == long
        for node in nodes:
            raw = json.loads(store.db.execute("SELECT messages FROM context_nodes WHERE id=?", (node,)).fetchone()[0])
            assert raw[0]["content"] == {"__blob__": sha, "size": size}
            assert store.node(node)["messages"] == [tool]
            assert store.history(node)[-1] == tool


def test_diskless_review_and_probe_after_source_destroyed(tmp_path):
    source = tmp_path / "repo"
    source.mkdir()
    path = source / "rule.py"
    path.write_text("price = 1\n")
    with ContextStore(tmp_path / "store.db") as store:
        base = store.create([], source)
        path.write_text("price = 2\n")
        changed = store.advance(base, [])
        shutil.rmtree(source)
        before = set(tmp_path.iterdir())
        review = store.compose("Review", base_context=changed, sources={"old": base}, entries=("old",),
                               probe_enabled=True)
        cursor = store.branch_at(review)
        assert cursor.workspace is None and store.node(review)["workspace"] == ""
        assert store.node_tree(review) == store.node_tree(changed)
        assert isinstance(stored_tree(store, store.node_tree(review)), list)
        assert store.file_history("rule.py", head_id=review)[1]["context_id"] == changed
        assert store.tree_diff(store.node_tree(base), store.node_tree(changed))[0]["kind"] == "modified"
        step(store, review, call("spawn_probe", {"goal": "verify rule", "max_steps": 4}))
        child = store.active_head(review)
        result = step(store, child, call("read_file", {"branch_id": "current", "path": "rule.py"}))
        assert result.report.records[0].result["text"] == "price = 2\n"
        result = step(store, result.context_id, call("workspace_diff", {"context_id": base}))
        assert "+price = 1" in result.report.records[0].result["text"]
        result = step(store, result.context_id, call("return_probe", {"conclusion": "Compare both versions",
            "evidence": [{"context_id": changed, "path": "rule.py", "start_line": 1, "end_line": 1}]}))
        parent = store.active_head(review)
        clipping = json.loads(store.node(parent)["messages"][0]["content"])["evidence"][0]
        assert clipping["kernel_verified"] and clipping["kernel_excerpt"] == "price = 2"
        end = step(store, parent, ModelReply(text="Reviewed"))
        assert end.done and store.node_tree(end.context_id) == store.node_tree(changed)
        assert set(tmp_path.iterdir()) == before and not source.exists()
        default = store.compose("Default", sources={"entry": base}, entries=("entry",))
        assert store.node_tree(default) == store.node_tree(base)
        empty = store.compose("Empty")
        assert snapshots.entries_for(store, store.node_tree(empty)) == []
        with pytest.raises(ValueError, match="built-in"):
            store.compose("Invalid", tools=("shell",))
        physical = store.compose("Separate physical work", tmp_path / "new")
        assert store.branch_at(physical).workspace == tmp_path / "new"


def test_sparse_materialization_and_active_dirty_rollback(tmp_path):
    workspace = tmp_path / "work"
    with ContextStore(tmp_path / "store.db") as store:
        root = store.compose("work", workspace)
        (workspace / "src").mkdir()
        (workspace / "src/core.py").write_text("value = 42\n")
        (workspace / "src/core.py").chmod(0o751)
        (workspace / ".stewardignore").write_text("*.log\n")
        (workspace / "docs.txt").write_text("keep")
        claim = store.claim_step(root, 5, 2)
        branch = store.branch(claim.branch_id)
        tree = store.node_tree(branch.head_id)
        assert snapshots.materialize(store, tree, tmp_path / "cold", paths=["src"]) == ["src/core.py"]
        assert (tmp_path / "cold/src/core.py").stat().st_mode & 0o777 == 0o751
        assert not (tmp_path / "cold/docs.txt").exists()
        # Replace a previously tracked directory with a file and a tracked file with a directory.
        shutil.rmtree(workspace / "src")
        (workspace / "src").write_text("crash")
        (workspace / "docs.txt").unlink()
        (workspace / "docs.txt").mkdir()
        (workspace / "docs.txt/junk").write_text("crash")
        (workspace / "tool.log").write_text("keep ignored log")
        dirty = store.workspace_dirty(branch.branch_id)
        assert {item["path"]: item["kind"] for item in dirty} == {
            "docs.txt": "deleted", "docs.txt/junk": "added", "src": "added", "src/core.py": "deleted"}
        counts = store.db.execute("SELECT count(*) FROM artifact_blobs").fetchone()
        assert store.restore_workspace(branch.branch_id) == [".stewardignore", "docs.txt", "src/core.py"]
        assert store.workspace_dirty(branch.branch_id) == []
        assert store.db.execute("SELECT count(*) FROM artifact_blobs").fetchone() == counts
        assert (workspace / "tool.log").read_text() == "keep ignored log"
        assert (workspace / "src/core.py").read_text() == "value = 42\n"
        assert (workspace / "src/core.py").stat().st_mode & 0o777 == 0o751
        assert store.branch(branch.branch_id) == branch
        assert store.execution(branch.branch_id)["phase"] == "ACTIVE"
        with pytest.raises(ContextNotReady):
            step(store, branch.head_id, ModelReply(text="must never run"))
        store.finish(branch.branch_id, "UNKNOWN")
        (workspace / "docs.txt").write_text("changed again")
        store.restore_workspace(branch.branch_id)
        assert store.branch(branch.branch_id).state == "UNKNOWN"
        assert (workspace / "docs.txt").read_text() == "keep"


def test_materialization_rejects_escape_symlinks_and_protected_directory_content(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / "x").write_text("snapshot")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "x").write_text("outside")
    target = tmp_path / "target"
    target.mkdir()
    (target / "x").symlink_to(outside / "x")
    with ContextStore(":memory:") as store:
        tree = store.node_tree(store.create([], root))
        with pytest.raises(PermissionError):
            snapshots.materialize(store, tree, target, clean=True)
        with pytest.raises(PermissionError):
            snapshots.materialize(store, tree, target, paths=["../outside"])
        with pytest.raises(PermissionError):
            snapshots.materialize(store, tree, target / "x")
        assert (outside / "x").read_text() == "outside"
        (target / "x").unlink()
        (target / "x").mkdir()
        (target / "x/node_modules").mkdir()
        with pytest.raises(PermissionError):
            snapshots.materialize(store, tree, target, clean=True)
        assert (target / "x/node_modules").is_dir()


def test_handoff_promotes_existing_delta_to_legacy_keyframe(tmp_path):
    work = tmp_path / "work"
    with ContextStore(tmp_path / "store.db") as store:
        root = store.compose("source", work, probe_enabled=True)
        result = step(store, root, call("list_sources", {}))
        cursor = store.branch_at(result.context_id).branch_id
        (work / "x").write_text("handoff")
        first = store.append(cursor, [])
        tree = store.node_tree(first)
        assert isinstance(stored_tree(store, tree), dict)
        target = store.handoff(first, tmp_path / "copy",
            state=ContinuationState(goals=(ContextSelection(result.context_id),)))
        assert store.node_tree(target) == tree
        assert isinstance(stored_tree(store, tree), list)
        assert snapshots.read_file(store, first, "x")[0] == b"handoff"


def test_file_database_wal_allows_read_during_write_and_memory_stays_memory(tmp_path):
    db = tmp_path / "store.db"
    source = tmp_path / "repo"
    source.mkdir()
    with ContextStore(db) as writer, ContextStore(db) as reader:
        assert writer.db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert reader.db.execute("PRAGMA busy_timeout").fetchone() == (5000,)
        assert reader.db.execute("PRAGMA foreign_keys").fetchone() == (1,)
        node = writer.create([], source)
        (source / "x").write_text("new")
        with writer.db:
            unpublished = writer._insert([], source, node)
            assert reader.node_tree(node) == writer.node_tree(node)
            with pytest.raises(KeyError):
                reader.node(unpublished)
        assert snapshots.read_file(reader, unpublished, "x")[0] == b"new"
    with ContextStore(":memory:") as store:
        assert store.db.execute("PRAGMA journal_mode").fetchone() == ("memory",)


def test_full_restore_uses_committed_ignore_rules(tmp_path):
    workspace = tmp_path / "repo"
    with ContextStore(":memory:") as store:
        root = store.compose("empty accepted tree", workspace)
        (workspace / ".stewardignore").write_text("hidden.txt\n")
        (workspace / "hidden.txt").write_text("uncommitted output")
        cursor = store.branch_at(root).branch_id
        assert store.restore_workspace(cursor) == []
        assert not list(workspace.iterdir())
        assert store.workspace_dirty(cursor) == []


def test_legacy_snapshot_history_backfill_after_workspace_is_deleted(tmp_path):
    workspace = tmp_path / "repo"
    workspace.mkdir()
    path = workspace / "legacy.txt"
    path.write_text("start")
    db = tmp_path / "store.db"
    with ContextStore(db) as store:
        base = store.create([], workspace)
        path.write_text("next")
        head = store.advance(base, [])
        snapshots.checkpoint(store, store.node_tree(head))
        store.db.commit()
        store.db.execute("DROP TABLE context_file_changes")
    shutil.rmtree(workspace)
    for _ in range(2):
        with ContextStore(db) as store:
            history = store.file_history("legacy.txt", head_id=head)
            assert [(item["context_id"], item["kind"]) for item in history] == [(head, "modified"), (base, "added")]
            assert snapshots.read_file(store, head, "legacy.txt")[0] == b"next"
