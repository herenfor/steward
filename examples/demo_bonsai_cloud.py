"""Offline benchmark and cloud workspace lifecycle demo.

Run with PYTHONPATH=. .venv/bin/python examples/demo_bonsai_cloud.py.
"""
import asyncio
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

from agent import snapshots
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner


FILE_COUNT = 160
EDIT_COUNT = 40


class FullTreeStore(ContextStore):
    """Benchmark control using the same scan, blobs and transactions with full trees."""
    def _snapshot(self, workspace, parent_tree):
        return super()._snapshot(workspace, None)


def evolve(store_type, root, workspace):
    started = time.perf_counter()
    with store_type(root) as store:
        base = store.create([], workspace)
        head = base
        rule = workspace / "src/rule.py"
        for index in range(1, EDIT_COUNT + 1):
            rule.write_text(f"RATE = {index}\n")
            head = store.advance(head, [])
        elapsed = time.perf_counter() - started
        count, bytes_, keyframes = store.db.execute(
            "SELECT COUNT(*), SUM(length(CAST(entries AS BLOB))), "
            "SUM(json_type(entries)='array') FROM artifact_trees").fetchone()
        try:
            (page_bytes,) = store.db.execute(
                "SELECT SUM(pgsize) FROM dbstat WHERE name='artifact_trees'").fetchone()
        except sqlite3.OperationalError as error:
            if "no such table" not in str(error):
                raise
            page_bytes = None  # dbstat is optional in SQLite builds.
        report = {"snapshot_count": count, "tree_json_bytes": bytes_, "tree_table_page_bytes": page_bytes,
                  "keyframes": keyframes, "delta_rows": count - keyframes, "evolve_seconds": round(elapsed, 6)}
        return report, base, head, store.node_tree(head)


def reply(name, **arguments):
    return ModelReply(tool_calls=[ToolCall(name, name, arguments)])


async def review(store, base, head):
    started = time.perf_counter()
    root = store.compose("Identify the final rate change from immutable evidence.",
        base_context=head, sources={"old": base}, entries=("old",))
    diff = store.tree_diff(store.node_tree(base), store.node_tree(head))
    if [item["path"] for item in diff] != ["src/rule.py"]:
        raise RuntimeError("review did not locate the changed file")
    model = FakeModel([
        reply("read_file", branch_id="current", path=diff[0]["path"]),
        reply("workspace_diff", context_id=base),
        ModelReply(text="The recorded rate reached 40 and needs correction to 42."),
    ])
    agent = Agent(model, ToolRegistry(), BatchRunner(1))
    node = root
    observations = []
    for _ in range(3):
        result = await agent.step(store, node)
        node = result.context_id
        if result.report:
            record = result.report.records[0]
            if record.state.value != "SUCCEEDED":
                raise RuntimeError(f"diskless read failed: {record.error}")
            observations.append(record.result["text"])
    if (not result.done or store.branch_at(node).workspace is not None
            or observations[0] != "RATE = 40\n" or "-RATE = 40" not in observations[1]):
        raise RuntimeError("diskless review did not read both versions")
    history_count = len(store.file_history(diff[0]["path"], head_id=head))
    return {"workspace": None, "changed_path": diff[0]["path"], "history_entries": history_count,
            "seconds": round(time.perf_counter() - started, 6)}


async def repair(store, tree, target):
    started = time.perf_counter()
    root = store.compose("Set the rate to 42 and verify it.", target,
                         tools=("fix", "check"), required_verifiers=("check",))
    paths = snapshots.materialize(store, tree, target, paths=["src"])
    sparse_elapsed = time.perf_counter() - started
    if paths != ["src/rule.py", "src/support.py"] or (target / "docs").exists():
        raise RuntimeError("sparse checkout materialized incorrect paths")
    registry = ToolRegistry()
    registry.register(Tool("fix", "Set the rate to 42", lambda _: [
        sys.executable, "-B", "-c", "from pathlib import Path; Path('src/rule.py').write_text('RATE = 42\\n')"]))
    registry.register(Tool("check", "Validate the rate using the restored support module", lambda _: [
        sys.executable, "-B", "-c", "import sys; sys.path.insert(0,'src'); "
        "from rule import RATE; from support import EXPECTED; assert RATE == EXPECTED"], verifier=True))
    runner = BatchRunner(1)
    agent = Agent(FakeModel([reply("fix"), reply("check"), ModelReply(text="Verified.")]), registry, runner)
    node = root
    for _ in range(3):
        result = await agent.step(store, node)
        node = result.context_id
    report = await BatchRunner(1).run([WorkspaceTools(registry, target).build("check", {}, "independent")])
    record = report.records[0]
    if not result.done or record.state.value != "SUCCEEDED" or record.cleanup.value != "DONE" or record.result.returncode != 0:
        raise RuntimeError("independent repair check failed")
    return {"materialized_paths": paths, "cold_start_seconds": round(sparse_elapsed, 6),
            "repair_and_check_seconds": round(time.perf_counter() - started - sparse_elapsed, 6),
            "acceptance": {"state": record.state.value, "cleanup": record.cleanup.value,
                           "returncode": record.result.returncode}}


async def demo(root):
    started = time.perf_counter()
    root = Path(root)
    workspace = root / "ephemeral"
    (workspace / "docs").mkdir(parents=True)
    (workspace / "src").mkdir()
    age = time.time_ns() - 5_000_000_000
    for index in range(FILE_COUNT - 2):
        path = workspace / "docs" / f"{index:03}.txt"
        path.write_text(f"Unchanged repository document {index}\n")
        os.utime(path, ns=(age, age))
    (workspace / "src/support.py").write_text("EXPECTED = 42\n")
    os.utime(workspace / "src/support.py", ns=(age, age))
    rule = workspace / "src/rule.py"
    rule.write_text("RATE = 0\n")
    full, _, _, full_tree = evolve(FullTreeStore, root / "full.db", workspace)
    rule.write_text("RATE = 0\n")
    bonsai, base, head, tree = evolve(ContextStore, root / "bonsai.db", workspace)
    if tree != full_tree or bonsai["tree_json_bytes"] >= full["tree_json_bytes"]:
        raise RuntimeError("benchmark arms diverged or incremental storage did not shrink")
    shutil.rmtree(workspace)
    with ContextStore(root / "bonsai.db") as store:
        audit = await review(store, base, head)
        fixed = await repair(store, tree, root / "replacement")
        if workspace.exists():
            raise RuntimeError("source workspace was recreated")
    return {"files": FILE_COUNT, "edits": EDIT_COUNT, "full": full, "bonsai": bonsai,
            "tree_json_reduction": round(1 - bonsai["tree_json_bytes"] / full["tree_json_bytes"], 6),
            "source_destroyed": True, "diskless_review": audit, "repair": fixed,
            "total_seconds": round(time.perf_counter() - started, 6)}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="steward-bonsai-") as temp:
        print(json.dumps(asyncio.run(demo(temp)), ensure_ascii=False, indent=2))
