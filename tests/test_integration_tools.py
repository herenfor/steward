"""Artifact selection is explicit; conflicting files and stale edits cannot silently overwrite work."""
import asyncio
import hashlib

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.context_tools import ContextReader
from agent.integration import IntegrationTools
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import ToolRegistry
from agent_runtime.batch import BatchRunner
from agent_runtime.task_state import TaskState


@pytest.fixture
def fixture(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        (tmp_path / "base").mkdir()
        (tmp_path / "base" / "shared.txt").write_text("baseline")
        base = store.create([], tmp_path / "base")
        branches = [store.fork(base, f"part {i}", tmp_path / f"b{i}") for i in range(4)]
        for i, branch in enumerate(branches):
            store.start(branch)
            store.append(branch, [{"role": "assistant", "content": f"opinion {i}"}])
            (store.branch(branch).workspace / "shared.txt").write_text(f"version {i}")
            (store.branch(branch).workspace / f"part{i}.txt").write_text(str(i))
            store.finish(branch, "COMPLETE")
        heads = [store.branch(b).head_id for b in branches]
        decision = store.converge(base, tuple(heads), {"action": "continue"})
        store.continue_from(decision, "integrate", tmp_path / "joined")
        cursor = store.branch_at(decision)
        reader = ContextReader(store, decision, [cursor])
        tools = IntegrationTools(ToolRegistry(), reader, cursor.workspace)
        yield store, decision, heads, reader, tools, tmp_path / "joined"


def execute(tools, name, arguments):
    return asyncio.run(BatchRunner(1).run([tools.build(name, arguments, "call")])).records[0]


def test_conflict_reaches_model_as_failed_tool_then_hash_guarded_resolution(fixture):
    store, decision, heads, reader, tools, joined = fixture
    first = execute(tools, "adopt_file", {"context_id": heads[0], "path": "shared.txt"})
    assert first.state == TaskState.SUCCEEDED
    conflict = execute(tools, "adopt_file", {"context_id": heads[3], "path": "shared.txt"})
    assert conflict.state == TaskState.FAILED and "conflict" in str(conflict.error)
    assert (joined / "shared.txt").read_text() == "version 0"
    read = reader.read("read_file", {"branch_id": "current", "path": "shared.txt"})
    stale = execute(tools, "write_file", {"path": "shared.txt", "content": "resolved", "expected_sha256": None})
    assert stale.state == TaskState.FAILED
    resolved = execute(tools, "write_file", {"path": "shared.txt", "content": "resolved",
                                           "expected_sha256": read["sha256"]})
    assert resolved.state == TaskState.SUCCEEDED
    assert (joined / "shared.txt").read_text() == "resolved"
    assert reader.read("read_file", {"context_id": heads[3], "path": "shared.txt"})["text"] == "version 3"


def test_adoption_is_idempotent_and_preserves_selected_source_identity(fixture):
    _, _, heads, _, tools, joined = fixture
    args = {"context_id": heads[2], "path": "part2.txt"}
    first = execute(tools, "adopt_file", args)
    second = execute(tools, "adopt_file", args)
    assert first.result["changed"] is True and second.result["changed"] is False
    assert second.result["source_context_id"] == heads[2]
    assert second.result["sha256"] == hashlib.sha256(b"2").hexdigest()
    assert (joined / "part2.txt").read_text() == "2"


@pytest.mark.parametrize("path", ["../escape", "/tmp/escape", ".", ""])
def test_file_changes_cannot_escape_workspace(fixture, path):
    _, _, heads, _, tools, _ = fixture
    for name, args in [("adopt_file", {"context_id": heads[0], "path": path}),
                       ("write_file", {"path": path, "content": "x", "expected_sha256": None})]:
        assert execute(tools, name, args).state == TaskState.FAILED


def test_unrelated_sources_and_symlink_targets_are_rejected(fixture, tmp_path):
    store, _, heads, _, tools, joined = fixture
    unrelated = store.create([], tmp_path / "base")
    denied = execute(tools, "adopt_file", {"context_id": unrelated, "path": "shared.txt"})
    assert denied.state == TaskState.FAILED and "outside integration scope" in str(denied.error)
    outside = tmp_path / "outside"
    outside.write_text("original")
    (joined / "link").symlink_to(outside)
    denied = execute(tools, "write_file", {"path": "link", "content": "changed", "expected_sha256": None})
    assert denied.state == TaskState.FAILED and outside.read_text() == "original"


def test_read_workspace_selection_is_unambiguous_and_scoped(fixture):
    _, _, heads, reader, _, _ = fixture
    with pytest.raises(ValueError, match="exactly one"):
        reader.read("read_file", {"branch_id": "base", "context_id": heads[0], "path": "shared.txt"})
    with pytest.raises(ValueError, match="exactly one"):
        reader.read("workspace_diff", {})
    with pytest.raises(KeyError):
        reader.read("read_file", {"context_id": "unrelated", "path": "shared.txt"})


@pytest.mark.parametrize("action", ["ask_user", "fork"])
def test_continuation_cannot_bypass_other_decision_actions(tmp_path, action):
    with ContextStore(tmp_path / "context.db") as store:
        (tmp_path / "base").mkdir()
        base = store.create([], tmp_path / "base")
        decision = store.converge(base, (), {"action": action})
        with pytest.raises(ValueError, match="committed continue"):
            store.continue_from(decision, "integrate", tmp_path / "joined")
        with pytest.raises(ValueError, match="committed continue"):
            store.continue_from(base, "integrate", tmp_path / "joined")
        assert not (tmp_path / "joined").exists()


def test_repeated_continuation_cannot_rebind_or_reset_execution(fixture, tmp_path):
    store, decision, _, _, _, joined = fixture
    with pytest.raises(ValueError, match="already bound"):
        store.continue_from(decision, "another task", joined)
    with pytest.raises(ValueError, match="already bound"):
        store.continue_from(decision, "integrate", tmp_path / "other")
    assert not (tmp_path / "other").exists()
    model = FakeModel([ModelReply(text="stopped")])
    workbench = ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1)))
    result = asyncio.run(workbench.step(decision))
    assert store.continue_from(decision, "integrate", joined) == result.context_id
    assert store.branch_at(result.context_id).state == "COMPLETE"


def test_copy_failure_removes_only_the_new_workspace_and_leaves_decision_unbound(tmp_path, monkeypatch):
    import agent.context as module
    with ContextStore(tmp_path / "context.db") as store:
        (tmp_path / "base").mkdir()
        base = store.create([], tmp_path / "base")
        decision = store.converge(base, (), {"action": "continue"})
        def broken(source, target, **kwargs):
            (target / "partial").write_text("partial")
            raise OSError("copy failed")
        monkeypatch.setattr(module.shutil, "copytree", broken)
        with pytest.raises(OSError, match="copy failed"):
            store.continue_from(decision, "integrate", tmp_path / "joined")
        assert not (tmp_path / "joined").exists()
        assert store.db.execute("SELECT count(*) FROM context_continuations").fetchone()[0] == 0
        (tmp_path / "existing").mkdir()
        (tmp_path / "existing" / "sentinel").write_text("preserve")
        with pytest.raises(FileExistsError):
            store.continue_from(decision, "integrate", tmp_path / "existing")
        assert (tmp_path / "existing" / "sentinel").read_text() == "preserve"


def test_registration_failure_rolls_back_cursor_and_removes_only_new_workspace(tmp_path):
    import sqlite3
    with ContextStore(tmp_path / "context.db") as store:
        (tmp_path / "base").mkdir()
        base = store.create([], tmp_path / "base")
        decision = store.converge(base, (), {"action": "continue"})
        store.db.execute("CREATE TRIGGER reject_continuation BEFORE INSERT ON context_continuations "
                         "BEGIN SELECT RAISE(ABORT, 'registration failed'); END")
        store.db.commit()
        with pytest.raises(sqlite3.IntegrityError, match="registration failed"):
            store.continue_from(decision, "integrate", tmp_path / "joined")
        assert not (tmp_path / "joined").exists()
        assert store.db.execute("SELECT count(*) FROM context_branches").fetchone()[0] == 0
        assert store.node(decision)["sources"] == []


def test_nested_convergence_can_read_original_sources_without_summarized_handoffs(fixture, tmp_path):
    store, first_decision, original_heads, _, _, _ = fixture
    first = ContextWorkbench(store, Agent(FakeModel([ModelReply(text="stage one stopped")]),
                                          ToolRegistry(), BatchRunner(1)))
    integrated = asyncio.run(first.step(first_decision))
    children = [store.fork(integrated.context_id, f"follow-up {i}", tmp_path / f"follow{i}") for i in range(3)]
    for child in children:
        store.start(child)
        store.append(child, [{"role": "assistant", "content": "next stage evidence"}])
        store.finish(child, "COMPLETE")
    second = store.converge(integrated.context_id, tuple(store.branch(c).head_id for c in children),
                            {"action": "continue"})
    store.continue_from(second, "continue next stage", tmp_path / "next")
    model = FakeModel([ModelReply(tool_calls=[ToolCall(
        "original", "read_file", {"context_id": original_heads[0], "path": "part0.txt"})]),
        ModelReply(text="read original file")])
    workbench = ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1)))
    step = asyncio.run(workbench.step(second))
    asyncio.run(workbench.step(step.context_id))
    assert '"text": "0"' in model.calls[-1][-1]["content"]
