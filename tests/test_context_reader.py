"""收敛方能分页读原始证据，但不能越出对应上下文与产物范围。"""
import asyncio
import json

import pytest

from agent.collaboration import ContextWorkbench
from agent.context_tools import ContextReader
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import ToolRegistry
from agent_runtime.batch import BatchRunner


def prepare_reader(tmp_path):
    store = ContextStore(tmp_path / "context.db")
    base_path = tmp_path / "base"
    base_path.mkdir()
    (base_path / "file.txt").write_text("baseline")
    base = store.create([{"role": "user", "content": "original evidence " * 500}], base_path)
    branch = store.fork(base, "task", tmp_path / "branch")
    store.start(branch)
    store.append(branch, [{"role": "assistant", "content": "a conflicting view " * 500}])
    store.finish(branch, "COMPLETE")
    return store, base, branch, ContextReader(store, base, [store.branch(branch)])


def test_pagination_returns_only_node_messages_with_explicit_parent_reference(tmp_path):
    store, base, branch, reader = prepare_reader(tmp_path)
    head = store.branch(branch).head_id
    chunks, offset = [], 0
    while offset is not None:
        page = reader.read("read_context", {"context_id": head, "offset": offset, "limit": 317})
        assert len(page["text"]) <= 317
        chunks.append(page["text"])
        offset = page["next_offset"]
    assert json.loads("".join(chunks)) == store.node(head)["messages"]
    assert "original evidence" not in "".join(chunks)
    assert page["parent"] == store.node(head)["parent"]
    # 祖先仍可显式读取，权限不随取消自动继承而丢失。
    baseline_page = reader.read("read_context", {"context_id": base})
    assert "original evidence" in baseline_page["text"]
    store.close()


def test_scope_excludes_unrelated_context_and_escaped_files(tmp_path):
    store, base, branch, reader = prepare_reader(tmp_path)
    unrelated = store.create([{"role": "user", "content": "private other task"}], tmp_path / "base")
    with pytest.raises(PermissionError):
        reader.read("read_context", {"context_id": unrelated})
    for path in ["../base/file.txt", str(tmp_path / "base" / "file.txt")]:
        with pytest.raises(PermissionError):
            reader.read("read_file", {"branch_id": branch, "path": path})
    (tmp_path / "branch" / "link").symlink_to(tmp_path / "base" / "file.txt")
    with pytest.raises(PermissionError):
        reader.read("read_file", {"branch_id": branch, "path": "link"})
    assert reader.read("read_file", {"branch_id": "base", "path": "file.txt"})["text"] == "baseline"
    store.close()


@pytest.mark.parametrize("paging", [{"offset": -1}, {"limit": 0}, {"limit": 4001}, {"offset": True}, {"extra": 1}])
def test_invalid_read_arguments_are_rejected(tmp_path, paging):
    store, base, branch, reader = prepare_reader(tmp_path)
    with pytest.raises(ValueError):
        reader.read("read_context", {"context_id": base, **paging})
    store.close()


def test_read_failures_reach_arbiter_and_decision_budget_is_bounded(tmp_path):
    store, base, branch, reader = prepare_reader(tmp_path)
    model = FakeModel([ModelReply(tool_calls=[ToolCall("denied", "read_context", {"context_id": "unrelated"})]),
                       ModelReply(tool_calls=[ToolCall("again", "read_context", {"context_id": base})])])
    workbench = ContextWorkbench(store, Agent(model, ToolRegistry(), BatchRunner(1)))
    with pytest.raises(RuntimeError, match="decision budget"):
        asyncio.run(workbench.decide(base, [branch], max_steps=2))
    observation = json.loads(model.calls[-1][-1]["content"])
    assert observation["state"] == "FAILED" and observation["value"] is None
    assert "outside convergence scope" in observation["error"]
    assert store.decision(base, (store.branch(branch).head_id,)) is None
    store.close()


def test_node_read_never_expands_ancestors_or_reviews(tmp_path, monkeypatch):
    store, base, branch, reader = prepare_reader(tmp_path)
    head = store.branch(branch).head_id
    def forbidden(*args, **kwargs):
        raise AssertionError("read_context must not materialize a full history")
    monkeypatch.setattr(store, "history", forbidden)
    page = reader.read("read_context", {"context_id": head})
    assert "original evidence" not in page["text"]
    assert "a conflicting view" in page["text"]
    assert "review" not in page and "history" not in page
    assert page["parent"]
    store.close()
