"""防止分支拷贝全部历史、污染共同基线、丢弃异议或中断后重复执行。"""
import sqlite3
import asyncio
import signal
import sys

import pytest

from agent.context import ContextStore
from agent.collaboration import ContextWorkbench
from agent.loop import Agent
from agent.model import FakeModel
from agent.tools import ToolRegistry
from agent_runtime.batch import BatchRunner, CommandSpec


def baseline(store, tmp_path, name="base"):
    workspace = tmp_path / name
    workspace.mkdir()
    (workspace / "part.py").write_text("value = 0\n")
    return store.create([{"role": "user", "content": "shared fact"}], workspace)


def test_forks_share_immutable_prefix_and_keep_changes_separate_after_reopen(tmp_path):
    db = tmp_path / "context.db"
    with ContextStore(db) as store:
        base = baseline(store, tmp_path)
        a = store.fork(base, "implement A", tmp_path / "a")
        b = store.fork(base, "implement B", tmp_path / "b")
        assert store.node(store.branch(a).head_id)["messages"] == []
        assert store.node(store.branch(a).head_id)["parent"] == base
        store.start(a)
        head = store.append(a, [{"role": "assistant", "content": "A evidence"}])
        store.finish(a, "COMPLETE")
        (store.branch(a).workspace / "part.py").write_text("value = 1\n")
    with ContextStore(db) as store:
        assert store.history(head)[-1]["content"] == "A evidence"
        assert store.history(store.branch(b).head_id) == store.history(base)
        assert (store.branch(b).workspace / "part.py").read_text() == "value = 0\n"
        assert (tmp_path / "base" / "part.py").read_text() == "value = 0\n"
        # 共同消息只有一份；分支通过节点引用继承。
        rows = store.db.execute("SELECT messages FROM context_nodes").fetchall()
        assert sum("shared fact" in value for (value,) in rows) == 1
        with pytest.raises(ValueError):
            store.append(a, [])
        with pytest.raises(ValueError):
            store.start(a)


def test_convergence_keeps_sources_and_single_decision_without_review_copy(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        base = baseline(store, tmp_path)
        a = store.fork(base, "A", tmp_path / "a")
        b = store.fork(base, "B", tmp_path / "b")
        sources = tuple(store.branch(x).head_id for x in (a, b))
        decision = {"action": "continue", "reason": "choose A, preserve disagreement B"}
        merged = store.converge(base, sources, decision)
        assert store.node(merged)["sources"] == list(sources)
        assert "review" not in store.node(merged)
        assert store.db.execute("SELECT name FROM sqlite_master WHERE name='context_reviews'").fetchall() == []
        assert len(store.history(merged)) == 2
        assert store.decision(base, tuple(reversed(sources))) == merged
        before = store.db.execute("SELECT count(*) FROM context_nodes").fetchone()[0]
        with pytest.raises(sqlite3.IntegrityError):
            store.converge(base, sources, {"action": "replace"})
        assert store.db.execute("SELECT count(*) FROM context_nodes").fetchone()[0] == before
        next_context = store.advance(merged, [{"role": "user", "content": "human clarification"}])
        assert store.node(next_context)["parent"] == merged
        assert store.history(next_context)[-1]["content"] == "human clarification"


def test_fork_rejects_overlapping_directories_and_invalid_baselines(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        base = baseline(store, tmp_path)
        with pytest.raises(ValueError):
            store.fork(base, "task", tmp_path / "base" / "nested")
        a = store.fork(base, "task", tmp_path / "a")
        with pytest.raises(ValueError):
            store.fork(base, "task", tmp_path / "a" / "nested")
        store.start(a)
        with pytest.raises(ValueError, match="running or unknown"):
            store.fork(store.branch(a).head_id, "task", tmp_path / "c")


def test_running_branch_survives_reopen_and_cannot_be_replayed(tmp_path):
    path = tmp_path / "context.db"
    with ContextStore(path) as store:
        base = baseline(store, tmp_path)
        branch = store.fork(base, "task", tmp_path / "a")
        store.start(branch)
        store.append(branch, [{"role": "assistant", "content": "execution was requested"}])
    with ContextStore(path) as store:
        assert store.branch(branch).state == "RUNNING"
        with pytest.raises(ValueError, match="never replayed"):
            store.start(branch)
        with pytest.raises(KeyError):
            store.node("missing")


def test_sigkill_after_implementation_preserves_raw_context_without_replaying_side_effect(tmp_path):
    code = """import asyncio, os, signal, sys
from pathlib import Path
from agent.context import ContextStore
from agent.collaboration import ContextWorkbench
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner
root = Path(sys.argv[1]); (root / 'base').mkdir()
store = ContextStore(root / 'crashed.db')
base = store.create([{'role':'user', 'content':'implement once'}], root / 'base')
branch = store.fork(base, 'write counter once', root / 'branch')
tools = ToolRegistry()
tools.register(Tool('implement', 'implement', lambda _: [sys.executable, '-c',
    "from pathlib import Path; p=Path('counter'); p.write_text(str(int(p.read_text())+1) if p.exists() else '1')"]))
class KillAfterTool(FakeModel):
    async def complete(self, messages):
        if self.calls:
            os.kill(os.getpid(), signal.SIGKILL)
        return await super().complete(messages)
model = KillAfterTool([ModelReply(tool_calls=[ToolCall('c1', 'implement', {})])])
asyncio.run(ContextWorkbench(store, Agent(model, tools, BatchRunner(1))).implement([branch]))
"""
    spec = CommandSpec("child", [sys.executable, "-c", code, str(tmp_path)], 5)
    report = asyncio.run(BatchRunner(1).run([spec]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with ContextStore(tmp_path / "crashed.db") as store:
        branch_id = store.db.execute("SELECT id FROM context_branches").fetchone()[0]
        branch = store.branch(branch_id)
        assert branch.state == "RUNNING"
        assert any(m["role"] == "tool" for m in store.history(branch.head_id))
        executor = Agent(FakeModel([]), ToolRegistry(), BatchRunner(1))
        with pytest.raises(ValueError, match="not replaying"):
            asyncio.run(ContextWorkbench(store, executor).implement([branch_id]))
        assert executor.model.calls == []
        assert (tmp_path / "branch" / "counter").read_text() == "1"


def test_legacy_review_rows_are_preserved_but_never_loaded_or_copied(tmp_path):
    path = tmp_path / "context.db"
    with ContextStore(path) as store:
        base = baseline(store, tmp_path)
        store.db.execute("CREATE TABLE context_reviews (context TEXT PRIMARY KEY, messages TEXT NOT NULL)")
        store.db.execute("INSERT INTO context_reviews VALUES (?, ?)", (base, "legacy review snapshot"))
        store.db.commit()
    with ContextStore(path) as store:
        assert "review" not in store.node(base)
        merged = store.converge(base, (base,), {"action": "continue", "reason": "keep source reference"})
        assert "legacy review snapshot" not in str(store.history(merged))
        assert store.db.execute("SELECT * FROM context_reviews").fetchall() == [(base, "legacy review snapshot")]
