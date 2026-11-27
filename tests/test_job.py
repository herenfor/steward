"""真正 SIGKILL 每种安全边界；计数文件证明副作用只执行一次。"""
import asyncio
import signal
import sys

import pytest

from agent.job import Job, RecoveryRequired
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.session import Session
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner, CommandSpec


COUNTER_CODE = "from pathlib import Path; import sys; p=Path(sys.argv[1]); p.write_text(str(int(p.read_text())+1) if p.exists() else '1')"


def tools_for(path):
    tools = ToolRegistry()
    tools.register(Tool("increment", "increment", lambda _: [sys.executable, "-c", COUNTER_CODE, str(path)]))
    return tools


CHILD = """import asyncio, os, signal, sys
from agent.job import Job
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent_runtime.batch import BatchRunner
class KillJob(Job):
    def save(self, phase, step, session, **kwargs):
        super().save(phase, step, session, **kwargs)
        if phase == sys.argv[3] and step == int(sys.argv[4]):
            os.kill(os.getpid(), signal.SIGKILL)
class KillTrace(Trace):
    def record(self, kind, **payload):
        event = super().record(kind, **payload)
        if sys.argv[3] == 'AFTER_TOOL' and kind == 'tool':
            os.kill(os.getpid(), signal.SIGKILL)
        return event
tools = ToolRegistry()
tools.register(Tool('increment', 'increment', lambda _: [sys.executable, '-c', sys.argv[5], sys.argv[2]]))
model = FakeModel([ModelReply(tool_calls=[ToolCall('c1', 'increment', {})]), ModelReply(text='done')])
with KillJob(sys.argv[1], 'run') as job:
    asyncio.run(Agent(model, tools, BatchRunner(1), job=job, trace=KillTrace()).run('count once'))
"""


def kill_at(tmp_path, phase, step):
    db, counter = tmp_path / "job.db", tmp_path / "counter"
    spec = CommandSpec("child", [sys.executable, "-c", CHILD, str(db), str(counter),
                                  phase, str(step), COUNTER_CODE], 5)
    report = asyncio.run(BatchRunner(1).run([spec]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    return db, counter


@pytest.mark.parametrize("phase,step", [("READY", 1), ("PREPARED", 1), ("READY", 2), ("DONE", 2)])
def test_resume_at_committed_boundaries_never_repeats_side_effect(tmp_path, phase, step):
    db, counter = kill_at(tmp_path, phase, step)
    replies = [ModelReply(text="done")]
    if phase == "READY" and step == 1:
        replies.insert(0, ModelReply(tool_calls=[ToolCall("c1", "increment", {})]))
    if phase == "DONE":
        replies = []
    model = FakeModel(replies)
    with Job(db, "run") as job:
        result = asyncio.run(Agent(model, tools_for(counter), BatchRunner(1), job=job).run("count once"))
        assert result.done
        assert job.read().phase == "DONE"
    assert counter.read_text() == "1"
    assert len(model.calls) == (2 if phase == "READY" and step == 1 else 0 if phase == "DONE" else 1)


@pytest.mark.parametrize("phase", ["EXECUTING", "AFTER_TOOL"])
def test_unknown_execution_is_never_automatically_replayed(tmp_path, phase):
    db, counter = kill_at(tmp_path, phase, 1)
    before = counter.read_text() if counter.exists() else None
    model = FakeModel([])
    with Job(db, "run") as job:
        with pytest.raises(RecoveryRequired, match="unknown outcome"):
            asyncio.run(Agent(model, tools_for(counter), BatchRunner(1), job=job).run("count once"))
    assert (counter.read_text() if counter.exists() else None) == before
    assert model.calls == []


def test_run_id_cannot_be_reused_for_a_different_task(tmp_path):
    with Job(tmp_path / "job.db", "run") as job:
        job.load(Session("original"))
        with pytest.raises(ValueError, match="different task"):
            job.load(Session("other"))


def test_step_limit_can_be_increased_without_replaying_prior_steps(tmp_path):
    counter = tmp_path / "counter"
    with Job(tmp_path / "job.db", "run") as job:
        model = FakeModel([ModelReply(tool_calls=[ToolCall("c1", "increment", {})])])
        result = asyncio.run(Agent(model, tools_for(counter), BatchRunner(1), job=job,
                                  max_steps=1).run("count once"))
        assert not result.done
        assert job.read().step == 2
        resumed = FakeModel([ModelReply(text="done")])
        result = asyncio.run(Agent(resumed, tools_for(counter), BatchRunner(1), job=job,
                                  max_steps=2).run("count once"))
        assert result.done and result.steps == 2
        assert resumed.calls[0][-1]["role"] == "tool"
    assert counter.read_text() == "1"


def test_lower_step_limit_preserves_completed_step_count(tmp_path):
    with Job(tmp_path / "job.db", "run") as job:
        job.save("READY", 6, Session("task"))
        model = FakeModel([])
        result = asyncio.run(Agent(model, tools_for(tmp_path / "counter"), BatchRunner(1),
                                  job=job, max_steps=2).run("task"))
        assert result.steps == 5 and not result.done
        assert not model.calls
