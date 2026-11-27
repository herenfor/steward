"""防止事件只写在内存、延迟提交、重启重复 seq 或串到另一个 run。"""
import asyncio
import signal
import sqlite3
import sys

import pytest

from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner, CommandSpec


def test_each_event_is_committed_and_reopened_in_order(tmp_path):
    path = tmp_path / "trace.db"
    with SQLiteTrace(path, "run-a") as trace:
        first = trace.record("model", step=1, text="你好", tool_calls=["echo"])
        with sqlite3.connect(path) as reader:
            assert reader.execute("SELECT seq FROM events").fetchall() == [(1,)]
        second = trace.record("tool", step=1, returncode=0)
    with SQLiteTrace(path, "run-b") as other:
        assert other.events == []
        assert other.record("model", text="another run").seq == 1
    with SQLiteTrace(path, "run-a") as restored:
        assert restored.events == [first, second]
        assert restored.of_kind("model") == [first]
        assert restored.record("model", step=2).seq == 3


def test_sigkill_does_not_lose_committed_events_and_sequence_resumes(tmp_path):
    path = tmp_path / "killed.db"
    code = """import os, signal, sys
from agent.trace import SQLiteTrace
trace = SQLiteTrace(sys.argv[1], 'interrupted')
trace.record('model', step=1, text='before kill')
trace.record('tool', step=1, returncode=0)
os.kill(os.getpid(), signal.SIGKILL)
"""
    runner = BatchRunner(max_concurrency=1)
    report = asyncio.run(runner.run([CommandSpec("writer", [sys.executable, "-c", code, str(path)], 5)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with SQLiteTrace(path, "interrupted") as restored:
        assert [(e.seq, e.kind) for e in restored.events] == [(1, "model"), (2, "tool")]
        assert restored.events[0].payload["text"] == "before kill"
        assert restored.record("model", step=2).seq == 3


def test_failed_event_write_does_not_advance_memory_or_sequence(tmp_path):
    with SQLiteTrace(tmp_path / "trace.db", "run") as trace:
        with pytest.raises(TypeError):
            trace.record("bad", value=object())
        assert trace.events == []
        assert trace.record("valid").seq == 1


def test_empty_run_id_is_rejected(tmp_path):
    with pytest.raises(ValueError):
        SQLiteTrace(tmp_path / "trace.db", " ")


def test_stale_writer_cannot_overwrite_event_or_append_uncommitted_memory(tmp_path):
    path = tmp_path / "trace.db"
    with SQLiteTrace(path, "run") as first, SQLiteTrace(path, "run") as stale:
        first.record("model", text="original")
        with pytest.raises(sqlite3.IntegrityError):
            stale.record("model", text="overwrite")
        assert stale.events == []
    with SQLiteTrace(path, "run") as restored:
        assert restored.events[0].payload["text"] == "original"
        assert restored.record("tool").seq == 2
