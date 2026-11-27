import asyncio
import sys

from agent.cli import main
from agent.cli import render_timeline
from agent.trace import Event, SQLiteTrace
from agent_runtime.batch import BatchRunner, CommandSpec


def test_trace_command_shows_order_duration_outcome_and_cleanup(tmp_path):
    path = tmp_path / "events.db"
    with SQLiteTrace(path, "run-a") as trace:
        trace.record("model", step=1, elapsed=0.25, tool_calls=["echo"])
        trace.record("tool_started", step=1, task_ids=["ok", "bad"])
        trace.record("tool", step=1, results=[
            {"task_id": "ok", "elapsed": 0.01, "state": "SUCCEEDED", "cleanup": "INCOMPLETE", "returncode": 0},
            {"task_id": "bad", "elapsed": 0.02, "state": "FAILED", "cleanup": "DONE", "returncode": 3},
        ])
        trace.record("result", step=2, done=True)
    with SQLiteTrace(path, "other-run") as trace:
        trace.record("model", text="must not appear")
    spec = CommandSpec("cli", [sys.executable, "-m", "agent.cli", "trace", "run-a", "--db", str(path)], 5)
    report = asyncio.run(BatchRunner(1).run([spec]))
    assert report.records[0].result.returncode == 0
    output = report.records[0].result.stdout.decode()
    assert output.index("#1 model") < output.index("#2 tool_started") < output.index("#3 tool")
    assert "elapsed=0.250s" in output
    assert "elapsed=0.010s state=SUCCEEDED cleanup=INCOMPLETE returncode=0" in output
    assert "elapsed=0.020s state=FAILED cleanup=DONE returncode=3" in output
    assert '"done": true' in output
    assert "must not appear" not in output


def test_missing_database_is_not_created(tmp_path, capsys):
    path = tmp_path / "missing.db"
    assert main(["trace", "run", "--db", str(path)]) == 2
    assert "Cannot read trace" in capsys.readouterr().err
    assert not path.exists()


def test_unknown_run_id_returns_failure_without_writing_events(tmp_path, capsys):
    path = tmp_path / "events.db"
    with SQLiteTrace(path, "existing") as trace:
        trace.record("model", text="original")
    assert main(["trace", "missing", "--db", str(path)]) == 1
    assert "No events" in capsys.readouterr().err
    with SQLiteTrace(path, "existing") as trace:
        assert len(trace.events) == 1


def test_incomplete_timeline_explicitly_reports_unknown_outcome():
    output = render_timeline([Event(1, "tool_started", {"step": 1, "task_ids": ["pending"]}, 1)])
    assert "task=pending state=UNKNOWN cleanup=UNKNOWN" in output
