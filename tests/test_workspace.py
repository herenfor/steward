import asyncio
import sys

from agent.workspace import WorkspaceTools, workspace_diff
from agent.tools import Tool, ToolRegistry
from agent_runtime.batch import BatchRunner


def test_workspace_view_preserves_failure_exit_code_and_runtime_cleanup(tmp_path):
    tools = ToolRegistry()
    tools.register(Tool("fail", "write then fail", lambda _: [sys.executable, "-c",
                        "from pathlib import Path; Path('local').write_text('side effect'); raise SystemExit(7)"]))
    view = WorkspaceTools(tools, tmp_path)
    assert view.names() == tools.names()
    assert view.definitions() == tools.definitions()
    rec = asyncio.run(BatchRunner(1).run([view.build("fail", {}, "task")])).records[0]
    assert rec.result.returncode == 7
    assert rec.state.value == "FAILED" and rec.cleanup.value == "DONE"
    assert (tmp_path / "local").read_text() == "side effect"


def test_diff_handles_added_deleted_binary_and_symlink_without_reading_target(tmp_path):
    base, branch = tmp_path / "base", tmp_path / "branch"
    base.mkdir()
    branch.mkdir()
    (base / "deleted").write_text("old\n")
    (branch / "added").write_text("new\n")
    (branch / "empty").touch()
    (branch / "binary").write_bytes(b"\0data")
    outside = tmp_path / "outside"
    outside.write_text("secret target content")
    (branch / "link").symlink_to(outside)
    (branch / "__pycache__").mkdir()
    (branch / "__pycache__" / "ignored").write_text("ignored cache")
    diff = workspace_diff(base, branch)
    assert "file: deleted (deleted)" in diff and "file: added (added)" in diff
    assert "file: empty (added)" in diff
    assert "binary content differs" in diff
    assert "symlink:" in diff
    assert "secret target content" not in diff and "ignored cache" not in diff
