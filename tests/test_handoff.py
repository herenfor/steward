"""Cross-view task continuation preserves work, evidence, budgets and exclusive execution ownership."""
import asyncio
import hashlib
import json
import signal
import sys

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner, CommandSpec


def call(name, arguments=None):
    return ModelReply(tool_calls=[ToolCall("call", name, arguments or {})])


def setup(tmp_path, *, max_steps=8):
    store = ContextStore(tmp_path / "contexts.db")
    (tmp_path / "evidence").mkdir()
    goal = store.create([{"role": "user", "content": "Implement both parts; do not rewrite finished part A."}],
                        tmp_path / "evidence")
    hidden = store.create([{"role": "user", "content": "unattached candidate"}], tmp_path / "evidence")
    root = store.compose("Complete the implementation and independently check both parts.", tmp_path / "first",
                         sources={"contract": goal, "hidden": hidden}, entries=("contract",), tools=("part_a",))
    registry = tools()
    first = asyncio.run(Agent(FakeModel([call("part_a")]), registry, BatchRunner(1),
                              max_steps=max_steps, max_retries=1).step(store, root))
    state = ContinuationState(goals=(ContextSelection(goal),), constraints=(ContextSelection(goal),),
                              progress=(ContextSelection(first.context_id),), pending=(ContextSelection(goal),))
    return store, root, goal, hidden, first, state


def tools():
    registry = ToolRegistry()
    registry.register(Tool("part_a", "implement A exactly once", lambda _: [sys.executable, "-c",
        "from pathlib import Path; p=Path('writes'); p.write_text(str(int(p.read_text())+1) if p.exists() else '1'); "
        "Path('part_a.py').write_text('def a(): return 17\\n')"]))
    registry.register(Tool("part_b", "implement B using A", lambda _: [sys.executable, "-c",
        "from pathlib import Path; Path('part_b.py').write_text('from part_a import a\\ndef b(): return a()*2\\n')"]))
    registry.register(Tool("check", "independent acceptance", lambda _: [sys.executable, "-c",
        "from part_b import b; from pathlib import Path; assert b()==34; assert Path('writes').read_text()=='1'" ]))
    return registry


def test_transfer_reopen_continue_without_repeating_work_or_inheriting_unused_grants(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    source_cursor = store.branch_at(first.context_id).branch_id
    original = store.node(first.context_id)
    workbench = ContextWorkbench(store, Agent(FakeModel([]), tools(), BatchRunner(1)))
    head = workbench.handoff(first.context_id, tmp_path / "second", state=state, tools=("part_b", "check"))
    second_root = store.view(head).context_id
    target_cursor = store.view(head).execution_id
    record = store.handoff_record(second_root)
    assert record["source_context_id"] == first.context_id
    assert record["verification_status"] == "evidence_only"
    assert record["state"]["verification"] == []
    artifact = next(a for a in record["artifacts"] if a["path"] == "part_a.py")
    assert artifact["sha256"] == hashlib.sha256((tmp_path / "first/part_a.py").read_bytes()).hexdigest()
    assert store.branch(source_cursor).state == "TRANSFERRED"
    assert store.execution(source_cursor)["phase"] == "TRANSFERRED"
    assert store.execution(target_cursor)["next_step"] == 2
    assert store.execution(target_cursor)["max_steps"] == 8
    assert store.execution(target_cursor)["max_retries"] == 1
    assert store.view(head).catalog == {"predecessor": first.context_id}
    assert store.view(head).tools == ("part_b", "check")
    with pytest.raises(ContextNotReady):
        asyncio.run(workbench.step(first.context_id))
    store.close()
    with ContextStore(tmp_path / "contexts.db") as store:
        model = FakeModel([call("part_b"), call("check"), ModelReply(text="checked")])
        executor = Agent(model, tools(), BatchRunner(1), max_steps=99, max_retries=99)
        second = asyncio.run(executor.step(store, head))
        done = asyncio.run(executor.step(store, asyncio.run(executor.step(store, second.context_id)).context_id))
        assert done.done and done.steps == 4
        assert all(r.result.returncode == 0 for r in executor.runner.records.values())
        assert len(model.calls[0]) == 3  # shared rules, metadata and original task, no predecessor tool frames
        reference = json.loads(model.calls[0][1]["content"])
        assert reference["handoff"]["state"]["goals"][0]["context_id"] == goal
        assert reference["workspace_read_selector"] == {"branch_id": "current"}
        assert "unattached candidate" not in json.dumps(model.calls[0])
        assert "Implement both parts" not in json.dumps(model.calls[0])
        assert store.node(first.context_id) == original
        assert (tmp_path / "first/writes").read_text() == (tmp_path / "second/writes").read_text() == "1"
        assert not (tmp_path / "first/part_b.py").exists()
        assert store.handoff(first.context_id, tmp_path / "second", state=state,
                             tools=("part_b", "check")) == done.context_id
        assert store.execution(target_cursor)["next_step"] == 5
        with pytest.raises(ValueError, match="different configuration"):
            store.handoff(first.context_id, tmp_path / "elsewhere", state=state, tools=("part_b", "check"))


def test_repeated_handoffs_keep_original_provenance_and_separate_artifact_versions(tmp_path):
    with setup(tmp_path)[0] as store:
        first = store.db.execute("SELECT head FROM context_branches").fetchone()[0]
        goal = store.view(first).catalog["contract"]
        state = ContinuationState(goals=(ContextSelection(goal),), progress=(ContextSelection(first),))
        second = store.handoff(first, tmp_path / "second", state=state, tools=("part_b", "check"))
        second = asyncio.run(Agent(FakeModel([call("part_b")]), tools(), BatchRunner(1)).step(store, second))
        third = store.handoff(second.context_id, tmp_path / "third", state=state, tools=("check",))
        model = FakeModel([call("read_context", {"context_id": goal}), call("read_handoff", {"limit": 1}),
                           call("check"), ModelReply(text="done")])
        executor = Agent(model, tools(), BatchRunner(1))
        for _ in range(4):
            result = asyncio.run(executor.step(store, third))
            third = result.context_id
        assert result.done and result.steps == 6
        assert "do not rewrite finished part A" in model.calls[1][-1]["content"]
        page = json.loads(model.calls[2][-1]["content"])["value"]
        assert page["total"] == 3 and page["next_offset"] == 1
        assert page["workspace_read_selector"] == {"branch_id": "current"}
        assert len(page["artifacts"]) == 1
        assert store.db.execute("SELECT COUNT(*) FROM context_handoffs").fetchone()[0] == 2
        assert not (tmp_path / "first/part_b.py").exists()
        assert (tmp_path / "third/part_b.py").read_bytes() == (tmp_path / "second/part_b.py").read_bytes()


@pytest.mark.parametrize("boundary", ["pending", "active", "unknown", "complete", "incomplete", "stale"])
def test_reject_unsafe_or_stale_boundary_without_touching_workspaces(tmp_path, boundary):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        cursor = store.branch_at(first.context_id).branch_id
        head = first.context_id
        if boundary == "pending":
            head = store.compose("not started", tmp_path / "pending")
        elif boundary == "active":
            store.claim_step(head, 8, 1)
        elif boundary in {"unknown", "complete", "incomplete"}:
            store.finish(cursor, boundary.upper())
        else:
            head = root
        before = store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0]
        with pytest.raises(ContextNotReady):
            store.handoff(head, tmp_path / "target", state=state)
        assert not (tmp_path / "target").exists()
        assert store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0] == before
        assert (tmp_path / "first/writes").read_text() == "1"


@pytest.mark.parametrize("reference", ["unattached", "unknown", "empty", "past_end"])
def test_continuation_references_must_be_real_source_evidence(tmp_path, reference):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        ref = {"unattached": ContextSelection(hidden), "unknown": ContextSelection("missing"),
               "empty": ContextSelection(root), "past_end": ContextSelection(goal, offset=9999)}[reference]
        bad = ContinuationState(goals=(ref,))
        with pytest.raises((ValueError, PermissionError)):
            store.handoff(first.context_id, tmp_path / "target", state=bad)
        assert not (tmp_path / "target").exists()
        assert store.branch_at(first.context_id).state == "RUNNING"


def test_handoff_preserves_failed_tool_retry_budget(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        model = FakeModel([call("not_selected")])
        failed = asyncio.run(Agent(model, tools(), BatchRunner(1)).step(store, first.context_id))
        cursor = store.branch_at(failed.context_id).branch_id
        failures = store.execution(cursor)["failures"]
        assert len(failures) == 1 and list(failures.values()) == [1]
        head = store.handoff(failed.context_id, tmp_path / "target", state=state)
        assert store.execution(store.view(head).execution_id)["failures"] == failures


@pytest.mark.parametrize("failure", ["copy", "changed", "database"])
def test_failed_preparation_rolls_back_both_cursors_and_only_removes_its_own_directory(tmp_path, monkeypatch, failure):
    import agent.handoff as handoff
    import agent.artifacts as artifacts
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        before = store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0]
        if failure == "copy":
            def fail(source, target):
                (target / "partial").write_text("partial copy")
                raise OSError("disk unavailable")
            monkeypatch.setattr(handoff, "copy_verified", fail)
        elif failure == "changed":
            original = artifacts.shutil.copytree
            def changed(source, target, **kwargs):
                original(source, target, **kwargs)
                (source / "writes").write_text("external edit")
            monkeypatch.setattr(artifacts.shutil, "copytree", changed)
        else:
            store.db.execute("CREATE TRIGGER reject_handoff BEFORE INSERT ON context_handoffs "
                             "BEGIN SELECT RAISE(ABORT, 'storage rejected'); END")
        with pytest.raises(Exception):
            store.handoff(first.context_id, tmp_path / "target", state=state)
        assert not (tmp_path / "target").exists()
        cursor = store.branch_at(first.context_id)
        assert cursor.state == "RUNNING" and store.execution(cursor.branch_id)["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM context_nodes").fetchone()[0] == before
        assert store.db.execute("SELECT COUNT(*) FROM context_handoffs").fetchone()[0] == 0


@pytest.mark.parametrize("obstacle", ["existing", "overlap", "symlink"])
def test_handoff_does_not_overwrite_directories_or_follow_links(tmp_path, obstacle):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        target = tmp_path / "target"
        if obstacle == "existing":
            target.mkdir()
            (target / "keep").write_text("keep")
        elif obstacle == "overlap":
            target = tmp_path / "first/child"
        else:
            (tmp_path / "first/link").symlink_to(tmp_path / "evidence", target_is_directory=True)
        with pytest.raises((ValueError, PermissionError, FileExistsError)):
            store.handoff(first.context_id, target, state=state)
        assert store.branch_at(first.context_id).state == "RUNNING"
        assert not target.exists() if obstacle != "existing" else (target / "keep").read_text() == "keep"


def test_snapshot_survives_external_source_changes_and_preserves_binary_modes(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        artifact = tmp_path / "first/run.bin"
        artifact.write_bytes(b"\x00\xff" * 100)
        artifact.chmod(0o755)
        (tmp_path / "first/.venv").mkdir()
        (tmp_path / "first/.venv/not-carried").touch()
        head = store.handoff(first.context_id, tmp_path / "target", state=state)
        artifact.write_bytes(b"external edit")
        assert (tmp_path / "target/run.bin").read_bytes() == b"\x00\xff" * 100
        assert (tmp_path / "target/run.bin").stat().st_mode & 0o777 == 0o755
        assert not (tmp_path / "target/.venv").exists()
        record = store.handoff_record(store.view(head).context_id)
        captured = next(row for row in record["artifacts"] if row["path"] == "run.bin")
        assert captured["sha256"] == hashlib.sha256(b"\x00\xff" * 100).hexdigest()


def test_bad_handoff_read_is_failed_tool_feedback_and_can_be_corrected(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        head = store.handoff(first.context_id, tmp_path / "target", state=state)
        model = FakeModel([call("read_handoff", {"limit": True}), call("read_handoff", {}), ModelReply(text="done")])
        executor = Agent(model, tools(), BatchRunner(1))
        for _ in range(3):
            result = asyncio.run(executor.step(store, head))
            head = result.context_id
        assert result.done
        assert json.loads(model.calls[1][-1]["content"])["state"] == "FAILED"
        assert json.loads(model.calls[2][-1]["content"])["state"] == "SUCCEEDED"


def test_explicit_new_sources_can_change_view_without_implicitly_granting_old_candidates(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        head = store.handoff(first.context_id, tmp_path / "target", state=state,
            sources={"extra": hidden}, entries=("extra",), inputs=(ContextSelection(hidden),))
        model = FakeModel([call("read_context", {"context_id": hidden}), ModelReply(text="done")])
        executor = Agent(model, tools(), BatchRunner(1))
        result = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, result.context_id))
        assert "unattached candidate" in json.dumps(model.calls[0])
        assert json.loads(model.calls[1][-1]["content"])["state"] == "SUCCEEDED"


def test_sigkill_during_copy_never_commits_half_a_transfer_or_removes_orphan(tmp_path):
    store, root, goal, hidden, first, state = setup(tmp_path)
    store.close()
    code = """import os, signal, sys
from pathlib import Path
from agent.context import ContextStore
from agent.handoff import ContinuationState
from agent.views import ContextSelection
import agent.handoff as h
original = h.copy_verified
def killed(source, target):
    original(source, target)
    os.kill(os.getpid(), signal.SIGKILL)
h.copy_verified = killed
with ContextStore(sys.argv[1]) as store:
    store.handoff(sys.argv[2], Path(sys.argv[3]), state=ContinuationState(goals=(ContextSelection(sys.argv[4]),)))
"""
    runner = BatchRunner(1)
    report = asyncio.run(runner.run([CommandSpec("kill", [sys.executable, "-c", code,
        str(tmp_path / "contexts.db"), first.context_id, str(tmp_path / "target"), goal], 3)]))
    assert report.records[0].result.returncode == -signal.SIGKILL
    with ContextStore(tmp_path / "contexts.db") as store:
        cursor = store.branch_at(first.context_id)
        assert cursor.state == "RUNNING" and store.execution(cursor.branch_id)["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM context_handoffs").fetchone()[0] == 0
        assert (tmp_path / "target/writes").read_text() == "1"
        with pytest.raises(FileExistsError):
            store.handoff(first.context_id, tmp_path / "target", state=state)
        assert (tmp_path / "target/writes").read_text() == "1"
        model = FakeModel([ModelReply(text="still resumable at old boundary")])
        assert asyncio.run(Agent(model, tools(), BatchRunner(1)).step(store, first.context_id)).done


def test_four_stage_example_is_offline_and_accepts_real_artifacts_after_three_transfers(tmp_path, monkeypatch):
    from examples import demo_handoff_real as example
    modules = [
        "from decimal import Decimal\ndef parse(text):\n return [(s.strip(), int(q), Decimal(p)) "
        "for line in text.splitlines() if line.strip() for s,q,p in [line.split(',')]]\n",
        "from decimal import Decimal, ROUND_HALF_UP\ndef calculate(rows, discount):\n "
        "return [(s,(q*p*(1-discount)).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)) for s,q,p in rows]\n",
        "from decimal import Decimal\ndef render(amounts):\n return '\\n'.join([f'{s}: {a:.2f} CNY' "
        "for s,a in amounts]+[f'TOTAL: {sum((a for s,a in amounts),Decimal(0)):.2f} CNY'])\n",
        "from parser import parse\nfrom pricing import calculate\nfrom render import render\n"
        "def invoice(text, discount): return render(calculate(parse(text), discount))\n",
    ]
    replies = iter(reply for name, content in zip(example.FILES, modules) for reply in
                   [call("write_module", {"path": name, "content": content}), call("check_stage")])
    monkeypatch.setattr(example, "model", lambda: FakeModel([next(replies)]))
    asyncio.run(example.demo(tmp_path))
    result = json.loads((tmp_path / "workflow.json").read_text())
    assert result["accepted"] and result["handoffs"] == 3 and result["write_calls"] == 4
    assert [stage["turns_to_first_write"] for stage in result["stages"]] == [1, 1, 1, 1]
    assert result["observations"]["acceptance_results"][0]["passed"]
    assert not (tmp_path / "view0/pricing.py").exists()
    assert (tmp_path / "view0/parser.py").read_bytes() == (tmp_path / "view3/parser.py").read_bytes()


def test_view_file_tool_explains_workspace_selector_without_changing_decision_tools(tmp_path):
    from agent.context_tools import DECISION_TOOLS
    from agent.view_tools import ViewTools
    store, root, goal, hidden, first, state = setup(tmp_path)
    with store:
        registry = ViewTools(tools(), store, store.view(first.context_id))
        definitions = {definition["function"]["name"]: definition["function"] for definition in registry.definitions()}
        assert "read_handoff" not in definitions
        schema = definitions["read_file"]["parameters"]
        assert schema["oneOf"] == [
            {"required": ["branch_id"], "not": {"required": ["context_id"]}},
            {"required": ["context_id"], "not": {"required": ["branch_id"]}}]
        assert "branch_id='current'" in definitions["read_file"]["description"]
        assert "oneOf" not in DECISION_TOOLS[1]["function"]["parameters"]
        model = FakeModel([call("read_file", {"branch_id": "current", "path": "part_a.py"}), ModelReply(text="done")])
        executor = Agent(model, tools(), BatchRunner(1))
        result = asyncio.run(executor.step(store, first.context_id))
        asyncio.run(executor.step(store, result.context_id))
        assert "def a(): return 17" in model.calls[1][-1]["content"]
