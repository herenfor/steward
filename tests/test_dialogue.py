"""Human intent can redirect one task, pause another, and leave independent execution moving."""
import asyncio
import json
import signal
import sys

import pytest

from agent.context import ContextNotReady, ContextStore
from agent.dialogue_store import Dialogue, StaleIntent
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ModelResponseError, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.trace import Trace
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner, CommandSpec


PREPARE = """from pathlib import Path
Path('base.txt').write_text('100')
assert not Path('writes').exists()
Path('writes').write_text('1')
Path('result.txt').write_text('110.00')
assert Path('result.txt').read_text() == '110.00'
Path('old-check.txt').write_text('verified 110.00 at old requirement')
print('old check passed: 110.00')
"""
WRITE = """from pathlib import Path
from decimal import Decimal as D
import sys
base = D(Path('base.txt').read_text())
Path('result.txt').write_text(format(base*(1+D(sys.argv[1])), '.2f'))
"""
CHECK = """from pathlib import Path
assert Path('result.txt').read_text() == '105.00'
assert Path('writes').read_text() == '1'
print('new independent acceptance: 105.00')
"""


def registry():
    tools = ToolRegistry()
    tools.register(Tool("prepare", "prepare once", lambda _: [sys.executable, "-c", PREPARE]))
    tools.register(Tool("write_result", "write revised total", lambda a: [sys.executable, "-c", WRITE, str(a["rate"])]))
    tools.register(Tool("verify", "verify new requirement", lambda _: [sys.executable, "-c", CHECK]))
    return tools


def call(name, arguments=None):
    return ModelReply(tool_calls=[ToolCall("call", name, arguments or {})])


def setup(tmp_path, count=4):
    store = ContextStore(tmp_path / "contexts.db")
    (tmp_path / "evidence").mkdir()
    goal = store.create([{"role": "user", "content": "Prepare subtotal 100, then use tax 10%. Preserve the prepared base."}],
                        tmp_path / "evidence")
    heads = {}
    for name in ("invoice", "copy", "audit", "independent")[:count]:
        head = store.compose("Use tax 10%; prepare subtotal exactly once, then complete the task.", tmp_path / name,
            sources={"contract": goal}, entries=("contract",), inputs=(ContextSelection(goal),),
            tools=("prepare", "write_result", "verify"))
        result = asyncio.run(Agent(FakeModel([call("prepare")]), registry(), BatchRunner(1), max_steps=12).step(store, head))
        heads[name] = result.context_id
    (tmp_path / "conversation").mkdir()
    dialogue = Dialogue.create(store, "main", tmp_path / "conversation", tasks=heads, sources={"contract": goal})
    return store, dialogue, heads, goal


def action(name, head, kind, *, assignment=None, contexts=(), tools=()):
    return {"task": name, "expected_head": head, "action": kind, "reason": "follow the user's updated direction",
            "assignment": assignment, "context_ids": list(contexts), "tools": list(tools)}


def proposal(*actions, text="发票改用 5%，副本等你确认，审计继续。"):
    return call("submit_plan", {"reply": text, "actions": list(actions)})


def test_dialogue_redirects_waits_and_continues_with_original_intent_and_no_concrete_work(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path)
    with store:
        intent = dialogue.receive("税率改成5%，保留已准备的基数。副本等我确认；审计照常继续。")
        trace = Trace()
        model = FakeModel([call("write_result", {"rate": .99}), call("read_file", {"branch_id": "invoice", "path": "base.txt"}),
            proposal(action("invoice", heads["invoice"], "recompose", assignment="Use the prepared base; tax is now 5%. "
                "Preserve writes=1, write the new total, then verify. Old 10% requirements and checks are historical.",
                contexts=(goal,), tools=("write_result", "verify")), action("copy", heads["copy"], "wait"),
                action("audit", heads["audit"], "continue"))])
        plan = asyncio.run(dialogue.propose(model, BatchRunner(2), trace=trace))
        assert "coordination_protocol_error" in model.calls[1][-1]["content"]
        assert "100" in model.calls[2][-1]["content"]
        assert len(trace.of_kind("dialogue_protocol_error")) == 1
        assert (tmp_path / "invoice/result.txt").read_text() == "110.00"
        assert not (tmp_path / "new-invoice").exists()
        independent = asyncio.run(Agent(FakeModel([ModelReply(text="unrelated work completed")]), registry(),
                                       BatchRunner(1)).step(store, heads["independent"]))
        assert independent.done
        result = dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new-invoice"})
        assert result["changes"]["copy"]["phase"] == "WAITING"
        assert store.node(intent)["messages"][0]["content"].startswith("税率改成5%")
        assert store.node(intent)["parent"] is None
        assert store.branch_at(heads["invoice"]).state == "TRANSFERRED"
        with pytest.raises(ContextNotReady):
            asyncio.run(Agent(FakeModel([]), registry(), BatchRunner(1)).step(store, result["changes"]["copy"]["context_id"]))
        cursor = result["changes"]["invoice"]["execution_id"]
        assert store.execution(cursor)["next_step"] == 2
        assert store.execution(cursor)["max_steps"] == 12
        assert store.execution(cursor)["max_retries"] == 2
        assert store.handoff_record(result["changes"]["invoice"]["view_context_id"])["verification_status"] == "evidence_only"
        assert dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new-invoice"}) == result
    with ContextStore(tmp_path / "contexts.db") as store:
        dialogue = Dialogue(store, "main")
        cached_model = FakeModel([])
        assert asyncio.run(dialogue.propose(cached_model, BatchRunner(1)))["id"] == plan["id"]
        assert not cached_model.calls
        head = result["changes"]["invoice"]["context_id"]
        worker = FakeModel([call("write_result", {"rate": .05}), call("verify"), ModelReply(text="new acceptance passed")])
        executor = Agent(worker, registry(), BatchRunner(1), max_steps=99)
        for _ in range(3):
            finished = asyncio.run(executor.step(store, head))
            head = finished.context_id
        assert finished.done and finished.steps == 4
        assert all(rec.result.returncode == 0 for rec in executor.runner.records.values())
        assert (tmp_path / "new-invoice/result.txt").read_text() == "105.00"
        assert (tmp_path / "invoice/result.txt").read_text() == "110.00"
        assert (tmp_path / "new-invoice/writes").read_text() == "1"
        reference = next(json.loads(message["content"]) for message in worker.calls[0]
                         if message["role"] == "system" and message["content"].startswith('{'))
        assert reference["intent_update"]["original_user_context_id"] == intent
        assert not any(message["role"] in {"assistant", "tool"} for message in worker.calls[0])
        assert "5%" in worker.calls[0][-1]["content"]
        assert store.branch_at(independent.context_id).state == "COMPLETE"
        assert store.branch_at(independent.context_id).workspace == tmp_path / "independent"


def test_waited_task_can_resume_on_later_user_reply_without_budget_reset(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        first_intent = dialogue.receive("先等我确认税率。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", heads["invoice"], "wait"),
            text="好的，发票等待你确认税率。")]), BatchRunner(1)))
        waiting = dialogue.apply(plan["id"])["changes"]["invoice"]["context_id"]
        budget = store.execution(store.branch_at(waiting).branch_id)
        dialogue.receive("确认5%，继续吧。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", waiting, "continue"),
            text="收到，按5%继续。")]), BatchRunner(1)))
        head = dialogue.apply(plan["id"])["changes"]["invoice"]["context_id"]
        assert store.execution(store.branch_at(head).branch_id) == budget | {"phase": "READY"}
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_waits").fetchone()[0] == 0
        model = FakeModel([call("write_result", {"rate": .05}), call("verify")])
        executor = Agent(model, registry(), BatchRunner(1))
        result = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, result.context_id))
        assert any(message.get("content") == "确认5%，继续吧。" for message in model.calls[0])
        assert first_intent in {node["id"] for node in store.walk([head])}


def test_duplicate_inbound_message_preserves_exact_original_and_scope(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        text = "保留原文\n只改税率，不改币种。"
        context = dialogue.receive(text, message_id="client-1")
        assert dialogue.receive(text, message_id="client-1") == context
        assert dialogue.info()["revision"] == 1
        assert store.node(context)["messages"] == [{"role": "user", "content": text}]
        with pytest.raises(ValueError, match="different content"):
            dialogue.receive("different", message_id="client-1")


@pytest.mark.parametrize("bad", ["unknown_task", "duplicate_task", "old_head", "outside_context", "extra_tool",
    "missing_assignment", "continue_assignment", "continue_tools", "extra_field", "wrong_action", "no_reply",
    "invalid_refs", "mixed_submission", "plain_text", "duplicate_json_key"])
def test_invalid_proposal_is_feedback_then_corrected_without_execution(tmp_path, bad):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("稍等，我需要确认一下。")
        valid = action("invoice", heads["invoice"], "wait")
        wrong = dict(valid)
        data = {"reply": "稍等。", "actions": [wrong]}
        if bad == "unknown_task": wrong["task"] = "unapproved"
        elif bad == "duplicate_task": data["actions"].append(dict(wrong))
        elif bad == "old_head": wrong["expected_head"] = "old-head"
        elif bad == "outside_context": wrong["context_ids"] = ["not-approved"]
        elif bad == "extra_tool": wrong.update(action="recompose", assignment="work", tools=["shell"])
        elif bad == "missing_assignment": wrong["action"] = "recompose"
        elif bad == "continue_assignment": wrong.update(action="continue", assignment="quietly replace task")
        elif bad == "continue_tools": wrong.update(action="continue", tools=["prepare"])
        elif bad == "extra_field": wrong["reset_budget"] = True
        elif bad == "wrong_action": wrong["action"] = "execute"
        elif bad == "no_reply": data["reply"] = ""
        elif bad == "invalid_refs": wrong["context_ids"] = "some-context"
        rejected = call("submit_plan", data)
        if bad == "mixed_submission": rejected.tool_calls.append(ToolCall("other", "inspect_task", {"task": "invoice"}))
        elif bad == "plain_text": rejected = ModelReply(text="I paused the task.")
        elif bad == "duplicate_json_key": rejected = ModelReply(text='{"reply":"a","reply":"b","actions":[]}')
        model = FakeModel([rejected, proposal(valid, text="等你确认。")])
        plan = asyncio.run(dialogue.propose(model, BatchRunner(1)))
        assert "coordination_protocol_error" in model.calls[1][-1]["content"]
        assert plan["actions"][0]["action"] == "wait"
        assert store.execution(store.branch_at(heads["invoice"]).branch_id)["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_applications").fetchone()[0] == 0


def test_newer_user_input_invalidates_a_pending_proposal(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("先暂停。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", heads["invoice"], "wait"))]), BatchRunner(1)))
        dialogue.receive("不用暂停，继续。")
        with pytest.raises(StaleIntent, match="superseded"):
            dialogue.apply(plan["id"])
        assert store.execution(store.branch_at(heads["invoice"]).branch_id)["phase"] == "READY"


def test_input_during_planning_is_saved_but_old_model_reply_cannot_commit(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("先暂停。")
        class UpdatingModel(FakeModel):
            async def complete(self, messages):
                dialogue.receive("改主意了，继续。")
                return await super().complete(messages)
        model = UpdatingModel([proposal(action("invoice", heads["invoice"], "wait"))])
        with pytest.raises(StaleIntent):
            asyncio.run(dialogue.propose(model, BatchRunner(1)))
        assert dialogue.info()["revision"] == 2
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_plans").fetchone()[0] == 0


@pytest.mark.parametrize("boundary", ["advanced", "active", "unknown", "complete"])
def test_changed_or_unsafe_boundary_cannot_apply_old_proposal(tmp_path, boundary):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("税率5%，重新组织上下文后接着做。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", heads["invoice"], "recompose",
            assignment="Use tax 5%", tools=("write_result", "verify")))]), BatchRunner(1)))
        cursor = store.branch_at(heads["invoice"]).branch_id
        if boundary == "advanced":
            asyncio.run(Agent(FakeModel([call("read_context", {"context_id": goal})]), registry(), BatchRunner(1)).step(store, heads["invoice"]))
        elif boundary == "active":
            store.claim_step(heads["invoice"], 12, 2)
        else:
            store.finish(cursor, boundary.upper())
        with pytest.raises((StaleIntent, ContextNotReady)):
            dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new"})
        assert not (tmp_path / "new").exists()
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_applications").fetchone()[0] == 0


def test_new_input_can_arrive_during_active_work_and_is_used_after_its_safe_boundary(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        class IncomingModel(FakeModel):
            async def complete(self, messages):
                dialogue.receive("这一步完成后，税率改成5%。")
                return await super().complete(messages)
        result = asyncio.run(Agent(IncomingModel([call("read_context", {"context_id": goal})]), registry(),
                                   BatchRunner(1)).step(store, heads["invoice"]))
        assert result.state == "RUNNING"
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", result.context_id, "recompose",
            assignment="Use tax 5% and preserve prepared base.", tools=("write_result", "verify")))]), BatchRunner(1)))
        applied = dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new"})
        assert store.execution(applied["changes"]["invoice"]["execution_id"])["next_step"] == 3
        assert (tmp_path / "new/writes").read_text() == "1"


@pytest.mark.parametrize("failure", ["second_copy", "database"])
def test_multiple_changes_are_atomic_and_do_not_partially_pause_or_transfer(tmp_path, monkeypatch, failure):
    import agent.handoff as handoff
    store, dialogue, heads, goal = setup(tmp_path, count=3)
    with store:
        dialogue.receive("发票与副本都改用5%，审计等我确认。")
        actions = [action(name, heads[name], "recompose", assignment="Use tax 5%", tools=("write_result", "verify"))
                   for name in ("invoice", "copy")]
        actions.insert(0, action("audit", heads["audit"], "wait"))
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(*actions)]), BatchRunner(1)))
        if failure == "second_copy":
            original, calls = handoff.copy_verified, []
            def copy(source, target):
                calls.append(target)
                if len(calls) == 2:
                    (target / "partial").touch()
                    raise OSError("copy failed")
                return original(source, target)
            monkeypatch.setattr(handoff, "copy_verified", copy)
        else:
            store.db.execute("CREATE TRIGGER reject_apply BEFORE INSERT ON dialogue_applications "
                             "BEGIN SELECT RAISE(ABORT, 'storage rejected'); END")
        with pytest.raises(Exception):
            dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new-invoice", "copy": tmp_path / "new-copy"})
        assert not (tmp_path / "new-invoice").exists() and not (tmp_path / "new-copy").exists()
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_waits").fetchone()[0] == 0
        for head in heads.values():
            cursor = store.branch_at(head)
            assert cursor.state == "RUNNING" and store.execution(cursor.branch_id)["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM context_handoffs").fetchone()[0] == 0


def test_wait_then_recompose_uses_later_reply_and_keeps_wait_evidence(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        question = dialogue.receive("税率还没定，先等等。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", heads["invoice"], "wait"))]), BatchRunner(1)))
        waiting = dialogue.apply(plan["id"])["changes"]["invoice"]["context_id"]
        intent = dialogue.receive("现在确认税率5%。基数不变，换个上下文接着做。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", waiting, "recompose",
            assignment="Use the confirmed 5% tax on the existing base and verify.", contexts=(goal,),
            tools=("write_result", "verify")))]), BatchRunner(1)))
        applied = dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "resumed"})
        head = applied["changes"]["invoice"]["context_id"]
        allowed = {node["id"] for node in store.walk([head])}
        assert {question, intent, waiting} <= allowed
        assert store.execution(applied["changes"]["invoice"]["execution_id"])["next_step"] == 2
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_waits").fetchone()[0] == 0


def test_protocol_exhaustion_and_transport_errors_leave_work_and_user_input_intact(tmp_path):
    from agent.model import ModelTransportError
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        intent = dialogue.receive("请等一下。")
        model = FakeModel([ModelReply(text="plain conversation"), ModelReply(text="still no plan")])
        with pytest.raises(ModelResponseError, match="repair budget"):
            asyncio.run(dialogue.propose(model, BatchRunner(1), max_repairs=1))
        class Unavailable(FakeModel):
            async def complete(self, messages):
                raise ModelTransportError("unavailable")
        with pytest.raises(ModelTransportError):
            asyncio.run(dialogue.propose(Unavailable([]), BatchRunner(1)))
        assert dialogue.snapshot()["intent_context_id"] == intent
        assert dialogue.info()["handled"] == 0
        assert store.execution(store.branch_at(heads["invoice"]).branch_id)["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_plans").fetchone()[0] == 0


def test_sigkill_during_multi_task_apply_keeps_original_boundaries_and_raw_conversation(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=2)
    intent = dialogue.receive("发票5%继续，副本等待。", message_id="client-1")
    plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("copy", heads["copy"], "wait"),
        action("invoice", heads["invoice"], "recompose", assignment="Use 5% and preserve prepared base.",
               tools=("write_result", "verify")))]), BatchRunner(1)))
    store.close()
    code = """import os, signal, sys
from agent.context import ContextStore
from agent.dialogue_store import Dialogue
import agent.handoff as handoff
original = handoff.copy_verified
def killed(source, target):
    original(source, target)
    os.kill(os.getpid(), signal.SIGKILL)
handoff.copy_verified = killed
with ContextStore(sys.argv[1]) as store:
    Dialogue(store, 'main').apply(sys.argv[2], workspaces={'invoice': sys.argv[3]})
"""
    spec = CommandSpec("kill", [sys.executable, "-c", code, str(tmp_path / "contexts.db"), plan["id"], str(tmp_path / "orphan")], 3)
    record = asyncio.run(BatchRunner(1).run([spec])).records[0]
    assert record.result.returncode == -signal.SIGKILL
    with ContextStore(tmp_path / "contexts.db") as store:
        dialogue = Dialogue(store, "main")
        assert dialogue.receive("发票5%继续，副本等待。", message_id="client-1") == intent
        assert dialogue.info()["revision"] == 1 and dialogue.info()["handled"] == 0
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_waits").fetchone()[0] == 0
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_applications").fetchone()[0] == 0
        for head in heads.values():
            assert store.execution(store.branch_at(head).branch_id)["phase"] == "READY"
        with pytest.raises(FileExistsError):
            dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "orphan"})
        assert (tmp_path / "orphan/writes").read_text() == "1"
        recovered = dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "recovered"})
        assert recovered["changes"]["invoice"]["phase"] == "READY"
        assert recovered["changes"]["copy"]["phase"] == "WAITING"


def test_unrelated_execution_during_planning_does_not_force_a_global_pause(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=2)
    with store:
        dialogue.receive("只暂停发票。")
        class ParallelProgress(FakeModel):
            async def complete(self, messages):
                await Agent(FakeModel([call("read_context", {"context_id": goal})]), registry(), BatchRunner(1)).step(store, heads["copy"])
                return await super().complete(messages)
        plan = asyncio.run(dialogue.propose(ParallelProgress([proposal(action("invoice", heads["invoice"], "wait"))]), BatchRunner(1)))
        result = dialogue.apply(plan["id"])
        assert set(result["changes"]) == {"invoice"}
        copy = next(task for task in dialogue.snapshot()["tasks"] if task["name"] == "copy")
        assert copy["head_context_id"] != heads["copy"] and copy["execution"]["phase"] == "READY"


def test_normal_transcript_only_exposes_user_text_and_applied_replies(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("现在进展如何？")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(text="基数已经准备好，等待下一步。")]), BatchRunner(1)))
        assert dialogue.messages() == [{"role": "user", "content": "现在进展如何？"}]
        result = dialogue.apply(plan["id"])
        assert result["changes"] == {}
        assert dialogue.messages() == [{"role": "user", "content": "现在进展如何？"},
                                      {"role": "assistant", "content": "基数已经准备好，等待下一步。"}]
        assert heads["invoice"] == dialogue.snapshot()["tasks"][0]["head_context_id"]
        assert "context_id" not in json.dumps(dialogue.messages())


def test_complete_conversation_example_is_offline_and_reports_revised_result(tmp_path, monkeypatch):
    from examples import demo_intent_real as example
    class Front(FakeModel):
        def __init__(self, mode):
            super().__init__([])
            self.mode = mode
        async def complete(self, messages):
            snapshot = json.loads(messages[-1]["content"])["execution_snapshot"]
            tasks = {task["name"]: task for task in snapshot["tasks"]}
            if self.mode == "wait":
                changes = [action(name, tasks[name]["head_context_id"], "wait") for name in ("invoice", "copy")]
                text = "发票和副本等你确认，其他工作继续。"
            elif self.mode == "update":
                changes = [action("invoice", tasks["invoice"]["head_context_id"], "recompose",
                    assignment="Reuse prepared subtotal; tax is 5%, currency CNY. Write the result, verify, then finish.",
                    tools=("write_result", "verify"))]
                text = "发票按5%接着做，保留基数；副本继续等待。"
            else:
                changes, text = [], "发票是105.00 CNY，验证通过。副本还在等待。"
            self._replies = [proposal(*changes, text=text)]
            return await super().complete(messages)
    models = iter([Front("wait"), Front("update"), FakeModel([call("write_result", {"rate": .05})]),
                   FakeModel([call("verify")]), FakeModel([ModelReply(text="verified")]), Front("report")])
    monkeypatch.setattr(example, "model", lambda: next(models))
    asyncio.run(example.demo(tmp_path))
    output = json.loads((tmp_path / "workflow.json").read_text())
    assert output["accepted"] and output["tasks"] == 4 and output["user_turns"] == 3
    assert output["original"] == "110.00 CNY" and output["updated"] == "105.00 CNY"
    assert output["first_write_turn"] == 1
    with ContextStore(tmp_path / "contexts.db") as store:
        messages = Dialogue(store, "user").messages()
        assert len(messages) == 6 and messages[-1]["content"].startswith("发票是105.00")
    assert output["observations"]["coordination_proposals"] == 3
    assert output["observations"]["coordination_applications"] == 3


def test_trace_failure_after_application_does_not_remove_committed_workspace(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("换上下文，税率5%。")
        plan = asyncio.run(dialogue.propose(FakeModel([proposal(action("invoice", heads["invoice"], "recompose",
            assignment="Use 5%", tools=("write_result", "verify")))]), BatchRunner(1)))
        class BrokenTrace(Trace):
            def record(self, *args, **kwargs):
                raise OSError("trace unavailable")
        with pytest.raises(OSError, match="trace unavailable"):
            dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new"}, trace=BrokenTrace())
        assert (tmp_path / "new/writes").read_text() == "1"
        assert store.branch_at(heads["invoice"]).state == "TRANSFERRED"
        result = dialogue.apply(plan["id"], workspaces={"invoice": tmp_path / "new"})
        assert result["changes"]["invoice"]["phase"] == "READY"
        assert store.db.execute("SELECT COUNT(*) FROM dialogue_applications").fetchone()[0] == 1


def test_unsafe_proposal_is_correctable_and_unlisted_reader_tool_is_not_executed(tmp_path):
    store, dialogue, heads, goal = setup(tmp_path, count=1)
    with store:
        dialogue.receive("结果不明时先跟我讨论。")
        store.finish(store.branch_at(heads["invoice"]).branch_id, "UNKNOWN")
        model = FakeModel([call("workspace_diff", {}), proposal(action("invoice", heads["invoice"], "wait")),
                           proposal(text="这项执行结局还不明确，需要先核实。")])
        trace = Trace()
        plan = asyncio.run(dialogue.propose(model, BatchRunner(1), trace=trace))
        assert plan["actions"] == []
        assert "not available" in model.calls[1][-1]["content"]
        assert "safe coordination boundary" in model.calls[2][-1]["content"]
        assert not any(event.payload["name"] == "workspace_diff" for event in trace.of_kind("tool_request"))
        dialogue.apply(plan["id"])
        assert store.branch_at(heads["invoice"]).state == "UNKNOWN"
