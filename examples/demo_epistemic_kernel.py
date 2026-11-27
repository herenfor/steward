"""Offline Stage 6 workflow using FakeModel and independent BatchRunner verification."""
import asyncio
import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

from agent.cache import prefix_diagnostics
from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import digest, encode
from agent.teamwork import compose_blind_review
from agent.toolpack import register_standard_tools
from agent.tools import Tool, ToolRegistry
from agent.views import ContextSelection
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner


HISTORICAL = "def quote(cents):\n    return cents\n\n" + "# preserved historical source\n"*130
REGRESSED = "return cents + 1"
CORRECT = "return max(0, cents + 1)"
STABLE = ("quote.py",)


def call(name, **args):
    return ModelReply(tool_calls=[ToolCall(name, name, args)])


def patch(text):
    return call("patch_file", path="quote.py", expected_sha256=digest(HISTORICAL),
                edits=[{"old": "return cents", "new": text}])


def registry():
    tools = ToolRegistry()
    register_standard_tools(tools)
    tools.register(Tool("debug", "Show failed diagnostic output", lambda _: [
        sys.executable, "-B", "-c", "import sys; print('obsolete-debug-block '*180,file=sys.stderr); sys.exit(1)"]))
    for name, checks in {
        "smoke": "assert quote(5) == 6; print('smoke-output '*210)",
        "verify": "assert quote(5) == 6 and quote(0) == 1 and quote(-5) == 0",
    }.items():
        tools.register(Tool(name, "Validate quote implementation", lambda _, checks=checks: [
            sys.executable, "-B", "-c", "from quote import quote; " + checks], verifier=True))
    return tools


def agent(replies):
    return Agent(FakeModel(list(replies)), registry(), BatchRunner(3), max_steps=14)


def projected(store, cursor):
    return [message for message, _ in store.execution_context(cursor).request_parts()]


async def author(store, base, target):
    worker = agent([
        call("debug", hypothesis="pricing"), call("debug", hypothesis="rounding"),
        call("read_file", branch_id="current", path="quote.py"), patch(REGRESSED), call("smoke"),
        call("glob_files", pattern="*.py"), call("grep_files", pattern="return"), ModelReply(text="The smoke check passed."),
    ])
    workbench = ContextWorkbench(store, worker)
    root = workbench.time_travel_fork(base, "Implement a fixed fee and prevent negative quotes.", target,
        tools=("debug", "patch_file", "smoke", "glob_files", "grep_files"), required_verifiers=("smoke",))
    cursor = store.view(root).execution_id
    head = root
    for _ in range(5):
        head = (await workbench.step(head)).context_id
    before = projected(store, cursor)
    ledger = store.fold_epoch(head)
    after = projected(store, cursor)
    original, folded = len(encode(before).encode()), len(encode(after).encode())
    if folded >= original or len(before) != len(after) or len(ledger["covered_failures"]) != 2:
        raise RuntimeError("folding did not preserve the expected trajectory")
    card = store.record_claim(head, "The positive quote includes one unit of fixed fee.", files=STABLE)
    if store.claim_status(card)["status"] != "VALID":
        raise RuntimeError("author's anchored claim is not current")
    for _ in range(3):
        result = await workbench.step(head)
        head = result.context_id
    if not result.done:
        raise RuntimeError("author never completed the smoke check")
    requests = [event.payload for event in worker.trace.of_kind("model_request")]
    phases = [req["packet"]["state"]["regime"] for req in requests[-3:]]
    reasons = [item["previous_in_execution"]["reason"] for item in prefix_diagnostics(requests)[-2:]]
    if phases != ["epoch_fold", "steady_step", "steady_step"] or reasons != ["append_only"]*2:
        raise RuntimeError("the new cache epoch did not stabilize")
    return head, card, {"messages_before_bytes": original, "messages_after_bytes": folded,
                        "reduction_percent": round((1 - folded / original) * 100, 2),
                        "covered_failures": len(ledger["covered_failures"]), "post_fold_phases": phases,
                        "steady_append_only": len(reasons)}


async def review(store, base, candidate):
    root = compose_blind_review(store, "Report any missing negative-input guard.", candidate_context=candidate,
                                baseline_context=base)
    worker = agent([
        call("read_context", context_id=candidate),
        call("spawn_probe", goal="Inspect how negative quotes are handled", max_steps=4),
        call("read_file", branch_id="current", path="quote.py"),
        call("workspace_diff", context_id=base),
        call("return_probe", conclusion="Negative quotes are not clamped.", evidence=[
            {"context_id": root, "path": "quote.py", "start_line": 2, "end_line": 2}]),
        ModelReply(text="For -5 the candidate returns -4. Restore and correct the formula."),
    ])
    workbench = ContextWorkbench(store, worker)
    head = root
    records = []
    for _ in range(6):
        result = await workbench.step(head)
        head = store.active_head(root)
        if result.report:
            records.append(result.report.records[0])
    if not result.done or not isinstance(records[0].error, PermissionError):
        raise RuntimeError("blind review failed to complete with the candidate history sealed")
    if REGRESSED not in records[2].result["text"] or f"+    {REGRESSED}" not in records[3].result["text"]:
        raise RuntimeError("blind review did not locate the missing guard")
    return {"candidate_history_denied": True, "workspace": store.branch_at(head).workspace,
            "defect": "quote(-5) returns -4", "report": result.text}


async def recover(store, root, base, candidate, card):
    direct = agent([patch(CORRECT), call("verify"), ModelReply(text="Verified fix.")])
    exploratory = agent([
        call("glob_files", pattern="*.py"), call("grep_files", pattern="return"),
        call("read_file", branch_id="current", path="quote.py"), patch(CORRECT),
        call("verify"), ModelReply(text="Verified after exploration."),
    ])
    workbench = ContextWorkbench(store, direct)
    recovery = workbench.time_travel_fork(base, "Restore the historical quote and revisit the regression.",
        root / "recovered", dead_end_context=candidate, negative_refs=[ContextSelection(candidate, message_index=0)])
    if (root / "recovered/quote.py").read_text() != HISTORICAL:
        raise RuntimeError("historical recovery materialized the wrong tree")
    result = await workbench.speculative_race(recovery, "Fix and validate the negative quote.",
        {"direct": root / "direct", "exploratory": root / "exploratory"},
        executors={"direct": direct, "exploratory": exploratory},
        strategies={"direct": "Use the narrow hash-locked edit", "exploratory": "Survey before editing"},
        tools=("patch_file", "verify", "glob_files", "grep_files"), verifiers=("verify",), cleanup_losers=True)
    win = result["winner"]
    if win is None or win["name"] != "direct" or not result["candidates"][1]["cleaned"]:
        raise RuntimeError("the expected verified contender did not win")
    verifier = WorkspaceTools(direct.tools, Path(win["workspace"])).build("verify", {}, "independent")
    check = (await BatchRunner(1).run([verifier])).records[0]
    if check.state.value != "SUCCEEDED" or check.cleanup.value != "DONE" or check.result.returncode != 0:
        raise RuntimeError("independent race verification failed")
    stale = store.claim_status(card, current_tree_id=store.node_tree(win["context_id"]))
    if stale["reason"] != "file_modified":
        raise RuntimeError("the old file claim was not superseded by its evidence changing")
    # Replay the unexecuted scripted steps on an equivalent restored sandbox as the no-stop control.
    control = agent([
        call("glob_files", pattern="*.py"), call("grep_files", pattern="return"),
        call("read_file", branch_id="current", path="quote.py"), patch(CORRECT),
        call("verify"), ModelReply(text="Verified after exploration."),
    ])
    control_head = workbench.time_travel_fork(recovery, "Measure full exploratory execution.", root / "control",
        tools=("patch_file", "verify", "glob_files", "grep_files"), required_verifiers=("verify",))
    for _ in range(control.max_steps):
        outcome = await control.step(store, control_head)
        control_head = outcome.context_id
        if outcome.done:
            break
    if not outcome.done:
        raise RuntimeError("exploratory control failed independent completion gate")
    no_stop_steps = win["steps"] + len(control.model.calls)
    return {"winner": win["name"], "rounds": result["rounds"], "race_steps": result["steps"],
            "no_early_stop_control_steps": no_stop_steps, "steps_saved": no_stop_steps - result["steps"],
            "loser_phase": result["candidates"][1]["phase"], "loser_workspace_removed": True,
            "old_claim": stale, "independent_acceptance": {"state": check.state.value,
                "cleanup": check.cleanup.value, "returncode": check.result.returncode}}


async def demo(root):
    started = time.perf_counter()
    original, candidate_dir = root / "original", root / "candidate"
    original.mkdir()
    (original / "quote.py").write_text(HISTORICAL)
    with ContextStore(root / "kernel.db") as store:
        base = store.create([], original)
        candidate, card, folding = await author(store, base, candidate_dir)
    shutil.rmtree(original)
    shutil.rmtree(candidate_dir)
    with ContextStore(root / "kernel.db") as store:
        blind = await review(store, base, candidate)
        race = await recover(store, root, base, candidate, card)
    return {"sandbox_destroyed": True, "folding": folding, "blind_review": blind,
            "recovery_and_race": race, "elapsed_seconds": round(time.perf_counter() - started, 6)}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="steward-epistemic-") as directory:
        print(json.dumps(asyncio.run(demo(Path(directory))), ensure_ascii=False, indent=2))
