"""Same-task two-arm probe experiment. Network only in this manually run example.

PYTHONPATH=. .venv/bin/python examples/demo_probe_real.py
demo(root, use_probe=..., model_factory=lambda catalog: FakeModel(...)) is offline injectable.
"""
import asyncio
import json
import tempfile
import time
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.loop import Agent
from agent.metrics import summarize
from agent.trace import SQLiteTrace
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model
from examples.explicit_model_retry import step_with_retry
from examples.probe_problem import sources, tools


async def demo(root, *, use_probe=True, model_factory=None):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "probe-demo") as trace:
        catalog = {}
        for name, content in sources().items():
            workspace = root / ("source-" + name)
            workspace.mkdir()
            catalog[name] = store.create([{"role": "user", "content": content}], workspace)
        investigation = ("First spawn ONE read-only probe with tools=[] and max_steps=8 (default read tools are implicit). "
            "In the probe read ALL SIX source nodes, then call return_probe with current rules in <=1000 characters and "
            "original evidence references for all six, passing message_index=0, start_line=1, end_line=1 on each item so the kernel "
            "attaches the complete unbroken kernel_verified verbatim excerpt of the active rule line without the inactive archive lines. "
            "Implement only in the parent. After return rely on those kernel_verified verbatim excerpts directly without re-reading. "
            if use_probe else "Do not spawn probes. Read ALL SIX source nodes directly in this parent view before implementing. ")
        head = store.compose("Implement the current CNY settlement contract. " + investigation +
            "Archived drafts are distractors. Sources fit single read_context pages (limit=4000). "
            "Stage 1: write ONLY settlement.py, then call check_stage ALONE. Do not implement summary.py yet; "
            "a second-stage assignment will arrive after acceptance. Do not stop before a successful check.",
            root / "work", sources=catalog, entries=tuple(catalog), tools=("write_module", "check_stage"),
            required_verifiers=("check_stage",), probe_enabled=True)
        view = store.view(head)
        selected_model = model_factory(catalog) if model_factory else model()
        request_stages = {}
        for stage in range(2):
            if stage:
                store.append(view.execution_id, [{"role": "user", "content":
                    "Stage 1 passed. Continue IN THIS SAME VIEW. Stage 2: write summary.py with summarize(orders) "
                    "from the reporting contract, importing settle from settlement. Reuse verified rules/evidence. "
                    "Then call check_stage ALONE for the final checks."}])
            while True:
                parent = store.branch(view.execution_id)
                if parent.state not in {"PENDING", "RUNNING"}:
                    raise RuntimeError(f"stage {stage} stopped before acceptance: {parent.state}")
                executor = Agent(selected_model, tools(stage), BatchRunner(4), trace=trace, max_steps=48)
                workbench = ContextWorkbench(store, executor)
                before = len(trace.of_kind("model_request"))
                result = await step_with_retry(workbench, store.active_head(view.context_id))
                for event in trace.of_kind("model_request")[before:]:
                    request_stages[event.payload["request_id"]] = stage
                branch = store.branch_at(result.context_id)
                if branch.branch_id == view.execution_id and result.report:
                    called = {item.payload["task_id"]: item.payload["name"] for item in trace.of_kind("tool_request")}
                    checks = [record for record in result.report.records if called.get(record.task_id) == "check_stage"]
                    if any(record.state.value == "SUCCEEDED" and record.cleanup.value == "DONE" and
                           record.result.returncode == 0 for record in checks):
                        break
        final = await BatchRunner(1).run([WorkspaceTools(tools(1), root / "work").build("check_stage", {}, "independent-final")])
        record = final.records[0]
        acceptance = {"state": record.state.value, "cleanup": record.cleanup.value, "returncode": record.result.returncode}
        trace.record("acceptance", check="independent-final", passed=acceptance == {"state": "SUCCEEDED", "cleanup": "DONE", "returncode": 0})
        if not trace.of_kind("acceptance")[-1].payload["passed"]:
            raise RuntimeError("independent final acceptance failed")
        output = measurements(trace.events, request_stages, view.execution_id)
        output.update(use_probe=use_probe, source_bytes=sum(len(text.encode()) for text in sources().values()),
            independent_final_acceptance=acceptance, elapsed_seconds=time.monotonic() - started,
            parent_steps=store.execution(view.execution_id)["next_step"] - 1)
        (root / "workflow.json").write_text(json.dumps(output, ensure_ascii=False, indent=2))
        return output


def measurements(events, request_stages, parent_cursor):
    summary = summarize(events)
    responses = {event.payload["request_id"]: event.payload for event in events if event.kind == "model_response"}
    prefixes = {item["request_id"]: item for item in summary["prefix_diagnostics"]}
    rows = []
    for event in events:
        if event.kind != "model_request":
            continue
        request = event.payload
        key, state = request["request_id"], request["packet"]["state"]
        usage = responses.get(key, {}).get("usage", {})
        rows.append({"request_id": key, "stage": request_stages[key], "frame": "parent" if state["execution_id"] == parent_cursor else "probe",
            "step": state["step"], "regime": state["regime"], "messages_bytes": request["packet"]["messages_bytes"],
            "input_tokens": usage.get("input_tokens"), "cached_input_tokens": usage.get("cached_input_tokens"),
            "prefix": prefixes[key]})
    second = [item for item in rows if item["stage"] == 1 and item["frame"] == "parent"]
    return {"summary": summary, "requests": rows, "second_stage_parent": second,
            "regime_cache": summary["regime_cache"], "provider_cache": summary["provider_cache"]}


async def main():
    root = Path(tempfile.mkdtemp(prefix="steward-probe-real-"))
    print(root, flush=True)
    results = {}
    for arm in ("flat", "probe"):
        print(f"running {arm}", flush=True)
        results[arm] = await demo(root / arm, use_probe=arm == "probe")
        print(json.dumps({"arm": arm, "steps": results[arm]["parent_steps"],
            "provider_cache": {key: value for key, value in results[arm]["provider_cache"].items() if key != "requests"},
            "second_stage_input_bytes": [row["messages_bytes"] for row in results[arm]["second_stage_parent"]],
            "acceptance": results[arm]["independent_final_acceptance"]}), flush=True)
    (root / "comparison.json").write_text(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
