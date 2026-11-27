"""Four implementation views transfer one task; no generated handoff summaries.

    PYTHONPATH=. .venv/bin/python examples/demo_handoff_real.py

Network calls live here only. Every tool still executes through BatchRunner.
"""
import asyncio
import hashlib
import json
import tempfile
import time
from pathlib import Path

from agent.collaboration import ContextWorkbench
from agent.context import ContextStore
from agent.handoff import ContinuationState
from agent.loop import Agent
from agent.metrics import summarize
from agent.trace import SQLiteTrace
from agent.views import ContextSelection, FileSelection
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model
from examples.explicit_model_retry import step_with_retry
from examples.handoff_problem import CONTRACT, FILES, STAGES, tools


TASK = ("Complete the invoice project. The explicitly selected current-stage evidence identifies your next "
    "implementation assignment; older stage assignments are historical. Read the original contract and "
    "current workspace with context tools as needed. Continue existing work rather than starting over. "
    "Do not invent completed work or successful checks. Call check_stage ALONE after writing this stage; "
    "the host will then transfer the task. Do not finish with a text-only response before that check.")


async def demo(root, *, warm=False, model_factory=None):
    model_factory = model_factory or model
    started = time.monotonic()
    with ContextStore(root / "contexts.db") as store:
        evidence = root / "evidence"
        evidence.mkdir()
        contract = store.create([{"role": "user", "content": CONTRACT}], evidence)
        stages = [store.create([{"role": "user", "content": text}], evidence) for text in STAGES]
        head = store.compose(TASK, root / "view0", sources={"contract": contract, "stage": stages[0]},
            entries=("contract", "stage"), inputs=(ContextSelection(contract), ContextSelection(stages[0])),
            tools=("write_module", "check_stage"), required_verifiers=("check_stage",) if warm else ())
    measurements = []
    for stage in range(4):
        stage_started, attempts, first_write = time.monotonic(), 0, None
        while True:
            with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "handoff") as trace:
                workbench = ContextWorkbench(store, Agent(model_factory(), tools(stage, verifier=warm), BatchRunner(4), trace,
                                                           max_steps=40))
                result = await step_with_retry(workbench, head)
                head, attempts = result.context_id, attempts + 1
                records = result.report.records if result.report else []
                requested = {event.payload["task_id"]: event.payload["name"]
                             for event in trace.of_kind("tool_request")}
                names = [requested[rec.task_id] for rec in records]
                if any(name == "write_module" and rec.state.value == "SUCCEEDED" and rec.result.returncode == 0
                       for name, rec in zip(names, records)) and first_write is None:
                    first_write = attempts
                checked = "write_module" not in names and any(name == "check_stage" and rec.state.value == "SUCCEEDED" and
                    rec.cleanup.value == "DONE" and rec.result.returncode == 0 for name, rec in zip(names, records))
                print(f"stage={stage} global_step={result.steps} turn={attempts} tools={names} checked={checked}", flush=True)
                if checked:
                    cursor = store.branch_at(head).branch_id
                    model_attempts = sum(event.payload.get("branch_id") == cursor for event in trace.of_kind("model_request"))
                    measurement = {"stage": stage, "execution_id": cursor, "steps": attempts, "model_attempts": model_attempts,
                        "turns_to_first_write": first_write, "seconds": round(time.monotonic()-stage_started, 3)}
                    stage_events = [event for event in trace.events if event.payload.get("branch_id") == cursor]
                    stage_summary = summarize(stage_events)
                    measurement.update(provider_cache=stage_summary["provider_cache"])
                    request_ids = {event.payload["request_id"] for event in stage_events if event.kind == "model_request"}
                    measurement["prefix_diagnostics"] = [row for row in summarize(trace.events)["prefix_diagnostics"]
                                                         if row["request_id"] in request_ids]
                    failed_reads = [item for event in trace.of_kind("tool") for item in event.payload["results"]
                        if item["task_id"].startswith(cursor + ":") and requested.get(item["task_id"]) in
                        {"read_context", "read_file", "read_handoff", "list_sources", "attach_context"}
                        and item["state"] != "SUCCEEDED"]
                    measurement["failed_reads"] = len(failed_reads)
                    measurements.append(measurement)
                    if stage < 3:
                        state = ContinuationState(goals=(ContextSelection(contract),),
                            constraints=(ContextSelection(contract),), progress=(ContextSelection(head),),
                            verification=(ContextSelection(head),))
                        inputs = ((ContextSelection(contract), *(FileSelection(head, path) for path in FILES[:stage+1]),
                                   ContextSelection(stages[stage+1])) if warm else (ContextSelection(stages[stage+1]),))
                        head = workbench.handoff(head, root / f"view{stage+1}", state=state,
                            sources={"current_stage": stages[stage+1]}, entries=("current_stage",),
                            inputs=inputs, tools=("write_module", "check_stage"))
                        print(f"handoff to view{stage+1}; prior cursor cannot execute", flush=True)
                    break
                if result.state != "RUNNING":
                    raise RuntimeError(f"stage {stage} stopped before independent acceptance: {result.state}")
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "handoff") as trace:
        final_check = WorkspaceTools(tools(3), root / "view3").build("check_stage", {}, "independent-final")
        report = await BatchRunner(1).run([final_check])
        check = report.records[0]
        trace.record("tool_outcome", task_id=check.task_id, name="final_acceptance", state=check.state.value)
        if check.state.value != "SUCCEEDED" or check.cleanup.value != "DONE" or check.result.returncode != 0:
            raise RuntimeError("independent final acceptance failed")
        artifacts = {name: hashlib.sha256((root / "view3" / name).read_bytes()).hexdigest() for name in FILES}
        writes = []
        for event in trace.of_kind("tool_request"):
            if event.payload["name"] == "write_module":
                writes.append(event.payload["task_id"])
        trace.record("acceptance", check="four-module-invoice", passed=True, tool_task_id=check.task_id,
                     artifact_sha256=hashlib.sha256(json.dumps(artifacts, sort_keys=True).encode()).hexdigest())
        output = {"stages": measurements, "handoffs": 3, "write_calls": len(writes), "artifacts": artifacts,
                  "accepted": True, "seconds": round(time.monotonic()-started, 3),
                  "observations": summarize(trace.events)}
        output.update(experiment="warm" if warm else "legacy-inputs", total_steps=sum(row["steps"] for row in measurements),
                      failed_reads=sum(row["failed_reads"] for row in measurements),
                      prefix_diagnostics=output["observations"]["prefix_diagnostics"],
                      provider_cache=output["observations"]["provider_cache"],
                      independent_final_acceptance={"task_id": check.task_id, "state": check.state.value,
                          "cleanup": check.cleanup.value, "returncode": check.result.returncode})
        (root / "workflow.json").write_text(json.dumps(output, indent=2, ensure_ascii=False))
        assert store.db.execute("SELECT COUNT(*) FROM context_handoffs").fetchone()[0] == 3
        assert store.db.execute("SELECT COUNT(*) FROM context_branches WHERE state='TRANSFERRED'").fetchone()[0] == 3
        print(json.dumps({key: value for key, value in output.items() if key != "observations"}, ensure_ascii=False), flush=True)
        return output


if __name__ == "__main__":
    root = Path(tempfile.mkdtemp(prefix="steward-handoff-real-"))
    print(f"evidence: {root}", flush=True)
    asyncio.run(demo(root))
