"""Long-running two-task reactor benchmark. --fake is entirely offline.

PYTHONPATH=. .venv/bin/python examples/demo_long_horizon_real.py [--fake]
Real execution requires NEARTOKEN_API_KEY; all commands use BatchRunner.
"""
import argparse
import asyncio
import json
import os
import sys
import tempfile
import time
from pathlib import Path

from agent.context import ContextStore
from agent.dialogue_store import Dialogue
from agent.loop import Agent
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, ModelTransportError, ToolCall
from agent.reactor import BoundaryReactor, WorkspacePool
from agent.tools import Tool, ToolRegistry
from agent.trace import SQLiteTrace
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner
from examples.demo_context_steps_real import model as real_model


MODULES = 6
WRITE = """import json,sys
from pathlib import Path
a=json.loads(sys.argv[1]); assert set(a)=={'index','code'}
assert type(a['index']) is int and 1<=a['index']<=6
Path('m%02d.py'%a['index']).write_text(a['code'])
print('module-written',a['index'])
"""
CHECK = """import runpy,sys
fee,index=int(sys.argv[1]),int(sys.argv[2])
assert 1<=index<=6
for i in range(1,index+1):
    fn=runpy.run_path('m%02d.py'%i)['compute']
    for x in (-5,0,3,100):
        assert fn(x)==x*(i+1)+fee,(i,x,fn(x),fee)
print('prefix-accepted',index,fee)
"""


def call(name, arguments=None):
    return ModelReply(tool_calls=[ToolCall("call", name, arguments or {})])


def tools(fees):
    registry = ToolRegistry()
    registry.register(Tool("write_module", "Write ONE numbered Python module; call checks separately.",
        lambda a: [sys.executable, "-B", "-c", WRITE, json.dumps(a)], parameters={"type": "object",
        "properties": {"index": {"type": "integer", "minimum": 1, "maximum": MODULES},
                       "code": {"type": "string"}}, "required": ["index", "code"], "additionalProperties": False}))
    for name in ("alpha", "beta"):
        def argv(a, name=name):
            if set(a) != {"index"} or type(a["index"]) is not int or not 1 <= a["index"] <= MODULES:
                raise ValueError("check requires index in 1..6")
            return [sys.executable, "-B", "-c", CHECK, str(fees[name]), str(a["index"])]
        registry.register(Tool("check_" + name, "Check ALL modules 1..index against the current task contract. Call ALONE.",
            argv, verifier=True, parameters={"type": "object", "properties": {
                "index": {"type": "integer", "minimum": 1, "maximum": MODULES}},
                "required": ["index"], "additionalProperties": False}))
    return registry


def assignment(name):
    return (f"TASK {name}. Implement m01.py through m06.py, each exporting compute(x) for integer x. "
        "The current sources define the rule. FIRST spawn_probe ALONE with tools=[] and max_steps=6. "
        "Inside the probe read each of the THREE attached source nodes with separate read_context calls, limit=4000. "
        "Return a <=1000 character conclusion citing all three with message_index=0,start_line=1,end_line=1 "
        "to obtain kernel_verified excerpts. Use those excerpts directly in the parent. "
        "Implement ONLY module 1 initially; call write_module ALONE, then check_" + name +
        " ALONE with index=1. The host will issue each subsequent module assignment after acceptance. "
        "Do not implement future modules, stop, or spawn another probe before the host advances the stage. "
        "After final acceptance read_file(branch_id='current',path='m06.py') once, then finish with text.")


def updated_assignment():
    return ("TASK alpha. User changed ONLY alpha's fee to 11, superseding its old fee 7. "
        "Retain the module contract compute(x)=x*(module_index+1)+fee, indices 1..6. "
        "First rewrite existing modules 1 and 2 for fee 11 (write_module separately), "
        "then check_alpha ALONE with index=2. Host will assign modules 3..6 after acceptance. "
        "No further probes or trap is needed; the user's answer resolves the ambiguity. "
        "After module 6 passes read m06.py once with branch_id='current', then finish.")


class OfflineWorker(FakeModel):
    """Recorded deterministic replies per view, interleaved by the actual reactor."""
    def __init__(self, store, catalogs):
        super().__init__([])
        self.store, self.catalogs, self.queues = store, catalogs, {}

    async def complete(self, messages):
        metadata = next(json.loads(m["content"]) for m in messages if m["role"] == "system"
                        and m["content"].startswith('{') and "execution_id" in json.loads(m["content"]))
        cursor = metadata["execution_id"]
        name = "alpha" if self.store.branch(cursor).task.startswith("TASK alpha") else "beta"
        if cursor not in self.queues:
            revised = bool(self.store.db.execute("SELECT 1 FROM context_handoffs WHERE target_cursor=?", (cursor,)).fetchone())
            fee = 11 if revised else 7 if name == "alpha" else 3
            queue = []
            if not revised:
                queue.append(call("spawn_probe", {"goal": "Find current rules in all three sources", "max_steps": 6}))
                queue += [call("read_context", {"context_id": source}) for source in self.catalogs[name].values()]
                queue.append(call("return_probe", {"conclusion": f"Use compute(x)=x*(i+1)+{fee}.", "evidence": [
                    {"context_id": source, "message_index": 0, "start_line": 1, "end_line": 1}
                    for source in self.catalogs[name].values()]}))
            for index in range(1, MODULES + 1):
                queue.append(call("write_module", {"index": index,
                    "code": f"def compute(x):\n    return x * {index + 1} + {fee}\n"}))
                if not revised or index != 1:
                    queue.append(call("check_" + name, {"index": index}))
                if name == "alpha" and not revised and index == 2:
                    queue.append(call("trap_blocked", {"question": "Which alpha fee should apply to the remaining work?",
                        "options": ["Keep 7", "Use 11"], "evidence": [{"context_id": self.catalogs[name]["fee"],
                            "message_index": 0, "start_line": 1, "end_line": 1}]}))
                    break
            if name == "beta" or revised:
                queue += [call("read_file", {"branch_id": "current", "path": "m06.py"}), ModelReply(text="All six modules verified.")]
            self.queues[cursor] = queue
        self._replies = [self.queues[cursor].pop(0)]
        return await super().complete(messages)


class OfflineFront(FakeModel):
    async def complete(self, messages):
        snapshot = json.loads(messages[-1]["content"])["execution_snapshot"]
        actions = []
        if snapshot["revision"] > 1:
            task = next(item for item in snapshot["tasks"] if item["name"] == "alpha")
            actions = [{"task": "alpha", "expected_head": task["head_context_id"], "action": "recompose",
                "reason": "User resolved alpha's blocker and changed its fee; beta is unaffected.",
                "assignment": updated_assignment(), "context_ids": [], "tools": task["allowed_tools"]}]
        self._replies = [call("submit_plan", {"reply": "只调整 alpha 的费用，其余任务继续。" if actions else "开始按各自合同推进。",
                                               "actions": actions})]
        return await super().complete(messages)


async def demo(root, *, fake=False, model_factory=None, front_factory=None):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    fees = {"alpha": 7, "beta": 3}
    registry = tools(fees)
    with ContextStore(root / "contexts.db") as store, SQLiteTrace(root / "trace.db", "long-horizon") as trace:
        catalogs, heads = {}, {}
        for name, fee in fees.items():
            catalog = {}
            for label, line in {"fee": f"CURRENT TASK {name}: fee={fee}; only explicit user updates replace this fee.",
                "formula": "CURRENT formula: m01.py..m06.py export compute(x)=x*(module_index+1)+fee, index=1..6.",
                "domain": "CURRENT domain: all integer inputs, including negative and zero. Each module is independent."}.items():
                path = root / f"source-{name}-{label}"
                path.mkdir()
                archive = "\n".join(f"INACTIVE archival note {i:02}: obsolete candidate fee={i+30}; do not apply." for i in range(32))
                catalog[label] = store.create([{"role": "user", "content": line + "\n" + archive}], path)
            catalogs[name] = catalog
            heads[name] = store.compose(assignment(name), root / name, sources=catalog, entries=tuple(catalog),
                tools=("write_module", "check_" + name), required_verifiers=("check_" + name,),
                probe_enabled=True, trap_enabled=True)
        conversation = root / "conversation"
        conversation.mkdir()
        dialogue = Dialogue.create(store, "long-horizon", conversation, tasks=heads)
        worker = model_factory(store, catalogs) if model_factory else OfflineWorker(store, catalogs) if fake else real_model()
        front = front_factory(store, catalogs) if front_factory else OfflineFront([]) if fake else real_model()
        executor = Agent(worker, registry, BatchRunner(4), trace=trace, max_steps=80, max_retries=4)
        reactor = BoundaryReactor(store, dialogue, executor, front_model=front, workspace_pool=WorkspacePool(root / "pool"))
        reactor.receive("Both tasks are already queued using their individual contracts. "
            "Acknowledge with submit_plan actions=[]. The host starts them; do not change their execution.", message_id="start")
        changed, blocked_seen, isolation = False, False, None
        accepted, read_final = {"alpha": 0, "beta": 0}, set()
        checkpoint_requests = []
        completed_count, transport_failures = 0, 0
        for round_index in range(100):
            try:
                result = await reactor.step_all()
            except ModelTransportError:
                # Model failures release only their own untouched claim to READY.
                # Sibling steps have already settled. Process their durable events
                # before the next round, so a successful check is never lost/replayed.
                transport_failures += 1
                if transport_failures > 12:
                    raise
                result = {"state": "RUNNING"}
            tasks = {name: branch for name, branch in reactor._tasks()}
            completed = trace.of_kind("context_step")
            for event in completed[completed_count:]:
                step = event.payload
                name = next((name for name, branch in tasks.items() if branch.branch_id == step["branch_id"]), None)
                if name is None:
                    continue
                node = store.node(step["context_id"])
                results = [json.loads(message["content"]) for message in node["messages"] if message["role"] == "tool"]
                intent = store.node(node["parent"])["messages"]
                calls = intent[-1].get("tool_calls", []) if intent else []
                if not results or len(calls) != 1 or any(record.get("state") != "SUCCEEDED" for record in results):
                    continue
                function = calls[0]["function"]
                arguments = json.loads(function["arguments"])
                if function["name"] == "check_" + name:
                    index = arguments["index"]
                    if index == MODULES:
                        store.append(tasks[name].branch_id, [{"role": "user", "content": "All six modules accepted. Read current m06.py once, then finish."}])
                    elif name == "alpha" and index == 2 and not changed:
                        store.append(tasks[name].branch_id, [{"role": "user", "content":
                            "Before module 3 a business prerequisite is ambiguous: alpha's fee may change to 11. "
                            "Call trap_blocked ALONE to ask whether to keep 7 or use 11, citing the original fee source. Do not guess."}])
                    else:
                        store.append(tasks[name].branch_id, [{"role": "user", "content":
                            f"Module prefix 1..{index} accepted. Implement ONLY module {index+1}, then check_{name} ALONE with index={index+1}."}])
                    accepted[name] = index
                if function["name"] == "read_file" and arguments.get("path") == "m06.py":
                    read_final.add(name)
            completed_count = len(completed)
            from agent.traps import blocked
            blocker = blocked(store, tasks["alpha"].branch_id)
            blocked_seen |= blocker is not None
            if blocker and not changed:
                beta = store.branch(tasks["beta"].branch_id)
                receipt = store.db.execute("SELECT id FROM context_attestations WHERE branch=? ORDER BY rowid DESC",
                                           (beta.branch_id,)).fetchone()
                if receipt and store.attestation_status(receipt[0], store.capture_tree(beta.workspace))["status"] == "VALID":
                    beta_head, beta_tree = beta.head_id, store.capture_tree(beta.workspace)
                    reactor.receive("Resolve alpha's question: use fee 11 for ALL its modules, including modules 1 and 2. "
                        "Recompose ONLY alpha with an updated assignment. Keep beta's fee 3 and its work unchanged.", message_id="change-alpha")
                    fees["alpha"] = 11
                    for _ in range(5):
                        try:
                            applied = await reactor.sync_dialogue()
                            break
                        except ModelTransportError:
                            transport_failures += 1
                    else:
                        raise RuntimeError("front model repeatedly unavailable at the safe boundary")
                    if applied is None or set(applied["changes"]) != {"alpha"} or applied["changes"]["alpha"]["action"] != "recompose":
                        raise RuntimeError("front contact did not apply the required local recomposition")
                    current_beta = store.branch(beta.branch_id)
                    isolation = {"same_cursor": current_beta.branch_id == beta.branch_id,
                        "same_head": current_beta.head_id == beta_head, "same_tree": store.capture_tree(beta.workspace) == beta_tree,
                        "attestation": store.attestation_status(receipt[0], beta_tree)["status"]}
                    checkpoint_requests.append(len(trace.of_kind("model_request")))
                    changed = True
            if result["state"] in {"COMPLETE", "INCOMPLETE", "BLOCKED", "PENDING_INPUT"}:
                break
        else:
            raise RuntimeError("long-horizon round budget exhausted")
        if not changed or not blocked_seen or read_final != {"alpha", "beta"}:
            raise RuntimeError("incomplete probe/trap/recompose/module workflow")
        final = {}
        for name, branch in reactor._tasks():
            report = await BatchRunner(1).run([WorkspaceTools(registry, branch.workspace).build(
                "check_" + name, {"index": MODULES}, "independent-" + name)])
            record = report.records[0]
            final[name] = {"state": record.state.value, "cleanup": record.cleanup.value,
                "returncode": record.result.returncode, "branch_state": branch.state}
            passed = final[name] == {"state": "SUCCEEDED", "cleanup": "DONE", "returncode": 0, "branch_state": "COMPLETE"}
            trace.record("acceptance", check="independent-" + name, passed=passed)
            if not passed:
                raise RuntimeError(f"independent {name} acceptance failed: {final[name]}")
        if isolation != {"same_cursor": True, "same_head": True, "same_tree": True, "attestation": "VALID"}:
            raise RuntimeError(f"cross-task isolation failed: {isolation}")
        execution_events = [event for event in trace.events if not event.payload.get("dialogue_id")]
        summary = summarize(execution_events)
        output = {"mode": "fake" if fake else "real", "elapsed_seconds": time.monotonic() - started,
            "rounds": round_index + 1, "summary": summary, "regime_cache": summary["regime_cache"],
            "all_model_attempts": len(trace.of_kind("model_request")), "transport_failures": transport_failures,
            "trap_seen": blocked_seen,
            "recomposition_checkpoints": checkpoint_requests, "task_isolation": isolation,
            "supersedes_edges": store.db.execute("SELECT COUNT(*) FROM context_edges WHERE kind='SUPERSEDES'").fetchone()[0],
            "kernel_verified_evidence": [item for (raw,) in store.db.execute("SELECT messages FROM context_nodes")
                for message in json.loads(raw) if message.get("role") == "tool"
                for item in json.loads(message["content"]).get("evidence", []) if item.get("kernel_verified")],
            "independent_final_acceptance": final}
        (root / "workflow.json").write_text(json.dumps(output, ensure_ascii=False, indent=2))
        return output


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fake", action="store_true", help="Offline recorded FakeModel workflow")
    args = parser.parse_args()
    if not args.fake and not os.environ.get("NEARTOKEN_API_KEY"):
        parser.error("NEARTOKEN_API_KEY is absent; pass --fake for the complete offline workflow")
    root = Path(tempfile.mkdtemp(prefix="steward-long-horizon-"))
    print(root, flush=True)
    output = await demo(root, fake=args.fake)
    print(json.dumps({key: output[key] for key in ("mode", "elapsed_seconds", "all_model_attempts", "regime_cache",
        "task_isolation", "independent_final_acceptance")}, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
