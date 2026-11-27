"""Apply scoped coordination proposals atomically at safe boundaries; no model is called here."""
import json
import shutil
from dataclasses import asdict
from pathlib import Path

from .context import ContextNotReady
from .dialogue_protocol import validate
from .dialogue_store import StaleIntent
from .handoff import ContinuationState, prepare_transfer
from .views import ContextSelection


def apply(dialogue, plan_id, *, workspaces=None, trace=None, required_verifiers=None):
    store, created = dialogue.store, []
    if required_verifiers is not None and not isinstance(required_verifiers, dict):
        raise ValueError("verification requirements must map recomposed task names to tool names")
    workspaces = {name: str(Path(path).resolve()) for name, path in (workspaces or {}).items()}
    try:
        with store.db:
            store.db.execute("UPDATE dialogue_threads SET revision=revision WHERE id=?", (dialogue.thread_id,))
            plan = dialogue.plan(plan_id)
            existing = store.db.execute("SELECT result FROM dialogue_applications WHERE plan=?", (plan_id,)).fetchone()
            if existing:
                result = json.loads(existing[0])
                if result["workspaces"] != workspaces:
                    raise ValueError("proposal already applied with different workspace allocations")
                if required_verifiers is not None and any(
                        list(names) != result.get("required_verifiers", {}).get(name, [])
                        for name, names in required_verifiers.items()):
                    raise ValueError("proposal already applied with different verification requirements")
                return result
            info = dialogue.info()
            if plan["revision"] != info["revision"] or plan_id != info["latest_plan"]:
                raise StaleIntent("proposal was superseded by newer input or another proposal")
            snapshot = dialogue.snapshot()
            tasks = {task["name"]: task for task in snapshot["tasks"]}
            for action in plan["actions"]:
                task = tasks[action["task"]]
                if action["expected_head"] != task["head_context_id"]:
                    raise StaleIntent("task advanced after proposal; refresh before applying")
                if task["state"] != "RUNNING" or not task["execution"] or task["execution"]["phase"] not in {"READY", "WAITING"}:
                    raise ContextNotReady("coordination requires RUNNING at a READY or WAITING boundary")
            validate({"reply": plan["reply"], "actions": plan["actions"]}, snapshot, dialogue.allowed(snapshot))
            needed = {action["task"] for action in plan["actions"] if action["action"] == "recompose"}
            if workspaces.keys() != needed:
                raise ValueError("allocate exactly one new workspace for each recompose action")
            if required_verifiers is not None and (not isinstance(required_verifiers, dict) or not required_verifiers.keys() <= needed):
                raise ValueError("verification requirements may only name recomposed tasks")
            requirements = {name: tuple((required_verifiers or {}).get(name, tasks[name].get("required_verifiers", ())))
                            for name in needed}
            from .attestation import supersede
            previous = list(store.db.execute(
                    "SELECT p.intent, p.body FROM dialogue_plans p JOIN dialogue_applications a ON a.plan=p.id "
                    "WHERE p.thread=? AND p.revision<? ORDER BY p.revision DESC", (dialogue.thread_id, plan["revision"])))
            changes = {}
            for action in plan["actions"]:
                source = store.branch(tasks[action["task"]]["execution_id"])
                if action["action"] in {"continue", "recompose"}:
                    for previous_intent, body in previous:
                        if any(old["task"] == action["task"] and old["action"] in {"continue", "recompose"}
                               for old in json.loads(body)["actions"]):
                            supersede(store, plan["intent_context_id"], previous_intent)
                            break
                    if action["action"] == "recompose":
                        supersede(store, plan["intent_context_id"], source.base_id)
                refs = tuple(dict.fromkeys([plan["intent_context_id"], plan["context_id"], *action["context_ids"]]))
                if action["action"] == "recompose":
                    target = Path(workspaces[action["task"]])
                    root, cursor, head = _recompose(store, source, target, action, plan, refs, requirements[action["task"]])
                    created.append(target)
                    store.db.execute("UPDATE dialogue_tasks SET cursor=? WHERE thread=? AND name=?",
                                     (cursor, dialogue.thread_id, action["task"]))
                    phase = "READY"
                else:
                    from .teamwork import guard_blind_sources
                    guard_blind_sources(store, source.base_id, refs)
                    messages = store.node(plan["intent_context_id"])["messages"] if action["action"] == "continue" else []
                    head = store._insert(messages, source.workspace, source.head_id, refs)
                    cursor, root = source.branch_id, source.base_id
                    phase = "WAITING" if action["action"] == "wait" else "READY"
                    store.db.execute("UPDATE context_branches SET head=? WHERE id=?", (head, cursor))
                    store.db.execute("UPDATE context_execution SET phase=? WHERE branch=?", (phase, cursor))
                store.db.execute("DELETE FROM dialogue_waits WHERE cursor=?", (source.branch_id,))
                if action["action"] in {"continue", "recompose"}:
                    store.db.execute("DELETE FROM context_blockers WHERE cursor=?", (source.branch_id,))
                    progress = store.execution(cursor)
                    if progress["next_step"] > progress["max_steps"]:
                        # A trap on the last available turn cannot replenish its budget.
                        store.db.execute("UPDATE context_branches SET state='INCOMPLETE' WHERE id=?", (cursor,))
                        store.db.execute("UPDATE context_execution SET phase='DONE' WHERE branch=?", (cursor,))
                        phase = "DONE"
                if phase == "WAITING":
                    store.db.execute("INSERT INTO dialogue_waits VALUES (?, ?, ?, ?)",
                                     (cursor, dialogue.thread_id, plan["intent_context_id"], plan_id))
                changes[action["task"]] = {"action": action["action"], "context_id": head,
                    "execution_id": cursor, "view_context_id": root, "phase": phase}
            result = {"plan_id": plan_id, "intent_context_id": plan["intent_context_id"], "reply": plan["reply"],
                      "changes": changes, "workspaces": workspaces}
            if any(requirements.values()):
                result["required_verifiers"] = {name: list(names) for name, names in requirements.items()}
            store.db.execute("INSERT INTO dialogue_applications VALUES (?, ?)", (plan_id, json.dumps(result)))
            from .capsule import freeze
            for change in changes.values():
                if change["action"] == "recompose":
                    freeze(store, change["view_context_id"])
            store.db.execute("UPDATE dialogue_threads SET handled=? WHERE id=?", (plan["revision"], dialogue.thread_id))
    except BaseException:
        for target in reversed(created):
            shutil.rmtree(target)
        raise
    # The application table is authoritative; a separate trace failure must not undo committed files.
    if trace is not None:
        trace.record("dialogue_applied", dialogue_id=dialogue.thread_id, plan_id=plan_id,
                     intent_context_id=plan["intent_context_id"], changes=changes)
    return result


def _recompose(store, source, target, action, plan, refs, required_verifiers=()):
    from .views import find_view
    source_view = find_view(store, source.branch_id)
    probe_enabled = source_view.probe_enabled if source_view else False
    ids = tuple(dict.fromkeys([source.head_id, *refs]))
    sources = {f"source{index}": context for index, context in enumerate(ids)}
    inputs = tuple(ContextSelection(context) for context in dict.fromkeys(
        [plan["intent_context_id"], *action["context_ids"]]))
    state = ContinuationState(goals=(ContextSelection(plan["intent_context_id"]),),
                              progress=(ContextSelection(source.head_id),))
    configuration = {"state": asdict(state), "assignment": action["assignment"], "intent": plan["intent_context_id"],
                     "interpretation": plan["context_id"], "sources": sources, "inputs": [asdict(ref) for ref in inputs],
                     "tools": action["tools"], "workspace": str(target)}
    if required_verifiers:
        configuration["required_verifiers"] = list(required_verifiers)
    if probe_enabled:
        configuration["probe_enabled"] = True
    root, cursor, head, artifacts = prepare_transfer(store, source, store.execution(source.branch_id), target,
        action["assignment"], sources, tuple(sources), inputs, action["tools"], required_verifiers,
        probe_enabled=probe_enabled)
    try:
        store.db.execute("INSERT INTO context_handoffs VALUES (?, ?, ?, ?, ?, ?)",
            (source.head_id, root, source.branch_id, cursor, json.dumps(configuration), json.dumps(artifacts)))
        store.db.execute("INSERT INTO dialogue_recompositions VALUES (?, ?, ?, ?)",
                         (root, plan["id"], plan["intent_context_id"], action["task"]))
        return root, cursor, head
    except BaseException:
        shutil.rmtree(target)
        raise
