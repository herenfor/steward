"""Deterministic verification evidence owned by ContextStore; no model or execution loop."""
import json
import uuid
from dataclasses import asdict

from agent_runtime.batch import CommandSpec, TaskSpec

from .packet import digest, encode
from .tools import ToolRegistry


def initialize(store):
    store.db.executescript("""
        CREATE TABLE IF NOT EXISTS context_edges (
            source TEXT NOT NULL REFERENCES context_nodes(id), target TEXT NOT NULL REFERENCES context_nodes(id),
            kind TEXT NOT NULL, PRIMARY KEY(source, target, kind));
        CREATE TABLE IF NOT EXISTS context_attestations (
            id TEXT PRIMARY KEY, branch TEXT NOT NULL REFERENCES context_branches(id),
            context TEXT NOT NULL REFERENCES context_nodes(id), tool TEXT NOT NULL,
            command_sha256 TEXT NOT NULL, tree_id TEXT NOT NULL REFERENCES artifact_trees(tree_id),
            constraints TEXT NOT NULL, state TEXT NOT NULL, cleanup TEXT, returncode INTEGER);
    """)
    columns = {row[1] for row in store.db.execute("PRAGMA table_info(context_views)")}
    if "required_verifiers" not in columns:
        store.db.execute("ALTER TABLE context_views ADD COLUMN required_verifiers TEXT NOT NULL DEFAULT '[]'")
        store.db.commit()


def supersede(store, source, target):
    if source != target:
        store.db.execute("INSERT OR IGNORE INTO context_edges VALUES (?, ?, 'SUPERSEDES')", (source, target))


def task_cursors(store, branch_id):
    """Handoff cursors belong to one task, including after a dialogue recomposition."""
    found, pending = {branch_id}, [branch_id]
    while pending:
        cursor = pending.pop()
        for source, target in store.db.execute(
                "SELECT source_cursor, target_cursor FROM context_handoffs WHERE source_cursor=? OR target_cursor=?",
                (cursor, cursor)):
            for value in (source, target):
                if value not in found:
                    found.add(value)
                    pending.append(value)
    return found


def task_intents(store, branch_id):
    cursors = task_cursors(store, branch_id)
    return {intent for intent, result in store.db.execute(
        "SELECT p.intent, a.result FROM dialogue_plans p JOIN dialogue_applications a ON a.plan=p.id")
        if any(change["execution_id"] in cursors and change["action"] in {"continue", "recompose"}
               for change in json.loads(result)["changes"].values())}


def is_superseded(store, context_id, branch_id):
    applicable = task_intents(store, branch_id)
    for (source,) in store.db.execute("SELECT source FROM context_edges WHERE target=? AND kind='SUPERSEDES'", (context_id,)):
        # A shared raw opinion can serve A and B. An edge from a B-only revision cannot retire A's requirements.
        applied = store.db.execute("SELECT 1 FROM dialogue_plans p JOIN dialogue_applications a ON a.plan=p.id WHERE p.intent=?",
                                   (source,)).fetchone()
        if not applied or source in applicable:
            return True
    return False


def constraints(store, branch_id):
    from .views import find_view
    branch, view = store.branch(branch_id), find_view(store, branch_id)
    ids = {branch.base_id}
    if view:
        ids.update(selection.context_id for selection in view.inputs)
        record = store.db.execute("SELECT configuration FROM context_handoffs WHERE target=?", (view.context_id,)).fetchone()
        if record:
            state = json.loads(record[0])["state"]
            ids.update(ref["context_id"] for key in ("goals", "constraints") for ref in state.get(key, []))
    reachable = {node["id"] for node in store.walk([branch.head_id])}
    ids.update(task_intents(store, branch_id) & reachable)
    return sorted(context for context in ids if not is_superseded(store, context, branch_id))


def status(store, attestation_id, current_tree_id):
    row = store.db.execute("SELECT tree_id, constraints, state, cleanup, returncode, branch FROM context_attestations WHERE id=?",
                           (attestation_id,)).fetchone()
    if row is None:
        raise KeyError("unknown attestation")
    tree, goals, state, cleanup, returncode, branch_id = row
    if state != "SUCCEEDED" or returncode != 0:
        return {"status": "FAILED", "reason": "execution_failed"}
    if cleanup != "DONE":
        return {"status": "FAILED", "reason": "cleanup_incomplete"}
    if tree != current_tree_id:
        return {"status": "STALE", "reason": "workspace_modified"}
    goals = set(json.loads(goals))
    reachable = {node["id"] for node in store.walk([store.branch(branch_id).head_id])}
    current = {intent for intent in task_intents(store, branch_id) & reachable
               if not is_superseded(store, intent, branch_id)}
    if any(is_superseded(store, goal, branch_id) for goal in goals) or not current <= goals:
        return {"status": "STALE", "reason": "constraint_superseded"}
    return {"status": "VALID", "reason": None}


def record(store, branch_id, context_id, tree, receipts):
    goals = encode(constraints(store, branch_id))
    for receipt in receipts:
        store.db.execute("INSERT INTO context_attestations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (uuid.uuid4().hex, branch_id, context_id, receipt["tool"], receipt["command_sha256"], tree,
             goals, receipt["state"], receipt["cleanup"], receipt["returncode"]))


def gate(store, branch_id, current_tree_id):
    from .views import find_view
    view = find_view(store, branch_id)
    rejected = []
    for tool in view.required_verifiers if view else ():
        ids = [row[0] for row in store.db.execute(
            "SELECT id FROM context_attestations WHERE branch=? AND tool=? ORDER BY rowid DESC", (branch_id, tool))]
        states = [status(store, key, current_tree_id) for key in ids]
        if not any(item["status"] == "VALID" for item in states):
            rejected.append({"tool": tool, **(states[0] if states else {"status": "MISSING", "reason": "missing"})})
    return rejected


class RecordingTools(ToolRegistry):
    """Observe the actual built command; verifier batches are isolated to bind their result safely."""
    def __init__(self, registry, calls):
        self.registry, self.calls, self.built = registry, calls, {}

    def names(self):
        return self.registry.names()

    def definitions(self):
        return self.registry.definitions()

    def build(self, name, arguments, task_id):
        spec = self.registry.build(name, arguments, task_id)
        if self.is_verifier(name):
            command = asdict(spec) if isinstance(spec, CommandSpec) else {"tool": name, "arguments": arguments}
            command.pop("task_id", None)
            self.built[task_id] = (name, digest(encode(command)))
            if len(self.calls) != 1:
                async def reject():
                    raise ValueError("verifier tools must run alone in a batch; run checks after modifications")
                return TaskSpec(task_id, reject, 5)
        return spec

    def receipts(self, report):
        return [{"tool": self.built[rec.task_id][0], "command_sha256": self.built[rec.task_id][1],
                 "state": rec.state.value, "cleanup": rec.cleanup.value if rec.cleanup else None,
                 "returncode": getattr(rec.result, "returncode", None)}
                for rec in report.records if rec.task_id in self.built]
