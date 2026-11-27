"""Single-level call frames over existing cursors and step transactions; no model loop."""
import json

from .context import BranchContext, ContextNotReady
from .model import _reject_constant
from .packet import digest, encode

READ_TOOLS = {"read_context", "read_file", "list_sources", "attach_context"}


def initialize(store):
    # Legacy cursors had a workspace UNIQUE constraint. Only probes may now share one;
    # ordinary fork/compose overlap checks remain in their existing entry points.
    indexes = list(store.db.execute("PRAGMA index_list(context_branches)"))
    if any(row[2] and [item[0] for item in store.db.execute("SELECT name FROM pragma_index_info(?)", (row[1],))] == ["workspace"] for row in indexes):
        store.db.commit()
        store.db.execute("PRAGMA foreign_keys=OFF")
        try:
            with store.db:
                store.db.execute("BEGIN IMMEDIATE")
                store.db.execute("CREATE TABLE context_branches_stage3 (id TEXT PRIMARY KEY, "
                    "base TEXT NOT NULL REFERENCES context_nodes(id), head TEXT NOT NULL REFERENCES context_nodes(id), "
                    "task TEXT NOT NULL, workspace TEXT NOT NULL, state TEXT NOT NULL)")
                store.db.execute("INSERT INTO context_branches_stage3 SELECT * FROM context_branches")
                store.db.execute("DROP TABLE context_branches")
                store.db.execute("ALTER TABLE context_branches_stage3 RENAME TO context_branches")
                if list(store.db.execute("PRAGMA foreign_key_check")):
                    raise ValueError("probe cursor migration violated graph references")
        finally:
            store.db.execute("PRAGMA foreign_keys=ON")
    columns = {row[1] for row in store.db.execute("PRAGMA table_info(context_views)")}
    if "probe_enabled" not in columns:
        store.db.execute("ALTER TABLE context_views ADD COLUMN probe_enabled INTEGER NOT NULL DEFAULT 0")
    store.db.execute("""CREATE TABLE IF NOT EXISTS context_probes (
        probe_cursor TEXT PRIMARY KEY REFERENCES context_branches(id),
        parent_cursor TEXT NOT NULL REFERENCES context_branches(id),
        anchor_head TEXT NOT NULL REFERENCES context_nodes(id), goal TEXT NOT NULL,
        allowed_tools TEXT NOT NULL, call_id TEXT NOT NULL,
        result_context TEXT REFERENCES context_nodes(id))""")
    store.db.commit()


def probe(store, cursor):
    row = store.db.execute("SELECT * FROM context_probes WHERE probe_cursor=?", (cursor,)).fetchone()
    return dict(zip(("probe_cursor", "parent_cursor", "anchor_head", "goal", "allowed_tools", "call_id", "result_context"), row)) if row else None


def active_head(store, context_id):
    row = store.db.execute("SELECT cursor FROM context_views WHERE root=? OR cursor=?", (context_id, context_id)).fetchone()
    cursor = row[0] if row else context_id if store.db.execute(
        "SELECT 1 FROM context_branches WHERE id=?", (context_id,)).fetchone() else store.branch_at(context_id).branch_id
    state = store.execution(cursor)
    if state and state["phase"] == "PROBING":
        child = store.db.execute("SELECT probe_cursor FROM context_probes WHERE parent_cursor=? AND result_context IS NULL", (cursor,)).fetchone()
        if not child:
            raise ContextNotReady("probing cursor has no unresolved frame")
        cursor = child[0]
    return store.branch(cursor).head_id


def validate_spawn(store, view, registry, arguments):
    if probe(store, view.execution_id):
        raise PermissionError("nested spawn_probe is forbidden")
    if arguments.keys() - {"goal", "tools", "max_steps"}:
        raise ValueError("unexpected spawn_probe arguments")
    goal, tools, maximum = arguments.get("goal"), arguments.get("tools", []), arguments.get("max_steps", 6)
    if not isinstance(goal, str) or not goal.strip():
        raise ValueError("probe goal must be nonempty")
    if (not isinstance(tools, list) or any(not isinstance(name, str) for name in tools)
            or len(tools) != len(set(tools)) or not set(tools) <= set(view.tools)):
        raise PermissionError("probe tools must be distinct tools selected by the parent")
    if any(not registry.is_verifier(name) for name in tools):
        raise PermissionError("probe cannot authorize non-verifier write tools")
    progress = store.execution(view.execution_id)
    remaining = progress["max_steps"] - progress["next_step"]
    if remaining < 2 or type(maximum) is not int or not 1 <= maximum <= remaining:
        raise ValueError("probe budget must fit remaining parent steps, with room for parent continuation")
    controls = {"return_probe"}
    if store.branch(view.execution_id).workspace is None:
        controls.add("workspace_diff")
    return {"kind": "spawn", "goal": goal, "allowed_tools": sorted(READ_TOOLS | set(tools) | controls), "max_steps": maximum}


def _message_text(node, index):
    if type(index) is not int or not 0 <= index < len(node["messages"]):
        raise ValueError("probe evidence message_index does not exist")
    message = dict(node["messages"][index])
    content = message.get("content")
    if message.get("role") == "tool" and isinstance(content, str):
        try:
            message["content"] = json.loads(content, parse_constant=_reject_constant)
        except (ValueError, TypeError):
            pass
        return json.dumps(message, ensure_ascii=False)
    if isinstance(content, str) and not message.get("tool_calls"):
        return content
    return json.dumps(message, ensure_ascii=False)


def _extract_slice(full_text, item):
    lines = full_text.splitlines(keepends=True)
    if {"start_line", "end_line"} & set(item):
        start, end = item.get("start_line", 1), item.get("end_line", item.get("start_line", 1))
        if (type(start) is not int or type(end) is not int or start < 1 or end < start
                or (lines and start > len(lines)) or (not lines and start != 1)):
            raise ValueError("probe evidence line bounds are invalid or outside the source text")
        excerpt = "".join(lines[start - 1:end]).rstrip("\r\n")
        if len(excerpt) > 600:
            raise ValueError("probe evidence line excerpt exceeds 600 characters; narrow start_line..end_line")
        return {"start_line": start, "end_line": min(end, max(1, len(lines))), "total_lines": len(lines),
                "kernel_excerpt": excerpt, "excerpt_sha256": digest(excerpt),
                "total_chars": len(full_text), "kernel_verified": True}
    offset, limit = item.get("offset", 0), item.get("limit", 400)
    if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 600:
        raise ValueError("probe evidence excerpt requires offset>=0 and 1<=limit<=600")
    if offset >= len(full_text) and not (len(full_text) == 0 and offset == 0):
        raise ValueError("probe evidence excerpt offset is outside the source text")
    excerpt = full_text[offset:offset + limit]
    return {"offset": offset, "limit": limit, "kernel_excerpt": excerpt,
            "excerpt_sha256": digest(excerpt), "total_chars": len(full_text), "kernel_verified": True}


def validate_return(store, cursor, arguments):
    if not probe(store, cursor):
        raise PermissionError("return_probe is only available inside a probe frame")
    if arguments.keys() != {"conclusion", "evidence"}:
        raise ValueError("return_probe requires conclusion and evidence")
    conclusion, evidence = arguments["conclusion"], arguments["evidence"]
    if not isinstance(conclusion, str) or not conclusion.strip() or len(conclusion) > 1000:
        raise ValueError("probe conclusion must contain 1..1000 characters")
    return {"kind": "return", "conclusion": conclusion,
            "evidence": validate_evidence(store, cursor, evidence)}


def validate_evidence(store, cursor, evidence, *, required=True):
    """Resolve attached immutable originals for probe returns and parent blockers."""
    if not isinstance(evidence, list) or (required and not evidence):
        raise ValueError("probe requires at least one original evidence reference")
    allowed = {node["id"] for node in store.walk([store.branch(cursor).head_id])}
    normalized = []
    from .snapshots import read_file
    slice_keys = {"offset", "limit", "start_line", "end_line"}
    for item in evidence:
        keys = set(item) if isinstance(item, dict) else set()
        if (not isinstance(item, dict) or "context_id" not in keys
                or len(keys & {"message_index", "path"}) != 1
                or keys - ({"context_id", "message_index", "path"} | slice_keys)
                or (keys & {"offset", "limit"} and keys & {"start_line", "end_line"})
                or not isinstance(item["context_id"], str) or item["context_id"] not in allowed):
            raise ValueError("probe evidence must reference an attached original message or snapshot file")
        context_id = item["context_id"]
        if "path" in item:
            payload, metadata = read_file(store, context_id, item["path"])
            full_text = payload.decode("utf-8")
            entry = {"context_id": context_id, "path": item["path"], **metadata}
        else:
            index = item["message_index"]
            full_text = _message_text(store.node(context_id), index)
            entry = {"context_id": context_id, "message_index": index}
        if keys & slice_keys:
            entry.update(_extract_slice(full_text, item))
        normalized.append(entry)
    return normalized


def push(store, claim, action, failures):
    parent = store.branch(claim.branch_id)
    anchor = parent.head_id  # assistant intent was persisted before executing tools
    root = store._insert([], parent.workspace, anchor)
    child = store._bind(root, root, action["goal"], parent.workspace)
    store.db.execute("UPDATE context_branches SET state='RUNNING' WHERE id=?", (child,))
    store.db.execute("INSERT INTO context_execution VALUES (?, 1, 'READY', '{}', ?, ?)",
                     (child, action["max_steps"], claim.max_retries))
    store.db.execute("INSERT INTO context_probes VALUES (?, ?, ?, ?, ?, ?, NULL)",
                     (child, claim.branch_id, anchor, action["goal"], encode(action["allowed_tools"]), action["call_id"]))
    store.db.execute("UPDATE context_execution SET next_step=?, phase='PROBING', failures=? WHERE branch=?",
                     (claim.step + 1, encode(failures), claim.branch_id))


def pop(store, cursor, action):
    frame, child = probe(store, cursor), store.branch(cursor)
    parent = store.branch(frame["parent_cursor"])
    progress, used = store.execution(parent.branch_id), store.execution(cursor)["next_step"] - 1
    if progress["phase"] != "PROBING" or parent.head_id != frame["anchor_head"] or frame["result_context"]:
        raise ContextNotReady("probe no longer owns parent anchor")
    result = {"state": child.state, "probe_head_id": child.head_id, "steps": used}
    if action:
        result.update(conclusion=action["conclusion"], evidence=action["evidence"])
    else:
        result["error"] = "probe step budget exhausted without return_probe"
    head = store._insert([{"role": "tool", "tool_call_id": frame["call_id"], "content": encode(result)}],
                         parent.workspace, parent.head_id, sources=(child.head_id,))
    next_step = progress["next_step"] + used
    state = "RUNNING" if next_step <= progress["max_steps"] else "INCOMPLETE"
    store.db.execute("UPDATE context_branches SET head=?, state=? WHERE id=?", (head, state, parent.branch_id))
    store.db.execute("UPDATE context_execution SET next_step=?, phase=? WHERE branch=?",
                     (next_step, "READY" if state == "RUNNING" else "DONE", parent.branch_id))
    store.db.execute("UPDATE context_probes SET result_context=? WHERE probe_cursor=?", (head, cursor))


class ProbeContext(BranchContext):
    def request_parts(self):
        from .views import ViewContext, find_view
        frame = probe(self.store, self.branch_id)
        parent = find_view(self.store, frame["parent_cursor"])
        parts = ViewContext(self.store, parent, head_id=frame["anchor_head"]).request_parts()
        entry = {"type": "probe_frame", "goal": frame["goal"], "allowed_tools": json.loads(frame["allowed_tools"]),
                 "instruction": "Temporary read-only investigation frame. Tool declarations are unchanged; execution permissions are narrowed. "
                    "Do not implement or nest probes. Finish by calling return_probe ALONE with a conclusion of at most 1000 characters "
                    "and original evidence references. Prefer passing start_line and end_line (1-based inclusive, <=600 chars) on each "
                    "evidence item so the kernel attaches an unbroken kernel_verified verbatim excerpt without counting character offsets."}
        return [*parts, ({"role": "tool", "tool_call_id": frame["call_id"], "content": encode(entry)},
                         {"kind": "probe_entry", "context_id": frame["anchor_head"]}), *self.message_parts()]

    @property
    def packet_policy(self):
        from .views import find_view
        return "stable_prefix_v2" if find_view(self.store, self.branch_id).capsule is not None else "stable_prefix_v1"


def request_regime(store, cursor):
    branch, progress = store.branch(cursor), store.execution(cursor)
    frame = probe(store, cursor)
    if frame:
        return "probe_enter" if progress["next_step"] == 1 else "steady_step"
    from .folding import pending_regime
    if pending_regime(store, cursor, branch.head_id):
        return "epoch_fold"
    # A resumed parent may have many previous steps; inspect its last actual frame result.
    head = branch.head_id
    while head != branch.base_id:
        node = store.node(head)
        if node["messages"]:
            returned = store.db.execute("SELECT 1 FROM context_probes WHERE parent_cursor=? AND result_context=?",
                                        (cursor, head)).fetchone()
            return "probe_return" if returned else "steady_step" if node["parent"] != branch.base_id else _initial_regime(store, cursor)
        head = node["parent"]
    return _initial_regime(store, cursor)


def _initial_regime(store, cursor):
    return "recompose_boot" if store.db.execute("SELECT 1 FROM context_handoffs WHERE target_cursor=?", (cursor,)).fetchone() else "cold_init"
