"""持久化上下文图：共享不可变祖先，分支只追加自己的消息，合并保留来源。"""
from __future__ import annotations

import json
import shutil
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path

from . import message_blobs, snapshots


@dataclass(frozen=True)
class Branch:
    branch_id: str
    base_id: str
    head_id: str
    task: str
    workspace: Path | None
    state: str


class ContextNotReady(RuntimeError):
    """Context is stale, in flight, interrupted, or already stopped; never replay it."""


@dataclass(frozen=True)
class StepClaim:
    branch_id: str
    step: int
    failures: dict[str, int]
    max_steps: int
    max_retries: int
    head_id: str


class ContextStore:
    """一个进程写入；不可变节点共享存储，工作目录副本用于并行实现。"""

    def __init__(self, path: str | Path) -> None:
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA busy_timeout=5000")
        if str(path) not in {":memory:", ""}:
            self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS context_nodes (
                id TEXT PRIMARY KEY, parent TEXT REFERENCES context_nodes(id),
                messages TEXT NOT NULL, sources TEXT NOT NULL, workspace TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS context_branches (
                id TEXT PRIMARY KEY, base TEXT NOT NULL REFERENCES context_nodes(id),
                head TEXT NOT NULL REFERENCES context_nodes(id), task TEXT NOT NULL,
                workspace TEXT NOT NULL, state TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS context_decisions (
                base TEXT NOT NULL, sources TEXT NOT NULL, result TEXT NOT NULL REFERENCES context_nodes(id),
                PRIMARY KEY (base, sources));
            CREATE TABLE IF NOT EXISTS context_execution (
                branch TEXT PRIMARY KEY REFERENCES context_branches(id),
                next_step INTEGER NOT NULL, phase TEXT NOT NULL, failures TEXT NOT NULL,
                max_steps INTEGER NOT NULL, max_retries INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS context_continuations (
                decision TEXT PRIMARY KEY REFERENCES context_nodes(id),
                branch TEXT NOT NULL UNIQUE REFERENCES context_branches(id));
            CREATE TABLE IF NOT EXISTS context_views (
                root TEXT PRIMARY KEY REFERENCES context_nodes(id),
                cursor TEXT NOT NULL UNIQUE REFERENCES context_branches(id),
                catalog TEXT NOT NULL, entries TEXT NOT NULL, inputs TEXT NOT NULL, tools TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS context_view_offers (
                context TEXT PRIMARY KEY REFERENCES context_nodes(id), catalog TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS context_handoffs (
                source TEXT PRIMARY KEY REFERENCES context_nodes(id),
                target TEXT NOT NULL UNIQUE REFERENCES context_nodes(id),
                source_cursor TEXT NOT NULL REFERENCES context_branches(id),
                target_cursor TEXT NOT NULL UNIQUE REFERENCES context_branches(id),
                configuration TEXT NOT NULL, artifacts TEXT NOT NULL);
        """)
        from .dialogue_store import initialize
        initialize(self)
        from . import attestation, capsule
        snapshots.initialize(self)
        attestation.initialize(self)
        capsule.initialize(self)
        from . import probes
        probes.initialize(self)
        from . import traps
        traps.initialize(self)
        message_blobs.initialize(self)
        from . import claims, folding, teamwork
        claims.initialize(self)
        folding.initialize(self)
        teamwork.initialize(self)
        self.db.commit()

    def node(self, context_id: str) -> dict:
        row = self.db.execute("SELECT parent, messages, sources, workspace FROM context_nodes WHERE id=?",
                              (context_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown context: {context_id}")
        return {"id": context_id, "parent": row[0], "messages": message_blobs.hydrate(self, json.loads(row[1])),
                "sources": json.loads(row[2]), "workspace": row[3]}

    def _insert(self, messages: list[dict], workspace: Path | None, parent: str | None = None,
                sources: tuple[str, ...] = (), *, snapshot=True, inherited_tree=None) -> str:
        for source in sources:
            self.links(source)
        context_id = uuid.uuid4().hex
        self.db.execute("INSERT INTO context_nodes VALUES (?, ?, ?, ?, ?)", (
            context_id, parent, json.dumps(message_blobs.externalize(self, messages), ensure_ascii=False, allow_nan=False),
            json.dumps(sources), str(workspace.resolve()) if workspace is not None else ""))
        if snapshot:
            parent_tree = snapshots.tree_for(self, parent)
            if inherited_tree is not None:
                tree = snapshots.checkpoint(self, inherited_tree) if parent is None else inherited_tree
            else:
                tree = self._snapshot(workspace, parent_tree)
            snapshots.bind(self, context_id, tree, parent_tree)
        return context_id

    def _snapshot(self, workspace, parent_tree):
        if workspace is None:
            return parent_tree or snapshots.save_tree(self, [])
        return snapshots.capture(self, workspace, parent_tree=parent_tree)

    def capture_tree(self, workspace):
        return snapshots.capture(self, workspace)

    def node_tree(self, context_id):
        self.links(context_id)
        return snapshots.tree_for(self, context_id)

    def tree_diff(self, base_tree_id, head_tree_id):
        return snapshots.tree_diff(self, base_tree_id, head_tree_id)

    def file_history(self, path, *, head_id=None):
        path = snapshots.relative_path(path).as_posix()
        query = """SELECT c.context, c.path, c.kind, c.old_sha256, c.new_sha256
                   FROM context_file_changes c JOIN context_nodes n ON n.id=c.context WHERE c.path=?"""
        arguments = (path,)
        if head_id is not None:
            self.links(head_id)
            query = """WITH RECURSIVE lineage(id) AS (
                VALUES (?) UNION
                SELECT n.parent FROM context_nodes n JOIN lineage ON n.id=lineage.id WHERE n.parent IS NOT NULL
                UNION
                SELECT source.value FROM context_nodes n JOIN lineage ON n.id=lineage.id, json_each(n.sources) source
            ) """ + query + " AND c.context IN (SELECT id FROM lineage)"
            arguments = (head_id, path)
        keys = ("context_id", "path", "kind", "old_sha256", "new_sha256")
        return [dict(zip(keys, row)) for row in self.db.execute(query + " ORDER BY n.rowid DESC", arguments)]

    def causal_ledger(self, base_id, head_id):
        from .folding import causal_ledger
        return causal_ledger(self, base_id, head_id)

    def fold_epoch(self, context_id):
        from .folding import fold_epoch
        return fold_epoch(self, context_id)

    def record_claim(self, context_id, claim, *, files=(), constraints=()):
        from .claims import record
        return record(self, context_id, claim, files=files, constraints=constraints)

    def claim_status(self, claim_id, *, current_tree_id=None, branch_id=None):
        from .claims import status
        return status(self, claim_id, current_tree_id=current_tree_id, branch_id=branch_id)

    def claims_for(self, context_id):
        from .claims import for_context
        return for_context(self, context_id)

    def workspace_dirty(self, branch_id):
        branch = self.branch(branch_id)
        if branch.workspace is None:
            return []
        tree = self.node_tree(branch.head_id)
        if tree is None:
            raise ValueError("branch head has no immutable file snapshot")
        current = snapshots.scan_entries(self, branch.workspace) if branch.workspace.exists() else []
        return snapshots.diff_entries(snapshots.entries_for(self, tree), current)

    def restore_workspace(self, branch_id):
        branch = self.branch(branch_id)
        if branch.workspace is None:
            raise ValueError("branch has no physical workspace")
        tree = self.node_tree(branch.head_id)
        if tree is None:
            raise ValueError("branch head has no immutable file snapshot")
        return snapshots.materialize(self, tree, branch.workspace, clean=True)

    def attestation_status(self, attestation_id, current_tree_id):
        from .attestation import status
        return status(self, attestation_id, current_tree_id)

    def links(self, context_id: str) -> dict:
        """Graph traversal does not load message bodies."""
        row = self.db.execute("SELECT parent, sources, workspace FROM context_nodes WHERE id=?",
                              (context_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown context: {context_id}")
        return {"id": context_id, "parent": row[0], "sources": json.loads(row[1]), "workspace": row[2]}

    def walk(self, roots):
        pending, seen = list(roots), set()
        while pending:
            context_id = pending.pop()
            if context_id in seen:
                continue
            seen.add(context_id)
            node = self.links(context_id)
            yield node
            pending.extend(node["sources"])
            if node["parent"]:
                pending.append(node["parent"])

    def compose(self, task, workspace=None, *, base_context=None, sources=None, entries=(), inputs=(), tools=(), required_verifiers=(), probe_enabled=False, trap_enabled=False):
        from .views import compose
        return compose(self, task, workspace, sources={} if sources is None else sources,
                       entries=entries, inputs=inputs, tools=tools, required_verifiers=required_verifiers,
                       probe_enabled=probe_enabled, trap_enabled=trap_enabled, base_context=base_context)

    def view(self, context_id):
        from .views import load_view
        return load_view(self, context_id)

    def handoff(self, context_id, workspace, *, state, sources=None, entries=(), inputs=(), tools=(), required_verifiers=None, probe_enabled=False, trap_enabled=None):
        from .handoff import transfer
        return transfer(self, context_id, workspace, state=state, sources=sources,
                        entries=entries, inputs=inputs, tools=tools, required_verifiers=required_verifiers,
                        probe_enabled=probe_enabled, trap_enabled=trap_enabled)

    def active_head(self, context_id):
        from .probes import active_head
        return active_head(self, context_id)

    def handoff_record(self, context_id):
        from .handoff import record
        return record(self, context_id)

    def attach_context(self, context_id, source):
        from .views import attach
        return attach(self, context_id, source, during_step=False)

    def offer_sources(self, context_id, sources):
        from .views import offer
        return offer(self, context_id, sources)

    def execution_context(self, cursor_id):
        from .probes import ProbeContext, probe
        if probe(self, cursor_id):
            return ProbeContext(self, cursor_id)
        from .views import ViewContext, find_view
        view = find_view(self, cursor_id)
        return ViewContext(self, view) if view else BranchContext(self, cursor_id)

    def create(self, messages: list[dict], workspace: str | Path) -> str:
        path = Path(workspace).resolve(strict=True)
        if not path.is_dir():
            raise ValueError("workspace must be a directory")
        with self.db:
            return self._insert(messages, path)

    def history(self, context_id: str, *, stop_at: str | None = None) -> list[dict]:
        """显式读取消息链；模型分支在共同基线处停止，诊断工具可读取全链。"""
        groups = []
        while context_id is not None and context_id != stop_at:
            node = self.node(context_id)
            groups.append(node["messages"])
            context_id = node["parent"]
        return [message for group in reversed(groups) for message in group]

    def advance(self, context_id: str, messages: list[dict], *, workspace: str | Path | None = None) -> str:
        """把人工答复或新证据纳入下一版；文件基线需要调用者显式选择。"""
        node = self.node(context_id)
        selected = workspace if workspace is not None else node["workspace"]
        path = Path(selected).resolve(strict=True) if selected else None
        if path is not None and not path.is_dir():
            raise ValueError("workspace must be a directory")
        with self.db:
            return self._insert(messages, path, context_id)

    def branch(self, branch_id: str) -> Branch:
        row = self.db.execute("SELECT id, base, head, task, workspace, state FROM context_branches WHERE id=?",
                              (branch_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown branch: {branch_id}")
        return Branch(*row[:4], Path(row[4]) if row[4] else None, row[5])

    def _copy_workspace(self, base_id: str, task: str, workspace: str | Path) -> Path:
        workspace_path = self.links(base_id)["workspace"]
        source = Path(workspace_path) if workspace_path else None
        active = self.db.execute("SELECT state FROM context_branches WHERE workspace=?", (workspace_path,)).fetchone() if source else None
        if active and active[0] in {"RUNNING", "UNKNOWN"}:
            raise ValueError("cannot fork a running or unknown workspace")
        target = Path(workspace).resolve()
        if source is not None and (source == target or source in target.parents or target in source.parents):
            raise ValueError("branch workspace must be outside the baseline workspace")
        if not task.strip():
            raise ValueError("branch task must not be empty")
        for (existing,) in self.db.execute("SELECT workspace FROM context_branches WHERE workspace<>''"):
            path = Path(existing)
            if path == target or path in target.parents or target in path.parents:
                raise ValueError("branch workspaces must not overlap")
        target.mkdir(parents=True)
        try:
            if source is None:
                snapshots.materialize(self, self.node_tree(base_id), target)
            else:
                from .artifacts import copy_workspace
                copy_workspace(source, target)
        except BaseException:
            shutil.rmtree(target)
            raise
        return target

    def fork(self, base_id: str, task: str, workspace: str | Path) -> str:
        target = self._copy_workspace(base_id, task, workspace)
        try:
            with self.db:
                head = self._insert([], target, base_id)
                branch_id = self._bind(head, base_id, task, target)
        except BaseException:
            shutil.rmtree(target)
            raise
        return branch_id

    def _bind(self, head_id, base_id, task, workspace):
        """One lightweight execution cursor, shared by branch, continuation and composition APIs."""
        cursor_id = uuid.uuid4().hex
        self.db.execute("INSERT INTO context_branches VALUES (?, ?, ?, ?, ?, 'PENDING')",
                        (cursor_id, base_id, head_id, task, str(workspace) if workspace is not None else ""))
        return cursor_id

    def is_continuation(self, branch_id: str) -> bool:
        return self.db.execute("SELECT 1 FROM context_continuations WHERE branch=?", (branch_id,)).fetchone() is not None

    def continue_from(self, decision_id: str, task: str, workspace: str | Path) -> str:
        """Bind a committed continue node to one execution cursor, without copying its messages."""
        target = Path(workspace).resolve()
        copied = False
        try:
            with self.db:
                self.db.execute("UPDATE context_decisions SET result=result WHERE result=?", (decision_id,))
                existing = self.db.execute("SELECT branch FROM context_continuations WHERE decision=?",
                                           (decision_id,)).fetchone()
                if existing:
                    cursor = self.branch(existing[0])
                    if cursor.task != task or cursor.workspace != target:
                        raise ValueError("decision already bound to another task or workspace")
                    return cursor.head_id
                committed = self.db.execute("SELECT 1 FROM context_decisions WHERE result=?", (decision_id,)).fetchone()
                node = self.node(decision_id)
                if not committed or json.loads(node["messages"][0]["content"])["action"] != "continue":
                    raise ValueError("only a committed continue decision can start continuation")
                self._copy_workspace(decision_id, task, target)
                copied = True
                cursor_id = self._bind(decision_id, decision_id, task, target)
                self.db.execute("INSERT INTO context_continuations VALUES (?, ?)", (decision_id, cursor_id))
            return decision_id
        except BaseException:
            if copied:
                shutil.rmtree(target)
            raise

    def start(self, branch_id: str) -> None:
        with self.db:
            changed = self.db.execute("UPDATE context_branches SET state='RUNNING' "
                                      "WHERE id=? AND state='PENDING'", (branch_id,)).rowcount
            if changed != 1:
                raise ValueError("branch already started; interrupted work is never replayed")

    def branch_at(self, context_id: str) -> Branch:
        row = self.db.execute("SELECT id FROM context_branches WHERE head=?", (context_id,)).fetchone()
        if row is None:
            raise ContextNotReady("context is not a current branch head; stale contexts are never replayed")
        return self.branch(row[0])

    def execution(self, branch_id: str) -> dict | None:
        row = self.db.execute("SELECT next_step, phase, failures, max_steps, max_retries "
                              "FROM context_execution WHERE branch=?", (branch_id,)).fetchone()
        return (dict(next_step=row[0], phase=row[1], failures=json.loads(row[2]),
                     max_steps=row[3], max_retries=row[4]) if row else None)

    def claim_step(self, context_id: str, max_steps: int, max_retries: int) -> StepClaim:
        if max_steps < 1 or max_retries < 0:
            raise ValueError("invalid step or retry budget")
        with self.db:
            # Acquire SQLite's write lock before reading the cursor (also across store instances).
            self.db.execute("UPDATE context_branches SET state=state WHERE head=?", (context_id,))
            branch = self.branch_at(context_id)
            progress = self.execution(branch.branch_id)
            if branch.state == "PENDING" and progress is None:
                head = self._insert([{"role": "user", "content": branch.task}],
                                    branch.workspace, branch.head_id)
                self.db.execute("UPDATE context_branches SET state='RUNNING', head=? WHERE id=?",
                                (head, branch.branch_id))
                self.db.execute("INSERT INTO context_execution VALUES (?, 1, 'ACTIVE', '{}', ?, ?)",
                                (branch.branch_id, max_steps, max_retries))
                return StepClaim(branch.branch_id, 1, {}, max_steps, max_retries, head)
            if branch.state != "RUNNING" or progress is None or progress["phase"] != "READY":
                raise ContextNotReady("branch is stopped, active or interrupted; automatic replay is forbidden")
            self.db.execute("UPDATE context_execution SET phase='ACTIVE' WHERE branch=?",
                            (branch.branch_id,))
            return StepClaim(branch.branch_id, progress["next_step"], progress["failures"],
                             progress["max_steps"], progress["max_retries"], branch.head_id)

    def release_model_step(self, claim: StepClaim) -> None:
        """A caught transport failure is safe only while no new tool intent has been appended."""
        with self.db:
            changed = self.db.execute("UPDATE context_execution SET phase='READY' "
                "WHERE branch=? AND phase='ACTIVE' AND next_step=? AND EXISTS "
                "(SELECT 1 FROM context_branches WHERE id=? AND head=? AND state='RUNNING')",
                (claim.branch_id, claim.step, claim.branch_id, claim.head_id)).rowcount
            if changed != 1:
                raise ContextNotReady("cannot release a step after its context or execution phase changed")

    def complete_step(self, claim: StepClaim, messages: list[dict], failures: dict,
                      *, done: bool, attestations=(), probe_action=None, trap_action=None) -> Branch:
        with self.db:
            branch = self.branch(claim.branch_id)
            progress = self.execution(claim.branch_id)
            if (branch.state != "RUNNING" or progress is None or progress["phase"] != "ACTIVE"
                    or progress["next_step"] != claim.step):
                raise ContextNotReady("step no longer owns the branch")
            from . import probes
            if probe_action and probe_action["kind"] == "spawn":
                probes.push(self, claim, probe_action, failures)
                return self.branch(claim.branch_id)
            is_probe = probes.probe(self, claim.branch_id) is not None
            if is_probe and done:
                messages = [*messages, {"role": "user", "content": "Use return_probe alone with conclusion and evidence to return to the parent."}]
                done = False
            from .attestation import gate, record
            parent_tree = snapshots.tree_for(self, branch.head_id)
            tree = self._snapshot(branch.workspace, parent_tree)
            rejected = gate(self, claim.branch_id, tree) if done and not is_probe else []
            if rejected:
                messages = [*messages, {"role": "user", "content": json.dumps({
                    "type": "verification_gate_rejected", "missing_or_stale": rejected}, ensure_ascii=False)}]
                done = False
            if trap_action:
                # Replace the validation acknowledgement with the committed suspension.
                messages = [{"role": "tool", "tool_call_id": trap_action["call_id"],
                    "content": json.dumps({"state": "WAITING", **{k: v for k, v in trap_action.items()
                        if k != "call_id"}}, ensure_ascii=False)}]
            head = self._insert(messages, branch.workspace, branch.head_id, snapshot=False)
            snapshots.bind(self, head, tree, parent_tree)
            record(self, claim.branch_id, head, tree, attestations)
            state = ("RUNNING" if trap_action else "COMPLETE" if done or probe_action else
                     "INCOMPLETE" if claim.step >= claim.max_steps else "RUNNING")
            self.db.execute("UPDATE context_branches SET head=?, state=? WHERE id=?",
                            (head, state, claim.branch_id))
            self.db.execute("UPDATE context_execution SET next_step=?, phase=?, failures=? WHERE branch=?",
                            (claim.step + 1, "READY" if state == "RUNNING" else "DONE",
                             json.dumps(failures), claim.branch_id))
            if is_probe and state in {"COMPLETE", "INCOMPLETE"}:
                probes.pop(self, claim.branch_id, probe_action)
            if trap_action:
                from .traps import suspend
                suspend(self, claim, head, trap_action)
        return self.branch(claim.branch_id)

    def append(self, branch_id: str, messages: list[dict]) -> str:
        branch = self.branch(branch_id)
        if branch.state != "RUNNING":
            raise ValueError("only a running branch can append context")
        progress = self.execution(branch_id)
        if progress and progress["phase"] == "PROBING":
            raise ContextNotReady("parent is parked at its probe anchor")
        with self.db:
            inherited = snapshots.tree_for(self, branch.head_id) if progress and progress["phase"] == "ACTIVE" else None
            head = self._insert(messages, branch.workspace, branch.head_id, inherited_tree=inherited)
            self.db.execute("UPDATE context_branches SET head=? WHERE id=?", (head, branch_id))
        return head

    def finish(self, branch_id: str, state: str) -> None:
        if state not in {"COMPLETE", "INCOMPLETE", "UNKNOWN"}:
            raise ValueError("invalid branch outcome")
        with self.db:
            if state != "UNKNOWN" and self.branch(branch_id).state == "RUNNING":
                branch = self.branch(branch_id)
                parent_tree = snapshots.tree_for(self, branch.head_id)
                tree = self._snapshot(branch.workspace, parent_tree)
                if parent_tree != tree:
                    head = self._insert([], branch.workspace, branch.head_id, snapshot=False)
                    snapshots.bind(self, head, tree, parent_tree)
                    self.db.execute("UPDATE context_branches SET head=? WHERE id=?", (head, branch_id))
            changed = self.db.execute("UPDATE context_branches SET state=? WHERE id=? AND state='RUNNING'",
                                      (state, branch_id)).rowcount
            if changed != 1:
                raise ValueError("branch is not running")
            self.db.execute("UPDATE context_execution SET phase=? WHERE branch=?",
                            ("UNKNOWN" if state == "UNKNOWN" else "DONE", branch_id))

    def decision(self, base_id: str, sources: tuple[str, ...]) -> str | None:
        key = json.dumps(sorted(sources))
        row = self.db.execute("SELECT result FROM context_decisions WHERE base=? AND sources=?",
                              (base_id, key)).fetchone()
        return row[0] if row else None

    def converge(self, base_id: str, sources: tuple[str, ...], decision: dict) -> str:
        base = self.node(base_id)
        # 新的活跃历史只带决策；完整原始分支仍通过 sources 可达，不拼接全部历史。
        message = {"role": "assistant", "content": json.dumps(decision, ensure_ascii=False)}
        with self.db:
            context_id = self._insert([message], Path(base["workspace"]) if base["workspace"] else None, base_id, sources)
            self.db.execute("INSERT INTO context_decisions VALUES (?, ?, ?)",
                             (base_id, json.dumps(sorted(sources)), context_id))
            return context_id

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> ContextStore:
        return self

    def __exit__(self, *args) -> None:
        self.close()


class BranchContext:
    """一次执行绑定的轻量视图；不拥有模型、执行器或独立 agent 循环。"""

    def __init__(self, store: ContextStore, branch_id: str) -> None:
        self.store, self.branch_id = store, branch_id

    def messages(self) -> list[dict]:
        return [message for message, _ in self.message_parts()]

    def message_parts(self):
        branch = self.store.branch(self.branch_id)
        groups, head = [], branch.head_id
        while head is not None and head != branch.base_id:
            node = self.store.node(head)
            groups.append([(message, {"kind": "trajectory", "context_id": head, "message_index": index})
                           for index, message in enumerate(node["messages"])])
            head = node["parent"]
        return [part for group in reversed(groups) for part in group]

    def reference(self) -> dict:
        branch = self.store.branch(self.branch_id)
        return {"role": "system", "content": json.dumps({
            "branch_id": branch.branch_id, "base_context_id": branch.base_id,
            "source_context_ids": self.store.links(branch.base_id)["sources"],
            "read": "Use read_context to inspect nodes; follow parent and sources when needed.",
        })}

    def append(self, messages: list[dict]) -> None:
        self.store.append(self.branch_id, messages)
