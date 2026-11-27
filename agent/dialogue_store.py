"""Durable user utterances, scoped task bindings and immutable coordination proposals."""
from __future__ import annotations

import json
import uuid
from pathlib import Path


def initialize(store):
    store.db.executescript("""
        CREATE TABLE IF NOT EXISTS dialogue_threads (
            id TEXT PRIMARY KEY, workspace TEXT NOT NULL, revision INTEGER NOT NULL,
            handled INTEGER NOT NULL, latest_plan TEXT);
        CREATE TABLE IF NOT EXISTS dialogue_tasks (
            thread TEXT NOT NULL REFERENCES dialogue_threads(id), name TEXT NOT NULL,
            cursor TEXT NOT NULL REFERENCES context_branches(id), tools TEXT NOT NULL,
            PRIMARY KEY(thread, name), UNIQUE(thread, cursor));
        CREATE TABLE IF NOT EXISTS dialogue_sources (
            thread TEXT NOT NULL REFERENCES dialogue_threads(id), name TEXT NOT NULL,
            context TEXT NOT NULL REFERENCES context_nodes(id), PRIMARY KEY(thread, name));
        CREATE TABLE IF NOT EXISTS dialogue_entries (
            thread TEXT NOT NULL REFERENCES dialogue_threads(id), seq INTEGER NOT NULL,
            message_id TEXT NOT NULL, context TEXT NOT NULL UNIQUE REFERENCES context_nodes(id),
            revision INTEGER NOT NULL, PRIMARY KEY(thread, seq), UNIQUE(thread, message_id));
        CREATE TABLE IF NOT EXISTS dialogue_plans (
            id TEXT PRIMARY KEY, thread TEXT NOT NULL REFERENCES dialogue_threads(id), revision INTEGER NOT NULL,
            intent TEXT NOT NULL REFERENCES context_nodes(id), context TEXT NOT NULL REFERENCES context_nodes(id),
            snapshot TEXT NOT NULL, body TEXT NOT NULL, UNIQUE(thread, revision, snapshot));
        CREATE TABLE IF NOT EXISTS dialogue_applications (
            plan TEXT PRIMARY KEY REFERENCES dialogue_plans(id), result TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS dialogue_waits (
            cursor TEXT PRIMARY KEY REFERENCES context_branches(id), thread TEXT NOT NULL REFERENCES dialogue_threads(id),
            intent TEXT NOT NULL REFERENCES context_nodes(id), plan TEXT NOT NULL REFERENCES dialogue_plans(id));
        CREATE TABLE IF NOT EXISTS dialogue_recompositions (
            root TEXT PRIMARY KEY REFERENCES context_nodes(id), plan TEXT NOT NULL REFERENCES dialogue_plans(id),
            intent TEXT NOT NULL REFERENCES context_nodes(id), task TEXT NOT NULL);
    """)


class StaleIntent(RuntimeError):
    """New user input or changed execution boundaries require a fresh proposal."""


class Dialogue:
    def __init__(self, store, thread_id):
        self.store, self.thread_id = store, thread_id
        self.info()

    @classmethod
    def create(cls, store, thread_id, workspace, *, tasks, sources=None, capabilities=None):
        if not isinstance(thread_id, str) or not thread_id.strip() or not isinstance(tasks, dict):
            raise ValueError("dialogue needs an ID and named task bindings")
        path = Path(workspace).resolve(strict=True)
        if not path.is_dir():
            raise ValueError("dialogue workspace must be a directory")
        with store.db:
            store.db.execute("INSERT INTO dialogue_threads VALUES (?, ?, 0, 0, NULL)", (thread_id, str(path)))
            for name, head in tasks.items():
                if not isinstance(name, str) or not name.strip():
                    raise ValueError("task names must be nonempty")
                branch = store.branch_at(head)
                from .views import find_view
                view = find_view(store, branch.branch_id)
                tools = (capabilities or {}).get(name, view.tools if view else ())
                if isinstance(tools, str) or any(not isinstance(t, str) or not t for t in tools):
                    raise ValueError("capabilities must be tool-name sequences")
                store.db.execute("INSERT INTO dialogue_tasks VALUES (?, ?, ?, ?)",
                                 (thread_id, name, branch.branch_id, json.dumps(list(tools))))
            for name, context in (sources or {}).items():
                if not isinstance(name, str) or not name.strip():
                    raise ValueError("source names must be nonempty")
                store.links(context)
                store.db.execute("INSERT INTO dialogue_sources VALUES (?, ?, ?)", (thread_id, name, context))
        return cls(store, thread_id)

    def info(self):
        row = self.store.db.execute("SELECT workspace, revision, handled, latest_plan FROM dialogue_threads WHERE id=?",
                                    (self.thread_id,)).fetchone()
        if row is None:
            raise KeyError("unknown dialogue")
        return dict(workspace=row[0], revision=row[1], handled=row[2], latest_plan=row[3])

    def entries(self):
        return [dict(seq=row[0], context_id=row[1], revision=row[2]) for row in self.store.db.execute(
            "SELECT seq, context, revision FROM dialogue_entries WHERE thread=? ORDER BY seq", (self.thread_id,))]

    def visible_entries(self):
        visible = []
        for entry in self.entries():
            node = self.store.node(entry["context_id"])
            if node["messages"][0]["role"] == "assistant":
                applied = self.store.db.execute("SELECT 1 FROM dialogue_plans p JOIN dialogue_applications a "
                    "ON a.plan=p.id WHERE p.context=?", (node["sources"][0],)).fetchone()
                if not applied:
                    continue
            visible.append(entry)
        return visible

    def messages(self):
        return [message for entry in self.visible_entries()
                for message in self.store.node(entry["context_id"])["messages"]]

    def apply(self, plan_id, *, workspaces=None, trace=None, required_verifiers=None):
        from .dialogue_apply import apply
        return apply(self, plan_id, workspaces=workspaces, trace=trace, required_verifiers=required_verifiers)

    async def propose(self, model, runner, **options):
        from .dialogue import propose
        return await propose(self, model, runner, **options)

    def _entry(self, context_id, revision, message_id):
        seq = self.store.db.execute("SELECT COALESCE(MAX(seq), 0)+1 FROM dialogue_entries WHERE thread=?",
                                    (self.thread_id,)).fetchone()[0]
        self.store.db.execute("INSERT INTO dialogue_entries VALUES (?, ?, ?, ?, ?)",
                             (self.thread_id, seq, message_id, context_id, revision))

    def receive(self, text, *, message_id=None):
        if not isinstance(text, str) or not text.strip():
            raise ValueError("user input must be nonempty text")
        if message_id is not None and (not isinstance(message_id, str) or not message_id):
            raise ValueError("message ID must be nonempty")
        message_id = message_id or uuid.uuid4().hex
        with self.store.db:
            self.store.db.execute("UPDATE dialogue_threads SET revision=revision WHERE id=?", (self.thread_id,))
            existing = self.store.db.execute("SELECT context FROM dialogue_entries WHERE thread=? AND message_id=?",
                                             (self.thread_id, message_id)).fetchone()
            if existing:
                if self.store.node(existing[0])["messages"] != [{"role": "user", "content": text}]:
                    raise ValueError("message ID already used for different content")
                return existing[0]
            info = self.info()
            context = self.store._insert([{"role": "user", "content": text}], Path(info["workspace"]))
            self._entry(context, info["revision"] + 1, message_id)
            self.store.db.execute("UPDATE dialogue_threads SET revision=revision+1 WHERE id=?", (self.thread_id,))
        return context

    def snapshot(self):
        info = self.info()
        if info["revision"] == 0:
            raise ValueError("dialogue has no user input")
        intent = next(entry["context_id"] for entry in self.entries() if entry["revision"] == info["revision"]
                      and self.store.node(entry["context_id"])["messages"][0]["role"] == "user")
        tasks = []
        for name, cursor, tools in self.store.db.execute(
                "SELECT name, cursor, tools FROM dialogue_tasks WHERE thread=? ORDER BY name", (self.thread_id,)):
            branch = self.store.branch(cursor)
            wait = self.store.db.execute("SELECT intent, plan FROM dialogue_waits WHERE cursor=?", (cursor,)).fetchone()
            tasks.append({"name": name, "execution_id": cursor, "head_context_id": branch.head_id,
                "task": branch.task, "state": branch.state, "execution": self.store.execution(cursor),
                "allowed_tools": json.loads(tools), "waiting": {"intent_context_id": wait[0], "plan_id": wait[1]} if wait else None})
            from .traps import blocked
            tasks[-1]["blocked"] = blocked(self.store, cursor)
            from .views import find_view
            view = find_view(self.store, cursor)
            if view and view.required_verifiers:
                tasks[-1]["required_verifiers"] = list(view.required_verifiers)
        sources = dict(self.store.db.execute("SELECT name, context FROM dialogue_sources WHERE thread=?", (self.thread_id,)))
        return {"thread_id": self.thread_id, "revision": info["revision"], "intent_context_id": intent,
                "tasks": tasks, "sources": sources}

    def allowed(self, snapshot):
        roots = [snapshot["intent_context_id"], *snapshot["sources"].values(),
                 *(task["head_context_id"] for task in snapshot["tasks"]),
                 *(entry["context_id"] for entry in self.entries())]
        return {node["id"] for node in self.store.walk(roots)}

    def plan(self, plan_id):
        row = self.store.db.execute("SELECT revision, intent, context, body FROM dialogue_plans WHERE id=? AND thread=?",
                                    (plan_id, self.thread_id)).fetchone()
        if row is None:
            raise KeyError("unknown dialogue proposal")
        return {"id": plan_id, "revision": row[0], "intent_context_id": row[1], "context_id": row[2], **json.loads(row[3])}

    def cached(self, snapshot):
        info = self.info()
        if info["handled"] == info["revision"] and info["latest_plan"]:
            return self.plan(info["latest_plan"])
        row = self.store.db.execute("SELECT id FROM dialogue_plans WHERE thread=? AND revision=? AND snapshot=?",
            (self.thread_id, snapshot["revision"], json.dumps(snapshot, sort_keys=True))).fetchone()
        return self.plan(row[0]) if row else None

    def save(self, snapshot, data):
        with self.store.db:
            self.store.db.execute("UPDATE dialogue_threads SET revision=revision WHERE id=?", (self.thread_id,))
            current = self.snapshot()
            changed = {task["name"]: task for task in current["tasks"]}
            expected = {task["name"]: task for task in snapshot["tasks"]}
            if (current["revision"] != snapshot["revision"] or
                    any(changed.get(action["task"]) != expected[action["task"]] for action in data["actions"])):
                raise StaleIntent("user input or task state changed while planning; refresh before proposing")
            cached = self.cached(snapshot)
            if cached:
                return cached
            plan_id = uuid.uuid4().hex
            refs = tuple(dict.fromkeys([snapshot["intent_context_id"],
                *(ref for action in data["actions"] for ref in action["context_ids"])]))
            context = self.store._insert([{"role": "assistant", "content": json.dumps(data, ensure_ascii=False)}],
                                         Path(self.info()["workspace"]), sources=refs)
            self.store.db.execute("INSERT INTO dialogue_plans VALUES (?, ?, ?, ?, ?, ?, ?)",
                (plan_id, self.thread_id, snapshot["revision"], snapshot["intent_context_id"], context,
                 json.dumps(snapshot, sort_keys=True), json.dumps(data, ensure_ascii=False)))
            reply = self.store._insert([{"role": "assistant", "content": data["reply"]}],
                                       Path(self.info()["workspace"]), sources=(context,))
            self._entry(reply, snapshot["revision"], uuid.uuid4().hex)
            self.store.db.execute("UPDATE dialogue_threads SET latest_plan=? WHERE id=?", (plan_id, self.thread_id))
        return self.plan(plan_id)
