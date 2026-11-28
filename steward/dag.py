"""The causal snapshot graph: nodes, branches, folds, claims, receipts, inbox.

Six small relations, one append-only node chain per branch, and one
``fork`` primitive that can either materialize a historical tree plus its
conversation, or create a zero-disk read-only branch with no author history.
"""
from __future__ import annotations

import json
import shutil
import sqlite3
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from . import snapshots

FINAL_STATES = frozenset({"COMPLETE", "FAILED", "INCOMPLETE"})
VALID_STATES = frozenset({"READY", "RUNNING", *FINAL_STATES})


@dataclass(frozen=True)
class Branch:
    branch_id: str
    head_id: str
    workspace: Path | None
    system_prompt: str | None
    state: str
    tree_id: str | None


def _now_ms() -> int:
    return int(time.time() * 1000)


def _new_id(prefix: str) -> str:
    return f"{prefix}{uuid.uuid4().hex}"


class Store:
    """SQLite-backed causal graph.  Use it as a context manager."""

    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        self.db: sqlite3.Connection | None = None

    def __enter__(self) -> "Store":
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA busy_timeout=5000")
        if self.path not in {":memory:", ""}:
            self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        snapshots.ensure_schema(self.db)
        self._schema()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        if self.db is None:
            return
        if exc_type is None:
            self.db.commit()
        else:
            self.db.rollback()
        self.db.close()
        self.db = None

    def close(self) -> None:
        if self.db is not None:
            self.db.commit()
            self.db.close()
            self.db = None

    def _schema(self) -> None:
        assert self.db is not None
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY,
                parent TEXT REFERENCES nodes(id),
                messages TEXT NOT NULL,
                tree_id TEXT,
                supersedes TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS branches (
                id TEXT PRIMARY KEY,
                head_id TEXT NOT NULL REFERENCES nodes(id),
                workspace TEXT,
                system_prompt TEXT,
                state TEXT NOT NULL,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS folds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                branch_id TEXT NOT NULL REFERENCES branches(id),
                checkpoint_node_id TEXT NOT NULL REFERENCES nodes(id),
                tree_id TEXT,
                receipt TEXT NOT NULL,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS claims (
                id TEXT PRIMARY KEY,
                branch_id TEXT NOT NULL REFERENCES branches(id),
                node_id TEXT NOT NULL REFERENCES nodes(id),
                text TEXT NOT NULL,
                anchors TEXT NOT NULL,
                reported INTEGER NOT NULL DEFAULT 0,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS receipts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                branch_id TEXT NOT NULL REFERENCES branches(id),
                node_id TEXT NOT NULL REFERENCES nodes(id),
                command TEXT NOT NULL,
                exit_code INTEGER NOT NULL,
                tree_id TEXT,
                output TEXT NOT NULL DEFAULT '',
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS inbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                branch_id TEXT NOT NULL REFERENCES branches(id),
                content TEXT NOT NULL,
                supersedes INTEGER NOT NULL DEFAULT 0,
                consumed INTEGER NOT NULL DEFAULT 0,
                created_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS nodes_parent ON nodes(parent);
            CREATE INDEX IF NOT EXISTS folds_branch ON folds(branch_id, id);
            CREATE INDEX IF NOT EXISTS claims_branch ON claims(branch_id, reported);
            CREATE INDEX IF NOT EXISTS receipts_branch ON receipts(branch_id, id);
            CREATE INDEX IF NOT EXISTS inbox_branch ON inbox(branch_id, consumed, id);
        """)

    # -- nodes and branches -------------------------------------------------

    def node(self, node_id: str) -> dict:
        assert self.db is not None
        row = self.db.execute(
            "SELECT id, parent, messages, tree_id, supersedes, created_ms FROM nodes WHERE id=?",
            (node_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown node: {node_id}")
        return {
            "id": row["id"],
            "parent": row["parent"],
            "messages": json.loads(row["messages"]),
            "tree_id": row["tree_id"],
            "supersedes": row["supersedes"],
            "created_ms": row["created_ms"],
        }

    def branch(self, branch_id: str) -> Branch:
        assert self.db is not None
        row = self.db.execute(
            "SELECT b.id, b.head_id, b.workspace, b.system_prompt, b.state, n.tree_id "
            "FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?", (branch_id,)).fetchone()
        if row is None:
            raise KeyError(f"unknown branch: {branch_id}")
        return Branch(
            branch_id=row["id"],
            head_id=row["head_id"],
            workspace=Path(row["workspace"]) if row["workspace"] else None,
            system_prompt=row["system_prompt"],
            state=row["state"],
            tree_id=row["tree_id"],
        )

    def tree_id(self, branch_id: str) -> str | None:
        return self.branch(branch_id).tree_id

    def set_state(self, branch_id: str, state: str) -> None:
        if state not in VALID_STATES:
            raise ValueError(f"invalid branch state: {state}")
        assert self.db is not None
        with self.db:
            self.db.execute("UPDATE branches SET state=? WHERE id=?", (state, branch_id))

    def _chain(self, head_id: str) -> list[dict]:
        """Root-to-head node chain using one recursive CTE."""
        assert self.db is not None
        rows = self.db.execute("""
            WITH RECURSIVE chain(id, parent, messages, tree_id, supersedes, created_ms, depth) AS (
                SELECT id, parent, messages, tree_id, supersedes, created_ms, 0
                FROM nodes WHERE id=?
                UNION ALL
                SELECT n.id, n.parent, n.messages, n.tree_id, n.supersedes, n.created_ms, c.depth + 1
                FROM nodes n JOIN chain c ON n.id=c.parent
                WHERE c.depth < 100000
            )
            SELECT id, parent, messages, tree_id, supersedes, created_ms FROM chain ORDER BY depth DESC
        """, (head_id,)).fetchall()
        return [{
            "id": row["id"],
            "parent": row["parent"],
            "messages": json.loads(row["messages"]),
            "tree_id": row["tree_id"],
            "supersedes": row["supersedes"],
            "created_ms": row["created_ms"],
        } for row in rows]

    def _is_ancestor(self, ancestor: str, node_id: str) -> bool:
        assert self.db is not None
        current: str | None = node_id
        seen: set[str] = set()
        while current is not None and current not in seen:
            if current == ancestor:
                return True
            seen.add(current)
            row = self.db.execute("SELECT parent FROM nodes WHERE id=?", (current,)).fetchone()
            current = row["parent"] if row else None
        return False

    def _branch_containing(self, node_id: str) -> Branch | None:
        assert self.db is not None
        rows = self.db.execute("SELECT id FROM branches ORDER BY created_ms DESC").fetchall()
        for row in rows:
            branch = self.branch(row["id"])
            if self._is_ancestor(node_id, branch.head_id):
                return branch
        return None

    def branch_at(self, node_id: str) -> Branch:
        """The most recently created branch whose head descends from ``node_id``."""
        branch = self._branch_containing(node_id)
        if branch is None:
            raise KeyError(f"node is not attached to a branch: {node_id}")
        return branch

    def create_root(self, workspace: str | Path, system_prompt: str | None = None) -> str:
        """Capture an existing directory and create the first branch."""
        tree_id = snapshots.capture(self.db, workspace)
        resolved = Path(workspace).resolve()
        node_id, branch_id = _new_id("n"), _new_id("b")
        assert self.db is not None
        with self.db:
            self.db.execute(
                "INSERT INTO nodes(id, parent, messages, tree_id, supersedes, created_ms) "
                "VALUES (?, NULL, '[]', ?, NULL, ?)", (node_id, tree_id, _now_ms()))
            self.db.execute(
                "INSERT INTO branches(id, head_id, workspace, system_prompt, state, created_ms) "
                "VALUES (?, ?, ?, ?, 'READY', ?)",
                (branch_id, node_id, str(resolved), system_prompt, _now_ms()))
        return branch_id

    def fork(self, node_id: str | None, workspace: str | Path | None = None, *,
             system_prompt: str | None = None, carry_history: bool = True) -> str:
        """Fork a node into a new branch.

        ``carry_history=True`` keeps the ancestor conversation; a physical
        ``workspace`` is materialized from the fork point's tree.
        ``carry_history=False, workspace=None`` creates a zero-disk branch
        whose head has no parent, so no author history can leak into it.
        """
        if node_id is None:
            if workspace is None:
                raise ValueError("a root fork requires a workspace")
            return self.create_root(workspace, system_prompt)

        source = self.node(node_id)
        source_branch = self._branch_containing(node_id)
        resolved_prompt = system_prompt
        if resolved_prompt is None and carry_history and source_branch is not None:
            resolved_prompt = source_branch.system_prompt

        target: Path | None = None
        created = False
        if workspace is not None:
            target = Path(workspace).absolute()
            if target.is_symlink():
                raise ValueError("fork workspace must not be a symlink")
            if target.exists():
                if not target.is_dir():
                    raise ValueError("fork workspace must be a directory")
                if any(target.iterdir()):
                    raise ValueError("fork workspace must be empty")
            else:
                target.mkdir(parents=True, exist_ok=True)
                created = True
            try:
                if source["tree_id"] is not None:
                    snapshots.materialize(self.db, source["tree_id"], target)
            except BaseException:
                if created:
                    shutil.rmtree(target, ignore_errors=True)
                raise

        parent = node_id if carry_history else None
        new_node, branch_id = _new_id("n"), _new_id("b")
        try:
            assert self.db is not None
            with self.db:
                self.db.execute(
                    "INSERT INTO nodes(id, parent, messages, tree_id, supersedes, created_ms) "
                    "VALUES (?, ?, '[]', ?, NULL, ?)",
                    (new_node, parent, source["tree_id"], _now_ms()))
                self.db.execute(
                    "INSERT INTO branches(id, head_id, workspace, system_prompt, state, created_ms) "
                    "VALUES (?, ?, ?, ?, 'READY', ?)",
                    (branch_id, new_node, str(target) if target else None,
                     resolved_prompt, _now_ms()))
                if carry_history and source_branch is not None:
                    for fold in self.folds(source_branch.branch_id):
                        if self._is_ancestor(fold["checkpoint_node_id"], node_id):
                            self.db.execute(
                                "INSERT INTO folds(branch_id, checkpoint_node_id, tree_id, receipt, created_ms) "
                                "VALUES (?, ?, ?, ?, ?)",
                                (branch_id, fold["checkpoint_node_id"], fold["tree_id"],
                                 fold["receipt"], fold["created_ms"]))
        except BaseException:
            if created and target is not None:
                shutil.rmtree(target, ignore_errors=True)
            raise
        return branch_id

    def append_node(self, branch_id: str, messages: list[dict], *,
                    tree_id: str | None = None, supersedes: str | None = None) -> str:
        """Append one immutable node and move the branch head in one transaction."""
        if not isinstance(messages, list) or not messages:
            raise ValueError("append_node requires a non-empty message list")
        branch = self.branch(branch_id)
        node_id = _new_id("n")
        assert self.db is not None
        with self.db:
            self.db.execute(
                "INSERT INTO nodes(id, parent, messages, tree_id, supersedes, created_ms) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (node_id, branch.head_id,
                 json.dumps(messages, ensure_ascii=False),
                 tree_id if tree_id is not None else branch.tree_id,
                 supersedes, _now_ms()))
            self.db.execute("UPDATE branches SET head_id=? WHERE id=?", (node_id, branch_id))
        return node_id

    def append_user(self, branch_id: str, content: str, *,
                    tree_id: str | None = None) -> str:
        if not isinstance(content, str) or not content.strip():
            raise ValueError("user message must be non-empty text")
        return self.append_node(branch_id, [{"role": "user", "content": content}], tree_id=tree_id)

    # -- projection and folds ----------------------------------------------

    def folds(self, branch_id: str) -> list[dict]:
        assert self.db is not None
        rows = self.db.execute(
            "SELECT id, branch_id, checkpoint_node_id, tree_id, receipt, created_ms "
            "FROM folds WHERE branch_id=? ORDER BY id ASC", (branch_id,)).fetchall()
        return [dict(row) for row in rows]

    def projection(self, branch_id: str, *, default_system_prompt: str | None = None) -> list[dict]:
        """The exact message list sent to the model.

        Fold receipts are pinned by rowid ASC.  The first user message (the
        task) is never folded, so a high-water fold cannot erase the task.
        """
        branch = self.branch(branch_id)
        chain = self._chain(branch.head_id)
        system = branch.system_prompt if branch.system_prompt is not None else default_system_prompt
        messages: list[dict] = []
        if system:
            messages.append({"role": "system", "content": system})
        folds = self.folds(branch_id)
        if folds:
            checkpoint = folds[-1]["checkpoint_node_id"]
            index = next((i for i, node in enumerate(chain) if node["id"] == checkpoint), None)
            if index is not None:
                first_user = None
                for node in chain[:index + 1]:
                    for message in node["messages"]:
                        if message.get("role") == "user":
                            first_user = message
                            break
                    if first_user is not None:
                        break
                if first_user is not None:
                    messages.append(first_user)
                for fold in folds:
                    messages.append({"role": "user", "content": fold["receipt"]})
                for node in chain[index + 1:]:
                    messages.extend(node["messages"])
                return messages
        for node in chain:
            messages.extend(node["messages"])
        return messages

    def young_messages(self, branch_id: str) -> list[tuple[str, dict]]:
        """Messages after the last fold checkpoint, as ``(node_id, message)``."""
        branch = self.branch(branch_id)
        chain = self._chain(branch.head_id)
        folds = self.folds(branch_id)
        if folds:
            checkpoint = folds[-1]["checkpoint_node_id"]
            index = next((i for i, node in enumerate(chain) if node["id"] == checkpoint), None)
            if index is not None:
                chain = chain[index + 1:]
        return [(node["id"], message) for node in chain for message in node["messages"]]

    def root_tree(self, branch_id: str) -> str | None:
        branch = self.branch(branch_id)
        chain = self._chain(branch.head_id)
        return chain[0]["tree_id"] if chain else None

    def record_fold(self, branch_id: str, checkpoint_node_id: str, tree_id: str | None,
                    receipt: str) -> int:
        if not isinstance(receipt, str) or not receipt.strip():
            raise ValueError("fold receipt must be non-empty text")
        branch = self.branch(branch_id)
        if not self._is_ancestor(checkpoint_node_id, branch.head_id):
            raise ValueError("fold checkpoint must be an ancestor of the branch head")
        assert self.db is not None
        with self.db:
            cursor = self.db.execute(
                "INSERT INTO folds(branch_id, checkpoint_node_id, tree_id, receipt, created_ms) "
                "VALUES (?, ?, ?, ?, ?)",
                (branch_id, checkpoint_node_id, tree_id, receipt, _now_ms()))
        return int(cursor.lastrowid)

    # -- claims, receipts, inbox -------------------------------------------

    def record_claim(self, branch_id: str, text: str, paths: Iterable[str]) -> str:
        """Anchor a claim to the current tree's SHA-256 for each path."""
        if not isinstance(text, str) or not text.strip() or len(text) > 1000:
            raise ValueError("claim text must be 1..1000 characters")
        path_list = [snapshots.normalise_path(path) for path in paths]
        if not path_list:
            raise ValueError("a claim needs at least one file anchor")
        branch = self.branch(branch_id)
        if branch.tree_id is None:
            raise ValueError("claim branch has no file snapshot")
        current = {entry["path"]: entry for entry in snapshots.entries(self.db, branch.tree_id)}
        anchors = []
        for path in path_list:
            entry = current.get(path)
            if entry is None:
                raise ValueError(f"claim path is not in the current snapshot: {path}")
            anchors.append({"path": path, "sha256": entry["sha256"]})
        claim_id = _new_id("c")
        assert self.db is not None
        with self.db:
            self.db.execute(
                "INSERT INTO claims(id, branch_id, node_id, text, anchors, reported, created_ms) "
                "VALUES (?, ?, ?, ?, ?, 0, ?)",
                (claim_id, branch_id, branch.head_id, text,
                 json.dumps(anchors, ensure_ascii=False), _now_ms()))
        return claim_id

    def stale_claims(self, branch_id: str) -> list[dict]:
        """Return newly stale claims once, then mark them reported."""
        branch = self.branch(branch_id)
        if branch.tree_id is None:
            return []
        current = {entry["path"]: entry for entry in snapshots.entries(self.db, branch.tree_id)}
        assert self.db is not None
        rows = self.db.execute(
            "SELECT id, text, anchors FROM claims WHERE branch_id=? AND reported=0 "
            "ORDER BY created_ms ASC, id ASC", (branch_id,)).fetchall()
        stale: list[dict] = []
        for row in rows:
            anchors = json.loads(row["anchors"])
            changed = []
            for anchor in anchors:
                entry = current.get(anchor["path"])
                if entry is None or entry["sha256"] != anchor["sha256"]:
                    changed.append(anchor["path"])
            if changed:
                stale.append({"id": row["id"], "text": row["text"], "paths": changed,
                              "reason": "file_modified_or_deleted"})
        if stale:
            with self.db:
                self.db.executemany("UPDATE claims SET reported=1 WHERE id=?",
                                    ((item["id"],) for item in stale))
        return stale

    def record_receipt(self, branch_id: str, node_id: str, command: str, exit_code: int,
                       tree_id: str | None, output: str = "") -> int:
        assert self.db is not None
        with self.db:
            cursor = self.db.execute(
                "INSERT INTO receipts(branch_id, node_id, command, exit_code, tree_id, output, created_ms) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (branch_id, node_id, command[:4000], int(exit_code), tree_id,
                 output[-8192:], _now_ms()))
        return int(cursor.lastrowid)

    def receipts(self, branch_id: str, limit: int | None = None) -> list[dict]:
        assert self.db is not None
        if limit is None:
            rows = self.db.execute(
                "SELECT id, branch_id, node_id, command, exit_code, tree_id, output, created_ms "
                "FROM receipts WHERE branch_id=? ORDER BY id ASC", (branch_id,)).fetchall()
        else:
            rows = self.db.execute(
                "SELECT id, branch_id, node_id, command, exit_code, tree_id, output, created_ms "
                "FROM receipts WHERE branch_id=? ORDER BY id DESC LIMIT ?",
                (branch_id, int(limit))).fetchall()
            rows = list(reversed(rows))
        return [dict(row) for row in rows]

    def enqueue_inbox(self, branch_id: str, content: str, *, supersedes: bool = False) -> int:
        if not isinstance(content, str) or not content.strip():
            raise ValueError("inbox content must be non-empty text")
        assert self.db is not None
        with self.db:
            if supersedes:
                self.db.execute("UPDATE inbox SET consumed=1 WHERE branch_id=? AND consumed=0",
                                (branch_id,))
            cursor = self.db.execute(
                "INSERT INTO inbox(branch_id, content, supersedes, consumed, created_ms) "
                "VALUES (?, ?, ?, 0, ?)",
                (branch_id, content, int(bool(supersedes)), _now_ms()))
        return int(cursor.lastrowid)

    def consume_inbox(self, branch_id: str) -> list[dict]:
        assert self.db is not None
        rows = self.db.execute(
            "SELECT id, content, supersedes FROM inbox WHERE branch_id=? AND consumed=0 "
            "ORDER BY id ASC", (branch_id,)).fetchall()
        if rows:
            with self.db:
                self.db.executemany("UPDATE inbox SET consumed=1 WHERE id=?",
                                    ((row["id"],) for row in rows))
        return [{"id": row["id"], "content": row["content"],
                 "supersedes": bool(row["supersedes"])} for row in rows]
