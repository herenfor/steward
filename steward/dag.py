"""The causal snapshot graph, backed by the Rust kernel bridge.

Python owns only the OpenAI-message <-> kernel-event translation and the
public API shape.  Nodes, branches, folds, claims, receipts, inbox and
snapshots all live in the Rust process.
"""
from __future__ import annotations

import fcntl
import json
import os
import threading
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from . import config, reap, snapshots
from .bridge import KernelBridge
from .tools import Write

FINAL_STATES = frozenset({"COMPLETE", "FAILED", "INCOMPLETE"})
VALID_STATES = frozenset({"READY", "RUNNING", *FINAL_STATES})
EFFECT_INTENT = 'steward.effect.intent'
_AUDIT_KEYS = ('_steward_effect', 'external_write_after', 'worldline_split', 'workspace_observation',
               'collapse_base', 'collapse_merged', 'collapse_parent')


@dataclass(frozen=True)
class CausalState:
    tree_id: str | None
    effect_id: str | None = None


@dataclass(frozen=True)
class EffectHistory:
    operations: tuple[dict, ...]
    pending: tuple[dict, ...]

    @property
    def effect_id(self) -> str | None:
        return self.operations[-1]['effect_id'] if self.operations else None

    @property
    def external_files_changed(self) -> list[str]:
        return sorted({path for op in self.operations
                       if op.get('writes', 0) & Write.EXTERNAL and not op.get('failed')
                       for path in op.get('edited_paths', ()) if Path(path).is_absolute()})


def effect_history(chain: Iterable[dict]) -> EffectHistory:
    """Reduce the immutable log, including inherited and residual operations, in dispatch order."""
    operations = {}
    pending = set()
    for node in chain:
        for message in node['messages']:
            intent = message['role'] == EFFECT_INTENT
            fact = message if intent else message.get('_steward_effect', {})
            if fact.get('residual'):
                for operation in fact['operations']:
                    operations[operation['operation_id']] = operation
                    pending.discard(operation['operation_id'])
                pending.update(fact['pending'])
                continue
            # Off-workspace edits recorded by older versions have only a receipt barrier.
            if not (intent or 'external_write_after' in message or fact.get('writes', 0) & Write.EXTERNAL):
                continue
            key = fact.get('operation_id', node['id'])
            operations[key] = dict(fact, operation_id=key, effect_id=fact.get('effect_id', key))
            if intent:
                pending.add(key)
            else:
                pending.discard(key)
    return EffectHistory(tuple(operations.values()), tuple(v for k, v in operations.items() if k in pending))


@dataclass
class VerificationContract:
    baseline: str | None
    commands: tuple[str, ...]
    warned: bool = False
    min_receipt_id: int | None = None  # None until the first off-tree write.
    effect_id: str | None = None
    pending: bool = False


@dataclass(frozen=True)
class Branch:
    branch_id: str
    head_id: str
    workspace: Path | None
    system_prompt: str | None
    state: str
    tree_id: str | None
    created_ms: int | None = None


def _event(message: dict, created_ms: int) -> dict:
    role = message.get("role")
    if role == EFFECT_INTENT:
        kind = EFFECT_INTENT
    elif role == "user":
        kind = "user_message"
    elif role == "assistant":
        kind = "assistant_message"
    elif role == "tool":
        kind = "tool_result"
    else:
        kind = f"message.{role}"
    return {
        "kind": kind,
        "payload": json.dumps(message, ensure_ascii=False),
        "version": 1,
        "created_ms": created_ms,
    }


def _message(event: dict, *, audit: bool = False) -> dict:
    kind = event.get("kind", "")
    payload = event.get("payload", "")
    if kind == "fold_receipt":
        return {"role": "user", "content": payload}
    try:
        value = json.loads(payload)
    except (TypeError, json.JSONDecodeError):
        return {"role": kind, "content": payload}
    if isinstance(value, dict):
        if kind == EFFECT_INTENT:
            value['role'] = kind
        if not audit:
            for key in _AUDIT_KEYS:
                value.pop(key, None)
        return value
    return {"role": kind, "content": payload}


def _node(node: dict) -> dict:
    return {
        "id": node["id"],
        "parent": node.get("parent"),
        "messages": [_message(event, audit=True) for event in node.get("events", [])],
        "tree_id": node.get("workspace"),
        "supersedes": node.get("supersedes"),
        "created_ms": node.get("created_ms"),
    }


def _branch(branch: dict) -> Branch:
    root = branch.get("workspace_root")
    return Branch(
        branch_id=branch["id"],
        head_id=branch["head"],
        workspace=Path(root) if root else None,
        system_prompt=branch.get("system_prompt"),
        state=branch["state"],
        tree_id=branch.get("workspace"),
        created_ms=branch.get("created_ms"),
    )


_writers = {}
_writers_lock = threading.Lock()


@contextmanager
def _writer_lock(db: Path):
    # ACP forks can close in any order. Keep the same open file description
    # until the last local writer closes, and never reuse it in a forked process.
    with _writers_lock:
        lock = config._lock_file(db.with_suffix('.writer.lock'))
        try:
            info = os.fstat(lock.fileno())
            key = os.getpid(), info.st_dev, info.st_ino
            if key in _writers:
                lock.close()
                lock, count = _writers[key]
            else:
                count = 0
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.close()
            raise ValueError(f'session {db.stem} already has a writer in another process') from None
        except BaseException:
            lock.close()
            raise
        _writers[key] = lock, count + 1
    try:
        yield
    finally:
        with _writers_lock:
            _, count = _writers[key]
            if count == 1:
                del _writers[key]
                lock.close()
            else:
                _writers[key] = lock, count - 1


class Store:
    """Causal graph backed by one ``steward-kernel-bridge`` process."""

    def __init__(self, path: str | Path, *, track: bool = True, blob_pool: str | Path | None = None,
                 read_only: bool = False, store_root: Path | None = None) -> None:
        self.read_only = read_only
        self.db: KernelBridge | None = None
        self.running_here: set[str] = set()
        self._registration: dict | None = None
        sid = reap.session_id_for_db(path, store_root)
        self.session_id = sid
        self.store_root = Path(path).parent.resolve().parent if sid else None
        self.path = str(config.session_db_path(sid, self.store_root)) if sid else str(path)
        self._locks = ExitStack()
        self._storage_lock = None
        self._live_sid = sid if track and not read_only else None
        self.blob_pool = blob_pool

    def _open_bridge(self) -> None:
        try:
            if self.session_id and self._storage_lock is None:
                self._storage_lock = self._locks.enter_context(config.storage_lock(self.store_root))
                path = Path(self.path)
                if not self.read_only:
                    self._locks.enter_context(_writer_lock(path))
                # Existing databases select their own mode. The kernel ignores
                # the pool argument for an existing inline session.
                if self.blob_pool is None and (config.blob_storage(self.store_root) == 'pool'
                                               or (path.is_file() and path.stat().st_size)):
                    self.blob_pool = config.blob_pool_path(self.store_root)
            fds = (self._storage_lock.fileno(),) if self._storage_lock else ()
            self.db = KernelBridge(self.path, blob_pool=self.blob_pool, read_only=self.read_only, pass_fds=fds)
            if self._live_sid is not None and (pid := self.db.pid) is not None:
                self._registration = reap.register_bridge(self._live_sid, pid, self.store_root)
        except BaseException:
            self.close()
            raise

    def __enter__(self) -> "Store":
        self._open_bridge()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def close(self) -> None:
        try:
            self._close_bridge()
        finally:
            self._locks.close()
            self._storage_lock = None

    def _close_bridge(self) -> None:
        if self.db is not None:
            self.db.close()
            self.db = None
        if self._registration is not None:
            reap.unregister_bridge(self._live_sid, self._registration, self.store_root)
            self._registration = None

    def is_alive(self) -> bool:
        return self.db is not None and self.db.is_alive()

    def reconnect(self) -> None:
        if not self.is_alive():
            self._close_bridge()
            self._open_bridge()

    def _kernel(self) -> KernelBridge:
        if self.db is None:
            raise RuntimeError("Store is not open; use it as a context manager")
        return self.db

    def _writer(self) -> KernelBridge:
        if self.read_only:
            raise ValueError('store is read-only')
        return self._kernel()

    # -- nodes and branches -------------------------------------------------

    def node(self, node_id: str) -> dict:
        return _node(self._kernel().request("node", node=node_id))

    def branch(self, branch_id: str) -> Branch:
        return _branch(self._kernel().request("branch", branch=branch_id))

    def branches(self) -> list[Branch]:
        return [_branch(item) for item in self._kernel().request("branches")["branches"]]

    def branch_at(self, node_id: str) -> Branch:
        return _branch(self._kernel().request("branch_at", node=node_id))

    def tree_id(self, branch_id: str) -> str | None:
        return self.branch(branch_id).tree_id

    def effects(self, branch_id: str) -> EffectHistory:
        return effect_history(self.raw_chain(branch_id))

    def causal_state(self, branch_id: str) -> CausalState:
        chain = self.raw_chain(branch_id)
        return CausalState(chain[-1]['tree_id'], effect_history(chain).effect_id)

    def set_state(self, branch_id: str, state: str) -> None:
        if state not in VALID_STATES:
            raise ValueError(f"invalid branch state: {state}")
        self._writer().request("set_state", branch=branch_id, state=state)

    def start_running(self, branch_id: str) -> None:
        # Register the target before the state RPC. An interrupt can arrive
        # after SQLite commits the change but before its reply is received.
        self._writer()
        self.running_here.add(branch_id)
        self.set_state(branch_id, "RUNNING")

    def verification_contract(self, branch_id: str) -> VerificationContract | None:
        result = self._kernel().request("verification_lock", branch=branch_id)
        if result["required"]:
            return VerificationContract(result.get("baseline"), tuple(result["commands"]), result["warned"])
        return None

    def require_verification(self, branch_id: str, baseline: str | None,
                             commands: tuple[str, ...], *, warned: bool = True) -> None:
        self._writer().request("require_verification", branch=branch_id, baseline=baseline,
                               commands=commands, warned=warned)

    def clear_verification(self, branch_id: str) -> None:
        self._writer().request("clear_verification", branch=branch_id)

    def create_root(self, workspace: str | Path | None,
                    system_prompt: str | None = None, *, protected: Iterable[str | Path] = ()) -> str:
        """Create a root from a physical directory, a WorkspaceRef, or None."""
        db = self._writer()
        payload: dict = {"system_prompt": system_prompt}
        if workspace is not None:
            if isinstance(workspace, Path):
                payload["workspace_dir"] = str(workspace)
            else:
                text = str(workspace)
                path = Path(text)
                if path.exists() or "/" in text or "\\" in text or text.startswith("."):
                    payload["workspace_dir"] = text
                else:
                    payload["workspace_ref"] = text
        if "workspace_dir" in payload and (protected or snapshots.sensitive_in_workspace(Path(workspace))):
            # create_root(workspace_dir) cannot pass scanner exclusions. Bind a
            # filtered immutable root rather than ever storing sensitive blobs.
            tree = snapshots.capture(self.db, workspace, protected=protected)
            root = self.create_root(tree, system_prompt)
            return self.fork_in_place(self.branch(root).head_id, workspace, source_branch=root,
                                      system_prompt=system_prompt)
        return db.request("create_root", **payload)["branch"]

    def fork(self, node_id: str | None, workspace: str | Path | None = None, *,
             system_prompt: str | None = None, carry_history: bool = True,
             source_branch: str | None = None) -> str:
        """Fork a node into a new branch, optionally materializing its snapshot."""
        if node_id is None:
            if workspace is None:
                raise ValueError("a root fork requires a workspace")
            return self.create_root(workspace, system_prompt)
        workspace_dir = str(Path(workspace).absolute()) if workspace is not None else None
        return self._writer().request(
            "fork",
            node=node_id,
            source_branch=source_branch,
            carry_history=carry_history,
            workspace_dir=workspace_dir,
            system_prompt=system_prompt,
        )["branch"]

    def fork_in_place(self, node_id: str, workspace: str | Path, *,
                      system_prompt: str | None = None,
                      carry_history: bool = True,
                      tree_id: str | None = None, source_branch: str | None = None) -> str:
        """Fork a historical node while binding the existing non-empty workspace."""
        return self._writer().request(
            "fork_in_place",
            node=node_id,
            source_branch=source_branch,
            workspace_root=str(Path(workspace).resolve()),
            system_prompt=system_prompt,
            carry_history=carry_history,
            workspace=tree_id,
        )["branch"]

    def append_node(self, branch_id: str, messages: list[dict], **kwargs) -> str:
        return self.append_step(branch_id, messages, **kwargs)[0]

    def _store_image(self, image: dict) -> dict:
        if 'data' not in image:
            return image
        pointer = image.copy()
        result = self._writer().request('put_blob', data_b64=pointer.pop('data'))
        pointer['blob_sha256'] = result['sha256']
        return pointer

    def hydrate_image(self, image: dict) -> dict:
        if 'data' in image:  # Legacy inline event.
            return image
        result = self._kernel().request('read_blob', sha256=image['blob_sha256'])
        return {**image, 'data': result['data_b64']}

    def append_step(self, branch_id: str, messages: list[dict], *, tree_id: str | None = None,
                    supersedes: str | None = None, receipts=(), consume_inbox_ids=(),
                    report_claim_ids=()) -> tuple[str, list[int]]:
        """Commit the head, its receipts and any acknowledged inputs together."""
        if not isinstance(messages, list) or not messages:
            raise ValueError("append_node requires a non-empty message list")
        created_ms = int(time.time() * 1000)
        events = []
        for message in messages:
            # ACP also appends user prompts in a batch with contextual notes.
            if images := message.get('images'):
                message = {**message, 'images': [self._store_image(image) for image in images]}
            events.append(_event(message, created_ms))
        result = self._writer().request(
            "append",
            branch=branch_id,
            events=events,
            workspace=tree_id,
            supersedes=supersedes,
            receipts=list(receipts),
            consume_inbox_ids=list(consume_inbox_ids),
            report_claim_ids=list(report_claim_ids),
        )
        return result['node'], result.get('receipt_ids', [])

    def append_user(self, branch_id: str, content: str, *, tree_id: str | None = None,
                    images: list[dict[str, str]] | None = None) -> str:
        if not isinstance(content, str) or not (content.strip() or images):
            raise ValueError("user message must have text or images")
        if self.branch(branch_id).state in {"COMPLETE", "FAILED"}:
            self.set_state(branch_id, "READY")
        message: dict = {"role": "user", "content": content}
        if images:
            message["images"] = images
        return self.append_node(branch_id, [message], tree_id=tree_id)

    # -- projection and folds ----------------------------------------------

    def folds(self, branch_id: str) -> list[dict]:
        folds = self._kernel().request("folds", branch=branch_id)["folds"]
        return [{
            "id": fold["id"],
            "branch_id": fold["branch_id"],
            "checkpoint_node_id": fold["checkpoint_node_id"],
            "tree_id": fold.get("workspace"),
            "receipt": fold["receipt"],
            "created_ms": fold["created_ms"],
        } for fold in folds]

    def projection(self, branch_id: str, *, default_system_prompt: str | None = None) -> list[dict]:
        """Folded message history, with images still represented by CAS pointers."""
        branch = self.branch(branch_id)
        system = branch.system_prompt if branch.system_prompt is not None else default_system_prompt
        messages: list[dict] = []
        if system:
            messages.append({"role": "system", "content": system})
        events = self._kernel().request("projection", branch=branch_id)["events"]
        messages.extend(_message(event) for event in events if event['kind'] != EFFECT_INTENT)
        return messages

    def young_messages(self, branch_id: str) -> list[tuple[str, dict]]:
        """Messages after the last fold checkpoint, as ``(node_id, message)``."""
        return self._young(branch_id, audit=False)

    def _young(self, branch_id: str, *, audit: bool) -> list[tuple[str, dict]]:
        events = self._kernel().request("young_events", branch=branch_id)["events"]
        return [(item['node_id'], _message(item['event'], audit=audit)) for item in events
                if audit or item['event']['kind'] != EFFECT_INTENT]

    def raw_chain(self, branch_id: str) -> list[dict]:
        """The complete, unfurled root-to-head node chain for audit/replay."""
        return [_node(node) for node in
                self._kernel().request("raw_chain", branch=branch_id)["nodes"]]

    def root_tree(self, branch_id: str) -> str | None:
        return self._kernel().request("root_workspace", branch=branch_id)["workspace"]

    def record_fold(self, branch_id: str, checkpoint_node_id: str, tree_id: str | None,
                    receipt: str) -> int:
        if not isinstance(receipt, str) or not receipt.strip():
            raise ValueError("fold receipt must be non-empty text")
        return self._writer().request(
            "record_fold",
            branch=branch_id,
            checkpoint_node=checkpoint_node_id,
            workspace=tree_id,
            receipt=receipt,
        )["fold_id"]

    # -- claims, receipts, inbox -------------------------------------------

    def record_claim(self, branch_id: str, text: str, paths: Iterable[str]) -> str:
        """Anchor a claim to the current tree's SHA-256 for each path."""
        if not isinstance(text, str) or not text.strip() or len(text) > 1000:
            raise ValueError("claim text must be 1..1000 characters")
        path_list = list(paths)
        if not path_list:
            raise ValueError("a claim needs at least one file anchor")
        return self._writer().request(
            "record_claim", branch=branch_id, text=text, paths=path_list)["claim_id"]

    def stale_claims(self, branch_id: str, *, mark_reported: bool = True) -> list[dict]:
        """Return newly stale claims once, with the paths that actually changed."""
        db = self._writer() if mark_reported else self._kernel()
        claims = db.request('stale_claims', branch=branch_id, mark_reported=mark_reported)['claims']
        if not claims:
            return []
        current = {entry['path']: entry for entry in snapshots.entries(db, self.tree_id(branch_id))}
        stale: list[dict] = []
        for claim in claims:
            changed = []
            for anchor in claim.get("anchors", []):
                entry = current.get(anchor["path"])
                if entry is None or entry["sha256"] != anchor["sha256"]:
                    changed.append(anchor["path"])
            if changed:
                stale.append({
                    "id": claim["id"],
                    "text": claim["text"],
                    "paths": changed,
                    "reason": "file_modified_or_deleted",
                })
        return stale

    def record_receipt(self, branch_id: str, node_id: str, command: str, exit_code: int,
                       tree_id: str | None, output: str = "") -> int:
        return self._writer().request(
            "record_receipt",
            branch=branch_id,
            node=node_id,
            command=command,
            exit_code=int(exit_code),
            workspace=tree_id,
            output=output,
        )["receipt_id"]

    def receipts(self, branch_id: str, limit: int | None = None) -> list[dict]:
        receipts = self._kernel().request(
            "receipts", branch=branch_id, limit=limit)["receipts"]
        return [{
            "id": receipt["id"],
            "execution_id": receipt.get("execution_id", receipt["id"]),
            "execution_branch_id": receipt.get("execution_branch_id", receipt["branch_id"]),
            "branch_id": receipt["branch_id"],
            "node_id": receipt["node_id"],
            "command": receipt["command"],
            "exit_code": receipt["exit_code"],
            "tree_id": receipt.get("workspace"),
            "output": receipt["output"],
            "created_ms": receipt["created_ms"],
        } for receipt in receipts]

    def enqueue_inbox(self, branch_id: str, content: str, *, supersedes: bool = False) -> int:
        if not isinstance(content, str) or not content.strip():
            raise ValueError("inbox content must be non-empty text")
        return self._writer().request(
            "enqueue_inbox", branch=branch_id, content=content,
            supersedes=bool(supersedes))["inbox_id"]

    def pending_inbox(self, branch_id: str) -> list[dict]:
        return self._kernel().request('pending_inbox', branch=branch_id)['messages']

    def consume_inbox(self, branch_id: str) -> list[dict]:
        messages = self._writer().request("consume_inbox", branch=branch_id)["messages"]
        return [{"id": message["id"], "content": message["content"],
                 "supersedes": bool(message["supersedes"])} for message in messages]

    def clear_inbox(self, branch_id: str) -> list[dict]:
        """Drain and mark pending steering inbox entries consumed without appending a node."""
        return self.consume_inbox(branch_id)
