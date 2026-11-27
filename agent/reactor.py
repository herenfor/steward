"""Coordinate only at completed step boundaries; receive never interrupts execution."""
from __future__ import annotations

import asyncio
import hashlib
import re
from pathlib import Path

from .context import ContextNotReady
from .dialogue_store import StaleIntent


class WorkspacePool:
    """Reserve monotonically named, absent paths; transfer owns creation and rollback."""

    def __init__(self, root: Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._sequence = 0

    def allocate(self, task: str) -> Path:
        if not isinstance(task, str) or not task.strip():
            raise ValueError("workspace allocation requires a nonempty task name")
        label = re.sub(r"[^a-zA-Z0-9_-]", "_", task)[:80]
        if label != task:
            label += "-" + hashlib.sha256(task.encode()).hexdigest()[:12]
        # Observe prior allocations on reopen, including directories from other pool instances.
        for path in self.root.iterdir():
            match = re.search(r"-r(\d+)$", path.name)
            if match:
                self._sequence = max(self._sequence, int(match[1]))
        while True:
            self._sequence += 1
            target = self.root / f"{label}-r{self._sequence:03d}"
            if not target.exists() and not target.is_symlink():
                return target


class BoundaryReactor:
    def __init__(self, store, dialogue, executor, *, front_model=None, workspace_pool,
                 max_parallel=2, trace=None):
        if store is not dialogue.store or max_parallel < 1 or executor.job is not None:
            raise ValueError("reactor requires one store, positive parallelism and a context executor")
        self.store, self.dialogue, self.executor = store, dialogue, executor
        self.front_model = front_model if front_model is not None else executor.model
        self.workspace_pool = workspace_pool
        self.trace = trace if trace is not None else executor.trace
        self._boundary = asyncio.Lock()
        self._slots = asyncio.Semaphore(max_parallel)

    def receive(self, text, *, message_id=None) -> str:
        return self.dialogue.receive(text, message_id=message_id)

    def _pending(self):
        info = self.dialogue.info()
        return info["handled"] < info["revision"]

    def _tasks(self):
        return [(name, self.store.branch(cursor)) for name, cursor in self.store.db.execute(
            "SELECT name, cursor FROM dialogue_tasks WHERE thread=? ORDER BY name", (self.dialogue.thread_id,))]

    def _runnable(self, branch):
        progress = self.store.execution(branch.branch_id)
        if branch.state == "RUNNING" and progress and progress["phase"] == "PROBING":
            branch = self.store.branch_at(self.store.active_head(branch.branch_id))
            progress = self.store.execution(branch.branch_id)
        return branch.state == "PENDING" or (branch.state == "RUNNING" and progress and progress["phase"] == "READY")

    async def _step(self, branch):
        async with self._slots:
            return await self.executor.step(self.store, self.store.active_head(branch.branch_id))

    async def sync_dialogue(self) -> dict | None:
        async with self._boundary:
            return await self._sync()

    async def _sync(self):
        if not self._pending():
            return None
        # An externally driven ACTIVE step is not ours to interrupt or coordinate.
        for _, branch in self._tasks():
            progress = self.store.execution(branch.branch_id)
            if progress and progress["phase"] == "ACTIVE":
                return None
            while progress and progress["phase"] == "PROBING":
                child = self.store.branch_at(self.store.active_head(branch.branch_id))
                child_progress = self.store.execution(child.branch_id)
                if child_progress and child_progress["phase"] == "ACTIVE":
                    return None
                if not self._runnable(branch):
                    raise ContextNotReady("probe has an active or unknown outcome; recovery is required")
                await self._step(branch)
                progress = self.store.execution(branch.branch_id)
        try:
            plan = await self.dialogue.propose(self.front_model, self.executor.runner, trace=self.trace)
            # New input during planning is a stale proposal, not permission to apply it.
            if plan["revision"] != self.dialogue.info()["revision"]:
                return None
            allocations = {action["task"]: self.workspace_pool.allocate(action["task"])
                           for action in plan["actions"] if action["action"] == "recompose"}
            return self.dialogue.apply(plan["id"], workspaces=allocations, trace=self.trace)
        except StaleIntent:
            return None  # Next bounded round replans from the new immutable input.

    def _state(self):
        branches = [branch for _, branch in self._tasks()]
        if any(self._runnable(branch) for branch in branches):
            return "RUNNING"
        if all(branch.state in {"COMPLETE", "INCOMPLETE"} for branch in branches):
            return "INCOMPLETE" if any(branch.state == "INCOMPLETE" for branch in branches) else "COMPLETE"
        live = [branch for branch in branches if branch.state not in {"COMPLETE", "INCOMPLETE"}]
        if all(branch.state == "RUNNING" and self.store.execution(branch.branch_id) and
               self.store.execution(branch.branch_id)["phase"] == "WAITING" for branch in live):
            return "WAITING"
        return "BLOCKED"

    async def step_all(self) -> dict:
        async with self._boundary:
            applied = await self._sync()
            # Pending intent takes priority over starting more implementation steps.
            if self._pending():
                return {"state": "PENDING_INPUT", "dialogue": applied, "steps": {}}
            ready = [(name, branch) for name, branch in self._tasks() if self._runnable(branch)]
            # Wait for every in-flight step even if a sibling fails. No TaskGroup cancellation.
            outcomes = await asyncio.gather(*(self._step(branch) for _, branch in ready), return_exceptions=True)
            for outcome in outcomes:
                if isinstance(outcome, BaseException):
                    raise outcome
            return {"state": "RUNNING" if self._pending() else self._state(), "dialogue": applied,
                    "steps": {name: outcome for (name, _), outcome in zip(ready, outcomes)}}

    async def run(self, max_rounds=100) -> dict:
        if type(max_rounds) is not int or max_rounds < 1:
            raise ValueError("max_rounds must be positive")
        replies = []
        for rounds in range(1, max_rounds + 1):
            revision = self.dialogue.info()["revision"]
            result = await self.step_all()
            if result["dialogue"] is not None:
                replies.append(result["dialogue"])
            if result["state"] == "PENDING_INPUT" and self.dialogue.info()["revision"] != revision:
                # Input arrived while the contact was reading/planning. Replan on
                # the next bounded round; don't run an implementation on stale intent.
                continue
            if result["state"] != "RUNNING":
                return {**result, "rounds": rounds, "applications": replies}
        return {**result, "state": "LIMIT", "rounds": max_rounds, "applications": replies}
