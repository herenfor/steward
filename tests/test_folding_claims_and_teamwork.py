"""Stage 6 offline acceptance at ContextStore, Agent and workbench boundaries."""
import asyncio
import json
import os
import shutil
import sys

import pytest

from agent.cache import prefix_diagnostics
from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.dialogue_store import Dialogue
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.packet import digest, encode
from agent.teamwork import compose_blind_review, time_travel_fork
from agent.toolpack import register_standard_tools
from agent.tools import Tool, ToolRegistry
from agent.view_tools import VIEW_TOOLS, ViewTools
from agent.views import ContextSelection, ViewContext
from agent.workspace import WorkspaceTools
from agent_runtime.batch import BatchRunner, TaskSpec


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Stage 6 tests must run offline")
    monkeypatch.setattr("socket.socket.connect", forbidden)
    monkeypatch.setattr("agent.model.urlopen", forbidden)


def call(tool, args=None, *, key="turn"):
    return ModelReply(tool_calls=[ToolCall(key, tool, args or {})])


def registry():
    tools = ToolRegistry()
    register_standard_tools(tools)
    tools.register(Tool("fail", "emit a failed diagnostic", lambda _: [
        sys.executable, "-B", "-c", "import sys; print('original-failure-'*180,file=sys.stderr); sys.exit(1)"]))
    tools.register(Tool("verify", "assert fixed content", lambda _: [
        sys.executable, "-B", "-c", "from pathlib import Path; assert Path('rule').read_text().startswith('fixed'); print('success-detail-'*190)"],
        verifier=True))
    return tools


def _workbench(store, replies=(), **args):
    return ContextWorkbench(store, Agent(FakeModel(list(replies)), registry(), BatchRunner(3), **args), max_parallel=3)


def _messages(store, cursor):
    return [message for message, _ in store.execution_context(cursor).request_parts()]


def _pairs(messages):
    pending = set()
    result = []
    for item in messages:
        if "tool_calls" in item:
            assert not pending
            calls = item["tool_calls"]
            pending = {call["id"] for call in calls}
            result.append(calls)
        elif item["role"] == "tool":
            assert item["tool_call_id"] in pending
            pending.remove(item["tool_call_id"])
            result.append(item["tool_call_id"])
    assert not pending
    return result


def test_causal_fold_preserves_pairs_raw_evidence_and_post_fold_prefix(tmp_path):
    async def exercise():
        db, workspace = tmp_path / "state.db", tmp_path / "work"
        old = "unfinished\n" + "old evidence line\n" * 250
        with ContextStore(db) as store:
            worker = _workbench(store, [
                ModelReply(tool_calls=[ToolCall("fail", "fail", {}),
                    ToolCall("read", "read_file", {"branch_id": "current", "path": "rule"})]),
                call("patch_file", {"path": "rule", "expected_sha256": digest(old), "edits": [{"old": "unfinished", "new": "fixed"}]}),
                call("verify"),
            ])
            root = worker.compose("fix", workspace, tools=("fail", "verify", "patch_file"), required_verifiers=("verify",))
            (workspace / "rule").write_text(old)
            with pytest.raises(ContextNotReady, match="RUNNING/READY"):
                store.fold_epoch(root)
            failed = await worker.step(root)
            with pytest.raises(ValueError, match="VALID"):
                store.fold_epoch(failed.context_id)
            changed = await worker.step(failed.context_id)
            checked = await worker.step(changed.context_id)
            head = checked.context_id
            branch_id = store.branch_at(head).branch_id
            raw_history, before = store.history(head), _messages(store, branch_id)
            raw_nodes = store.db.execute("SELECT * FROM context_nodes ORDER BY rowid").fetchall()
            ledger = store.fold_epoch(head)
            assert store.fold_epoch(head) == ledger
            assert [entry["state"] for entry in ledger["covered_failures"]] == ["FAILED"]
            assert ledger["file_changes"][0]["kind"] == "added" and ledger["file_changes"][0]["touches"] == 2
            assert ledger["attestations"][0]["status"] == "VALID"
            assert store.history(head) == raw_history
            assert store.db.execute("SELECT * FROM context_nodes ORDER BY rowid").fetchall() == raw_nodes
        with ContextStore(db) as store:
            after = _messages(store, branch_id)
            assert _pairs(after) == _pairs(before)
            assert len(encode(after).encode()) < len(encode(before).encode()) * 0.5
            folded = [json.loads(m["content"]) for m in after if m["role"] == "tool"]
            reasons = {result["reason"] for result in folded if result.get("folded_old_generation")}
            assert reasons == {"covered_execution_failure", "read_file_version_replaced", "covered_command_output"}
            reference = next(result["read_context"] for result in folded if result.get("reason") == "covered_execution_failure")
            worker = _workbench(store, [
                call("read_context", reference, key="expand"),
                call("read_file", {"branch_id": "current", "path": "rule"}, key="fresh"),
                ModelReply(text="complete"),
            ])
            expanded = await worker.step(head)
            assert "original-failure-" in expanded.report.records[0].result["text"]
            reread = await worker.step(expanded.context_id)
            assert (await worker.step(reread.context_id)).done
            requests = [event.payload for event in worker.executor.trace.of_kind("model_request")]
            assert [request["packet"]["state"]["regime"] for request in requests] == ["epoch_fold", "steady_step", "steady_step"]
            assert all(item["previous_in_execution"]["reason"] == "append_only" for item in prefix_diagnostics(requests)[1:])
            assert store.history(head) == raw_history
    asyncio.run(exercise())


def _capsule(store, root):
    return json.loads(store.view(root).capsule)


def test_claim_file_invalidates_on_one_byte_or_deletion_and_capsule_freezes(tmp_path):
    workspace = tmp_path / "work"
    with ContextStore(tmp_path / "db") as store:
        root = store.compose("audit", workspace)
        (workspace / "rule").write_text("fixed")
        claim = store.claim_step(root, 8, 2)
        checked = store.complete_step(claim, [{"role": "assistant", "content": "observed"}], {}, done=False)
        with pytest.raises(ValueError, match="anchor"):
            store.record_claim(checked.head_id, "unanchored")
        with pytest.raises(ValueError, match="1000"):
            store.record_claim(checked.head_id, "x"*1001, files=["rule"])
        card = store.record_claim(checked.head_id, "File version works", files=[(checked.head_id, "rule")])
        assert store.claims_for(checked.head_id)[0]["constraint_ids"] == [root]
        valid = store.compose("consume", base_context=checked.head_id)
        assert _capsule(store, valid)["anchored_claims"][0]["status"] == "VALID"
        (workspace / "rule").write_text("fixes")
        modified = store.append(checked.branch_id, [])
        assert store.claim_status(card) == {"status": "STALE", "reason": "file_modified", "path": "rule"}
        stale = store.compose("consume changed version", base_context=modified)
        assert _capsule(store, stale)["anchored_claims"][0]["status"] == "STALE"
        assert _capsule(store, valid)["anchored_claims"][0]["status"] == "VALID"
        (workspace / "rule").unlink()
        deleted = store.append(checked.branch_id, [])
        assert store.claim_status(card, current_tree_id=store.node_tree(deleted))["reason"] == "file_modified"


def _apply(dialogue, *tasks):
    snapshot = dialogue.snapshot()
    heads = {item["name"]: item["head_context_id"] for item in snapshot["tasks"]}
    plan = dialogue.save(snapshot, {"reply": "Continue", "actions": [
        {"task": task, "expected_head": heads[task], "action": "continue",
         "reason": "requirements revised", "assignment": None, "context_ids": [], "tools": []}
        for task in tasks]})
    return {task: result["context_id"] for task, result in dialogue.apply(plan["id"])["changes"].items()}


def test_claim_tracks_task_supersedes_without_cross_task_pollution(tmp_path):
    dialogue_dir = tmp_path / "dialogue"
    dialogue_dir.mkdir()
    with ContextStore(tmp_path / "db") as store:
        roots = {name: store.compose(name) for name in ("alpha", "beta")}
        worker = _workbench(store, [call("list_sources"), call("list_sources")])
        heads = {name: asyncio.run(worker.step(root)).context_id for name, root in roots.items()}
        dialogue = Dialogue.create(store, "tasks", dialogue_dir, tasks=heads)
        old = dialogue.receive("original shared terms")
        applied = _apply(dialogue, "alpha", "beta")
        alpha, beta = applied["alpha"], applied["beta"]
        store.record_claim(alpha, "Alpha follows shared terms", constraints=[old])
        beta_card = store.record_claim(beta, "Beta follows shared terms", constraints=[old])
        alpha_card = store.claims_for(alpha)[0]["id"]
        dialogue.receive("replace beta conditions")
        _apply(dialogue, "beta")
        assert store.claim_status(beta_card)["reason"] == "constraint_superseded"
        assert store.claim_status(alpha_card)["status"] == "VALID"
        beta_view = store.compose("audit beta", base_context=beta)
        assert _capsule(store, beta_view)["anchored_claims"][0]["status"] == "STALE"
        dialogue.receive("replace alpha conditions")
        _apply(dialogue, "alpha")
        assert store.claim_status(alpha_card)["reason"] == "constraint_superseded"
        downstream = store.compose("audit alpha", base_context=alpha)
        assert _capsule(store, downstream)["anchored_claims"][0]["status"] == "STALE"


def test_no_claim_keeps_old_capsule_bytes_and_default_tools(tmp_path):
    with ContextStore(tmp_path / "db") as store:
        root = store.compose("no claim", tmp_path / "work")
        view = store.view(root)
        metadata = json.loads(ViewContext(store, view).reference()["content"])
        metadata.pop("read")
        metadata.update(workspace_tree_id=store.node_tree(root), workspace_files=[],
                        workspace_file_total=0, workspace_files_truncated=False)
        assert view.capsule == encode(metadata)
        assert [item["function"]["name"] for item in VIEW_TOOLS] == [
            "read_context", "read_file", "list_sources", "attach_context", "read_handoff"]
        assert set(ViewTools(registry(), store, view).names()) == {"read_context", "read_file", "list_sources", "attach_context"}


def test_standard_patch_is_atomic_hash_locked_and_path_confined(tmp_path):
    workspace = tmp_path / "work"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.write_text("keep")
    (workspace / "escape").symlink_to(outside)
    file = workspace / "rule"
    file.write_text("token token\n")
    file.chmod(0o751)
    with ContextStore(workspace / "db") as store:
        from agent.snapshots import database_files
        tools = registry()
        with pytest.raises(ValueError, match="bound physical"):
            tools.build("patch_file", {}, "unbound")
        bound = WorkspaceTools(tools.select(("patch_file",)), workspace, protected_paths=database_files(store))
        async def patch(**args):
            runner = BatchRunner(1)
            spec = bound.build("patch_file", args, "patch")
            assert isinstance(spec, TaskSpec)
            return (await runner.run([spec])).records[0]
        old = digest("token token\n")
        conflict = asyncio.run(patch(path="rule", expected_sha256="f"*64, content="wrong"))
        assert conflict.state.value == "FAILED" and "does not match" in str(conflict.error)
        duplicate = asyncio.run(patch(path="rule", expected_sha256=old, edits=[{"old": "token", "new": "x"}]))
        assert duplicate.state.value == "FAILED" and "uniquely" in str(duplicate.error)
        for path in ("../outside", "escape", "db", "db-wal", "db-shm"):
            denied = asyncio.run(patch(path=path, expected_sha256=None, content="denied"))
            assert isinstance(denied.error, PermissionError), path
        assert file.read_text() == "token token\n" and outside.read_text() == "keep"
        fixed = asyncio.run(patch(path="rule", expected_sha256=old,
            edits=[{"old": "token", "new": "fixed", "replace_all": True}]))
        assert fixed.result == {"path": "rule", "old_sha256": old, "new_sha256": digest("fixed fixed\n")}
        assert file.read_text() == "fixed fixed\n" and file.stat().st_mode & 0o777 == 0o751
        new = asyncio.run(patch(path="new", expected_sha256=None, content=""))
        assert new.result["old_sha256"] is None and (workspace / "new").read_bytes() == b""


def test_standard_search_pagination_ignores_binary_external_and_symlinks(tmp_path):
    root = tmp_path / "work"
    root.mkdir()
    (root / ".stewardignore").write_text("*.log\n")
    (root / "z.txt").write_text("needle at z")
    (root / "a.txt").write_text("different\nneedle " + "x"*400)
    (root / "skip.log").write_text("needle")
    (root / "bin").write_bytes(b"\x00needle")
    (root / "large").write_bytes(b"needle" + b"z"*(2*1024*1024))
    (root / "build").mkdir()
    (root / "build/no.txt").write_text("needle")
    bound = WorkspaceTools(registry(), root)
    async def run(name, args):
        return (await BatchRunner(1).run([bound.build(name, args, "search")])).records[0]
    first = asyncio.run(run("grep_files", {"pattern": "n[e]+dle", "regex": True, "limit": 1})).result
    assert first["next_offset"] == 1
    assert first["matches"][0]["path"] == "a.txt" and first["matches"][0]["line_number"] == 2
    assert len(first["matches"][0]["text"]) == 300
    second = asyncio.run(run("grep_files", {"pattern": "needle", "offset": 1})).result
    assert [row["path"] for row in second["matches"]] == ["z.txt"]
    assert second["next_offset"] is None
    globs = asyncio.run(run("glob_files", {"pattern": "*"})).result
    assert [row["path"] for row in globs["files"]] == [".stewardignore", "a.txt", "bin", "large", "z.txt"]
    (root / "link.txt").symlink_to(tmp_path / "outside")
    assert isinstance(asyncio.run(run("glob_files", {})).error, PermissionError)
    assert isinstance(asyncio.run(run("grep_files", {"pattern": "needle"})).error, PermissionError)


def test_blind_review_inherits_candidate_tree_without_candidate_graph(tmp_path):
    async def exercise():
        source = tmp_path / "source"
        source.mkdir()
        (source / "rule").write_text("baseline\n")
        with ContextStore(tmp_path / "db") as store:
            baseline = store.create([], source)
            (source / "rule").write_text("candidate\n")
            candidate = store.advance(baseline, [{"role": "assistant", "content": "trust the author's conclusion"}])
            linked = store.advance(candidate, [])
            shutil.rmtree(source)
            before = set(tmp_path.iterdir())
            with pytest.raises(PermissionError, match="must not reach"):
                compose_blind_review(store, "reject exposed contract", candidate_context=candidate,
                                     baseline_context=baseline, contract_sources={"linked": linked})
            root = compose_blind_review(store, "blind", candidate_context=candidate, baseline_context=baseline)
            assert store.node_tree(root) == store.node_tree(candidate)
            assert store.links(root)["sources"] == [baseline]
            with pytest.raises(PermissionError, match="must not reach"):
                store.offer_sources(root, {"late": linked})
            assert candidate not in {item["id"] for item in store.walk([root])}
            ordinary = store.compose("normal context", base_context=candidate)
            assert candidate in store.links(ordinary)["sources"]
            worker = _workbench(store, [
                call("read_context", {"context_id": candidate}),
                call("spawn_probe", {"goal": "compare files", "max_steps": 4}),
                call("read_file", {"branch_id": "current", "path": "rule"}),
                call("workspace_diff", {"context_id": baseline}),
                call("return_probe", {"conclusion": "File changed", "evidence": [
                    {"context_id": root, "path": "rule", "start_line": 1, "end_line": 1}]}),
                ModelReply(text="reviewed")])
            denied = await worker.step(root)
            assert isinstance(denied.report.records[0].error, PermissionError)
            await worker.step(denied.context_id)
            read = await worker.step(store.active_head(root))
            assert read.report.records[0].result["text"] == "candidate\n"
            diff = await worker.step(read.context_id)
            assert "+candidate" in diff.report.records[0].result["text"] and "-baseline" in diff.report.records[0].result["text"]
            await worker.step(diff.context_id)
            parent = store.active_head(root)
            evidence = json.loads(store.node(parent)["messages"][0]["content"])["evidence"][0]
            assert evidence["kernel_verified"] and evidence["kernel_excerpt"] == "candidate"
            assert (await worker.step(parent)).done and set(tmp_path.iterdir()) == before
    asyncio.run(exercise())


def test_time_travel_negative_reference_and_race_parking_with_hard_gate(tmp_path):
    async def exercise():
        source = tmp_path / "source"
        source.mkdir()
        (source / "rule").write_text("historical")
        with ContextStore(tmp_path / "db") as store:
            baseline = store.create([], source)
            (source / "rule").write_text("damaged")
            dead = store.advance(baseline, [{"role": "assistant", "content": "failed detour"}])
            shutil.rmtree(source)
            checked = call("patch_file", {"path": "rule", "expected_sha256": digest("historical"), "content": "fixed"})
            worker = _workbench(store)
            recovered = worker.time_travel_fork(baseline, "retry", tmp_path / "recover",
                dead_end_context=dead, negative_refs=[ContextSelection(dead, message_index=0)])
            assert (tmp_path / "recover/rule").read_text() == "historical"
            assert store.node_tree(recovered) == store.node_tree(baseline)
            assert _capsule(store, recovered)["time_travel"]["state"]["negative"][0]["context_id"] == dead
            assert "failed detour" not in encode(_messages(store, store.view(recovered).execution_id))
            fast = _workbench(store, [checked, call("verify"), ModelReply(text="done")]).executor
            fake = _workbench(store, [ModelReply(text="I claim success"), ModelReply(text="Still no proof"),
                                      ModelReply(text="Still no proof")]).executor
            slow = _workbench(store, [call("glob_files"), call("glob_files"),
                call("spawn_probe", {"goal": "inspect", "max_steps": 2}),
                call("read_file", {"branch_id": "current", "path": "rule"})]).executor
            result = await worker.speculative_race(recovered, "race",
                {name: tmp_path / name for name in ("fake", "fast", "slow")},
                executors={"fake": fake, "fast": fast, "slow": slow},
                tools=("patch_file", "verify", "glob_files"), verifiers=("verify",),
                probe_enabled=True, cleanup_losers=True)
            assert result["winner"]["name"] == "fast" and result["rounds"] == 3
            assert _capsule(store, result["winner"]["view_context_id"])["time_travel"]["state"]["negative"][0]["context_id"] == dead
            candidates = {item["name"]: item for item in result["candidates"]}
            assert candidates["fake"]["state"] == "RUNNING" and candidates["fake"]["phase"] == "READY"
            assert candidates["slow"]["phase"] == "READY" and len(slow.model.calls) == 3
            assert all(candidates[name]["cleaned"] and not (tmp_path / name).exists() for name in ("fake", "slow"))
            assert (tmp_path / "fast/rule").read_text() == "fixed"
            from agent.snapshots import read_file
            assert read_file(store, candidates["slow"]["context_id"], "rule")[0] == b"historical"
            assert "verification_gate_rejected" in encode(store.history(candidates["fake"]["context_id"]))
            assert store.node(store.branch(candidates["slow"]["branch_id"]).head_id)["messages"][0]["role"] == "tool"
    asyncio.run(exercise())


def test_race_does_not_cancel_sibling_or_reclaim_unknown_workspace(tmp_path):
    class BrokenModel(FakeModel):
        async def complete(self, messages):
            raise RuntimeError("injected model fault")

    async def exercise():
        source = tmp_path / "source"
        source.mkdir()
        (source / "rule").write_text("fixed")
        with ContextStore(tmp_path / "db") as store:
            baseline = store.create([], source)
            worker = _workbench(store)
            bad = Agent(BrokenModel([]), registry(), BatchRunner(1))
            good = _workbench(store, [call("verify"), ModelReply(text="checked")]).executor
            result = await worker.speculative_race(baseline, "race", [tmp_path / "bad", tmp_path / "good"],
                executors=[bad, good], tools=["verify"], verifiers=["verify"], cleanup_losers=True)
            first, second = result["candidates"]
            assert first["state"] == "UNKNOWN" and first["error"]["type"] == "RuntimeError"
            assert (tmp_path / "bad").exists() and not first["cleaned"]
            assert result["winner"] == second and second["state"] == "COMPLETE"
    asyncio.run(exercise())
