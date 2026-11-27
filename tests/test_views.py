"""Context views compose independent sources without inheriting histories or a workflow topology."""
import asyncio
import json
import sys

import pytest

from agent.collaboration import ContextWorkbench
from agent.context import ContextNotReady, ContextStore
from agent.loop import Agent
from agent.model import FakeModel, ModelReply, ToolCall
from agent.tools import Tool, ToolRegistry
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner, TaskSpec


def sources(store, tmp_path, count=4):
    catalog = {}
    for i in range(count):
        workspace = tmp_path / f"source{i}"
        workspace.mkdir()
        (workspace / "data.txt").write_text(f"artifact {i}")
        catalog[f"source{i}"] = store.create([{"role": "user", "content": f"original evidence {i}"}], workspace)
    return catalog


def call(name, arguments=None, call_id="same"):
    return ModelReply(tool_calls=[ToolCall(call_id, name, arguments or {})])


def test_cross_root_composition_starts_with_only_task_and_entries_not_catalog_or_source_bodies(tmp_path, monkeypatch):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path, 12)
        def forbidden(context_id):
            if context_id in catalog.values():
                raise AssertionError("source bodies must not load implicitly")
            return original(context_id)
        original = store.node
        monkeypatch.setattr(store, "node", forbidden)
        head = store.compose("investigate a local question", tmp_path / "view", sources=catalog, entries=["source0"])
        model = FakeModel([ModelReply(text="question answered")])
        result = asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, head))
        assert result.done and len(model.calls[0]) == 3
        reference = json.loads(model.calls[0][1]["content"])
        assert reference["catalog_size"] == 12
        assert reference["entries"] == [{"name": "source0", "context_id": catalog["source0"]}]
        assert "source11" not in json.dumps(model.calls[0])
        assert "original evidence" not in json.dumps(model.calls[0])
        assert list((tmp_path / "view").iterdir()) == []
        assert store.links(head)["parent"] is None
        assert store.links(head)["sources"] == [catalog["source0"]]


def test_selected_input_is_explicit_paged_evidence_not_inherited_protocol_or_ancestor_history(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        ancestor = catalog["source0"]
        child = store.advance(ancestor, [{"role": "assistant", "content": "node local fact " * 30}])
        head = store.compose("use this slice", tmp_path / "view", sources={"selected": child}, entries=["selected"],
                             inputs=[ContextSelection(child, offset=10, limit=90)])
        model = FakeModel([ModelReply(text="done")])
        asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, head))
        selected = json.loads(model.calls[0][1]["content"])["selected_evidence"]
        assert selected["context_id"] == child and len(selected["text"]) == 90
        assert selected["parent"] == ancestor
        assert "original evidence" not in json.dumps(model.calls[0])
        assert "node local fact" not in store.db.execute("SELECT inputs FROM context_views").fetchone()[0]
        assert all("tool_call_id" not in m for m in model.calls[0])


def test_candidate_must_be_attached_before_reading_and_attachment_survives_reopen(tmp_path):
    store = ContextStore(tmp_path / "contexts.db")
    catalog = sources(store, tmp_path)
    head = store.compose("combine evidence", tmp_path / "view", sources=catalog, entries=["source0"])
    model = FakeModel([call("read_context", {"context_id": catalog["source2"]}),
                       call("attach_context", {"source": "source2"})])
    executor = Agent(model, ToolRegistry(), BatchRunner(2), max_steps=8)
    first = asyncio.run(executor.step(store, head))
    second = asyncio.run(executor.step(store, first.context_id))
    assert json.loads(model.calls[1][-1]["content"])["state"] == "FAILED"
    assert "outside convergence scope" in model.calls[1][-1]["content"]
    cursor_id = store.view(head).execution_id
    store.close()
    with ContextStore(tmp_path / "contexts.db") as store:
        model = FakeModel([call("read_file", {"context_id": catalog["source2"], "path": "data.txt"}), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        third = asyncio.run(executor.step(store, second.context_id))
        done = asyncio.run(executor.step(store, third.context_id))
        assert done.done and done.steps == 4
        assert "artifact 2" in model.calls[-1][-1]["content"]
        assert store.execution(cursor_id)["max_steps"] == 8
        assert store.view(done.context_id) == store.view(head)


def test_catalog_pagination_does_not_attach_or_load_candidates(tmp_path, monkeypatch):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path, 7)
        head = store.compose("choose sources", tmp_path / "view", sources=catalog)
        original = store.node
        def forbidden(context_id):
            if context_id in catalog.values():
                raise AssertionError("listing may only expose references")
            return original(context_id)
        monkeypatch.setattr(store, "node", forbidden)
        model = FakeModel([call("list_sources", {"offset": 2, "limit": 3}), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, first.context_id))
        page = json.loads(model.calls[-1][-1]["content"])["value"]
        assert [entry["name"] for entry in page["sources"]] == ["source2", "source3", "source4"]
        assert page["total"] == 7 and page["next_offset"] == 5
        assert all(not entry["attached"] for entry in page["sources"])
        assert not set(catalog.values()).intersection(node["id"] for node in store.walk([first.context_id]))


def test_external_attachment_is_explicit_immutable_and_idempotent_between_steps(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        head = store.compose("start small", tmp_path / "view", sources=catalog, entries=["source0"])
        old = store.node(head)
        attached = store.attach_context(head, "source1")
        assert attached != head and store.node(head) == old
        assert store.node(attached)["sources"] == [catalog["source1"]]
        assert store.attach_context(attached, catalog["source1"]) == attached
        with pytest.raises(ContextNotReady, match="stale"):
            store.attach_context(head, "source2")
        model = FakeModel([call("read_context", {"context_id": catalog["source1"]}), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, attached))
        extra = store.attach_context(first.context_id, "source2")
        done = asyncio.run(executor.step(store, extra))
        assert "original evidence 1" in model.calls[-1][-1]["content"]
        assert done.steps == 2
        assert sum(m["role"] == "user" for m in store.history(done.context_id)) == 1
        with pytest.raises(ContextNotReady):
            store.attach_context(done.context_id, "source3")


def test_view_tool_selection_is_enforced_and_denials_reach_model_without_execution(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        registry = ToolRegistry()
        registry.register(Tool("allowed", "write a marker", lambda _: [sys.executable, "-c", "print('allowed')"]))
        def forbidden(_):
            raise AssertionError("unselected tool must not even build a command")
        registry.register(Tool("forbidden", "must remain hidden", forbidden))
        head = store.compose("limited tools", tmp_path / "view", tools=["allowed"])
        class BoundFake(FakeModel):
            def with_tools(self, definitions):
                names = {item["function"]["name"] for item in definitions}
                assert "allowed" in names and "forbidden" not in names
                return self
        model = BoundFake([call("forbidden"), call("allowed"), ModelReply(text="done")])
        executor = Agent(model, registry, BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        second = asyncio.run(executor.step(store, first.context_id))
        done = asyncio.run(executor.step(store, second.context_id))
        assert done.done and "not selected" in model.calls[1][-1]["content"]
        assert "allowed" in model.calls[-1][-1]["content"]
        assert registry.names() == ["allowed", "forbidden"]


def test_recompose_completed_view_with_an_independent_source_without_inheriting_unused_catalog(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        original = store.compose("local question", tmp_path / "first", sources=catalog, entries=["source0"])
        model = FakeModel([ModelReply(text="local conclusion")])
        done = asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, original))
        next_head = store.compose("another question", tmp_path / "next", sources={
            "earlier_result": done.context_id, "independent": catalog["source3"]},
            entries=["earlier_result"], inputs=[ContextSelection(done.context_id)])
        model = FakeModel([call("read_context", {"context_id": catalog["source2"]}),
                           call("attach_context", {"source": "independent"}),
                           call("read_context", {"context_id": catalog["source3"]}), ModelReply(text="combined")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        current = asyncio.run(executor.step(store, next_head))
        while current.state == "RUNNING":
            current = asyncio.run(executor.step(store, current.context_id))
        assert "local conclusion" in model.calls[0][1]["content"]
        assert "original evidence" not in json.dumps(model.calls[0])
        assert "outside convergence scope" in model.calls[1][-1]["content"]
        assert "original evidence 3" in model.calls[-1][-1]["content"]
        assert store.db.execute("SELECT count(*) FROM context_decisions").fetchone()[0] == 0
        assert store.db.execute("SELECT count(*) FROM context_continuations").fetchone()[0] == 0


@pytest.mark.parametrize("arguments", [{"offset": -1}, {"limit": 0}, {"limit": 51}, {"offset": True}, {"extra": 1}])
def test_invalid_catalog_requests_are_tool_errors_the_model_can_correct(tmp_path, arguments):
    with ContextStore(tmp_path / "contexts.db") as store:
        head = store.compose("question", tmp_path / "view")
        model = FakeModel([call("list_sources", arguments), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        done = asyncio.run(executor.step(store, first.context_id))
        assert done.done and json.loads(model.calls[-1][-1]["content"])["state"] == "FAILED"


def test_unapproved_source_cannot_be_attached_by_model_or_caller(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        head = store.compose("restricted scope", tmp_path / "view", sources={"known": catalog["source0"]})
        with pytest.raises(PermissionError, match="approved catalog"):
            store.attach_context(head, catalog["source3"])
        model = FakeModel([call("attach_context", {"source": catalog["source3"]}), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, first.context_id))
        assert "approved catalog" in model.calls[-1][-1]["content"]
        assert catalog["source3"] not in {node["id"] for node in store.walk([first.context_id])}


@pytest.mark.parametrize("options", [
    {"entries": ["missing"]}, {"tools": ["read_context"]}, {"tools": "echo"},
    {"inputs": [{"context_id": "not a selection"}]}, {"entries": ["source0", "source0"]},
])
def test_invalid_view_configuration_does_not_create_workspace_or_cursor(tmp_path, options):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        with pytest.raises(ValueError):
            store.compose("question", tmp_path / "view", sources=catalog, **options)
        assert not (tmp_path / "view").exists()
        assert store.db.execute("SELECT count(*) FROM context_views").fetchone()[0] == 0
        assert store.db.execute("SELECT count(*) FROM context_branches").fetchone()[0] == 0


def test_selected_inputs_must_be_in_initial_scope_and_workspaces_are_not_shared(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        with pytest.raises(PermissionError, match="initial entry scope"):
            store.compose("question", tmp_path / "view", sources=catalog,
                          inputs=[ContextSelection(catalog["source1"])])
        with pytest.raises(ValueError, match="overlap"):
            store.compose("question", tmp_path / "source0" / "nested", sources=catalog)
        assert not (tmp_path / "view").exists()
        assert not (tmp_path / "source0" / "nested").exists()


def test_view_registration_rolls_back_and_preserves_existing_directories(tmp_path):
    import sqlite3
    with ContextStore(tmp_path / "contexts.db") as store:
        store.db.execute("CREATE TRIGGER reject_view BEFORE INSERT ON context_views "
                         "BEGIN SELECT RAISE(ABORT, 'registration failed'); END")
        store.db.commit()
        with pytest.raises(sqlite3.IntegrityError, match="registration failed"):
            store.compose("question", tmp_path / "view")
        assert not (tmp_path / "view").exists()
        assert store.db.execute("SELECT count(*) FROM context_nodes").fetchone()[0] == 0
        (tmp_path / "existing").mkdir()
        (tmp_path / "existing" / "sentinel").write_text("preserve")
        with pytest.raises(FileExistsError):
            store.compose("question", tmp_path / "existing")
        assert (tmp_path / "existing" / "sentinel").read_text() == "preserve"


def test_external_attachment_cannot_race_an_active_model_turn(tmp_path):
    async def run():
        with ContextStore(tmp_path / "contexts.db") as store:
            catalog = sources(store, tmp_path)
            head = store.compose("question", tmp_path / "view", sources=catalog)
            entered, release = asyncio.Event(), asyncio.Event()
            class Waiting(FakeModel):
                async def complete(self, messages):
                    entered.set()
                    await release.wait()
                    return await super().complete(messages)
            executor = Agent(Waiting([ModelReply(text="done")]), ToolRegistry(), BatchRunner(1))
            task = asyncio.create_task(executor.step(store, head))
            await entered.wait()
            cursor = store.branch(store.view(head).execution_id)
            with pytest.raises(ContextNotReady, match="attachment boundary"):
                store.attach_context(cursor.head_id, "source0")
            with pytest.raises(ContextNotReady, match="safe step boundary"):
                store.offer_sources(cursor.head_id, {"new": catalog["source0"]})
            release.set()
            assert (await task).done
    asyncio.run(run())


def test_selected_source_tool_protocol_is_quoted_as_evidence_not_replayed(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        (tmp_path / "source").mkdir()
        source = store.create([{"role": "assistant", "content": None, "tool_calls": [{
            "id": "old-call", "type": "function", "function": {"name": "old_tool", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "old-call", "content": "original result"}], tmp_path / "source")
        head = store.compose("inspect protocol evidence", tmp_path / "view", sources={"evidence": source},
                             entries=["evidence"], inputs=[ContextSelection(source)])
        model = FakeModel([ModelReply(text="done")])
        asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, head))
        assert "old-call" in model.calls[0][1]["content"]
        assert all("tool_calls" not in message and message["role"] != "tool" for message in model.calls[0])


def test_selected_tool_provider_can_supply_trusted_coroutines(tmp_path):
    class Provider(ToolRegistry):
        def names(self):
            return ["calculate"]
        def definitions(self):
            return [{"type": "function", "function": {"name": "calculate", "parameters": {"type": "object"}}}]
        def build(self, name, arguments, task_id):
            async def calculate():
                return {"answer": 42}
            return TaskSpec(task_id, calculate, 1)
    with ContextStore(tmp_path / "contexts.db") as store:
        head = store.compose("compute", tmp_path / "view", tools=["calculate"])
        model = FakeModel([call("calculate"), ModelReply(text="done")])
        executor = Agent(model, Provider(), BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        asyncio.run(executor.step(store, first.context_id))
        assert json.loads(model.calls[-1][-1]["content"])["value"] == {"answer": 42}


def test_newly_created_source_can_be_offered_midway_without_automatic_attachment(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        head = store.compose("investigate changing evidence", tmp_path / "view")
        original_definition = store.db.execute("SELECT catalog FROM context_views").fetchone()[0]
        executor = Agent(FakeModel([call("list_sources")]), ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, head))
        (tmp_path / "later").mkdir()
        late = store.create([{"role": "user", "content": "new evidence after work started"}], tmp_path / "later")
        offered = store.offer_sources(first.context_id, {"fresh": late})
        assert late not in {node["id"] for node in store.walk([offered])}
        assert store.db.execute("SELECT catalog FROM context_views").fetchone()[0] == original_definition
        assert store.view(head).catalog == {"fresh": late}
        assert store.offer_sources(offered, {"fresh": late}) == offered
        model = FakeModel([call("list_sources"), call("attach_context", {"source": "fresh"}),
                           call("read_context", {"context_id": late}), ModelReply(text="updated conclusion")])
        executor.model = model
        current = asyncio.run(executor.step(store, offered))
        while current.state == "RUNNING":
            current = asyncio.run(executor.step(store, current.context_id))
        assert json.loads(model.calls[1][-1]["content"])["value"]["sources"] == [
            {"name": "fresh", "context_id": late, "attached": False}]
        assert "new evidence after work started" in model.calls[-1][-1]["content"]
        assert current.done and current.steps == 5


def test_offers_cannot_rebind_source_labels_or_leak_unused_grants_into_a_new_view(tmp_path):
    with ContextStore(tmp_path / "contexts.db") as store:
        catalog = sources(store, tmp_path)
        head = store.compose("local task", tmp_path / "view", sources={"first": catalog["source0"]})
        offered = store.offer_sources(head, {"new": catalog["source1"]})
        with pytest.raises(ValueError, match="rebound"):
            store.offer_sources(offered, {"new": catalog["source2"]})
        other = store.compose("inspect result only", tmp_path / "other", sources={"old": offered}, entries=["old"])
        model = FakeModel([call("read_context", {"context_id": catalog["source1"]}), ModelReply(text="done")])
        executor = Agent(model, ToolRegistry(), BatchRunner(1))
        first = asyncio.run(executor.step(store, other))
        asyncio.run(executor.step(store, first.context_id))
        assert "outside convergence scope" in model.calls[-1][-1]["content"]


def test_four_views_share_executor_without_leaking_tool_selection_or_workspace(tmp_path):
    async def run():
        with ContextStore(tmp_path / "contexts.db") as store:
            registry = ToolRegistry()
            names = [f"write_part{i}" for i in range(4)]
            for index, name in enumerate(names):
                code = f"from pathlib import Path; Path('part{index}.txt').write_text('{index}')"
                registry.register(Tool(name, "write assigned part", lambda _, code=code: [sys.executable, "-c", code]))
            bound_models = []
            class BoundFake(FakeModel):
                def with_tools(self, definitions):
                    selected = {item["function"]["name"] for item in definitions} & set(names)
                    assert len(selected) == 1
                    bound = FakeModel([call(selected.pop())])
                    bound_models.append(bound)
                    return bound
            heads = [store.compose(f"write part {i}", tmp_path / f"view{i}", tools=[name])
                     for i, name in enumerate(names)]
            workbench = ContextWorkbench(store, Agent(BoundFake([]), registry, BatchRunner(4)), max_parallel=4)
            results = await asyncio.gather(*(workbench.step(head) for head in heads))
            task_ids = []
            for index, result in enumerate(results):
                assert result.state == "RUNNING" and result.report.records[0].result.returncode == 0
                assert [path.name for path in (tmp_path / f"view{index}").iterdir()] == [f"part{index}.txt"]
                task_ids.append(result.report.records[0].task_id)
                assert bound_models[index].calls[0][-1]["content"] == f"write part {index}"
            assert len(set(task_ids)) == 4
            assert registry.names() == names
    asyncio.run(run())
