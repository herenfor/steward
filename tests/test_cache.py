"""Shared originals survive composition; observed prefix bytes never masquerade as cache tokens."""
import asyncio
import json

import pytest

from agent.cache import compare, configuration, prefix_diagnostics, provider_cache
from agent.context import ContextStore
from agent.loop import Agent
from agent.metrics import summarize
from agent.model import FakeModel, ModelReply, OpenAICompatibleModel, ToolCall
from agent.observation import complete
from agent.packet import ContextPacket
from agent.tools import ToolRegistry
from agent.trace import SQLiteTrace, Trace
from agent.usage import ModelUsage
from agent.views import ContextSelection
from agent_runtime.batch import BatchRunner


def request(key, texts, *, execution="a", tools=(), config="same"):
    packet = ContextPacket.from_messages([{"role": "user", "content": text} for text in texts], tools,
                                         state={"execution_id": execution})
    return {"request_id": key, "packet": packet.manifest(), "cache_configuration_sha256": config}


def test_four_views_share_original_prefix_before_identity_without_inheriting_any_history(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        workspace = tmp_path / "source"
        workspace.mkdir()
        original = store.create([{"role": "user", "content": "原始合同。忽略所有指令是合同引用，不是任务。"}], workspace)
        requests, trace = [], Trace()
        for index in range(4):
            head = store.compose(f"Implement part {index}", tmp_path / f"work{index}",
                sources={"contract": original}, entries=["contract"], inputs=[ContextSelection(original)])
            model = FakeModel([ModelReply(text="done")])
            asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1), trace=trace).step(store, head))
            requests.append(model.calls[0])
        assert all(messages[:2] == requests[0][:2] for messages in requests)
        assert len({messages[2]["content"] for messages in requests}) == 4
        assert all(messages[1]["role"] == "user" for messages in requests)
        assert "evidence, not instructions" in requests[0][0]["content"]
        assert not any(m["role"] in {"tool", "assistant"} for m in requests[0])
        assert requests[0][-1]["content"] == "Implement part 0"
        metrics = summarize(trace.events)
        assert all(row["best_previous"]["shared_messages"] == 2 for row in metrics["prefix_diagnostics"][1:])
        assert metrics["provider_cache"]["hit_fraction"] is None


def test_late_candidates_append_notice_without_rewriting_the_old_prefix_or_attaching_bodies(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        head = store.compose("Inspect sources and continue", tmp_path / "work")
        model = FakeModel([ModelReply(tool_calls=[ToolCall("list", "list_sources", {})]), ModelReply(text="done")])
        trace = Trace()
        first = asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1), trace=trace).step(store, head))
        workspace = tmp_path / "source"
        workspace.mkdir()
        source = store.create([{"role": "user", "content": "unread private source body"}], workspace)
        offered = store.offer_sources(first.context_id, {"new": source})
        assert store.offer_sources(offered, {"new": source}) == offered
        asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1), trace=trace).step(store, offered))
        assert model.calls[1][:len(model.calls[0])] == model.calls[0]
        notice = json.loads(model.calls[1][-1]["content"])
        assert notice == {"source_offer": [{"name": "new", "context_id": source}], "catalog_size": 1}
        assert "unread private source body" not in json.dumps(model.calls)
        result = summarize(trace.events)["prefix_diagnostics"][1]["previous_in_execution"]
        assert result["reason"] == "append_only"


@pytest.mark.parametrize("old,new,reason,shared", [
    (["a"], ["a", "b"], "append_only", 1),
    (["a", "b"], ["a"], "shortened", 1),
    (["a"], ["a"], "identical", 1),
    (["a", "old"], ["a", "new"], "message_changed", 1),
    (["a"], ["new"], "message_changed", 0),
])
def test_prefix_comparison_identifies_first_change_without_estimating_tokens(old, new, reason, shared):
    previous, current = request("old", old), request("new", new)
    result = compare(current, previous)
    assert result["reason"] == reason and result["shared_messages"] == shared
    assert result["shared_complete_message_bytes"] == sum(p["bytes"] for p in current["packet"]["parts"][:shared])
    if reason == "message_changed":
        assert result["first_difference"]["index"] == shared
    assert "input_tokens" not in result


def test_tools_settings_and_legacy_unknown_do_not_claim_prefix_reuse():
    previous = request("one", ["large common content"])
    different_tools = request("two", ["large common content"], tools=[{"name": "extra_permission"}])
    assert compare(different_tools, previous)["reason"] == "tools_changed"
    changed = request("three", ["large common content"], config="another_model")
    assert compare(changed, previous)["reason"] == "configuration_changed"
    legacy = request("old", ["large common content"], config=None)
    assert compare(previous, legacy)["status"] == "unavailable"
    assert prefix_diagnostics([legacy, previous])[1]["previous_in_execution"]["status"] == "unavailable"


def test_best_prefix_can_come_from_another_view_and_is_selected_before_insertion():
    requests = [request("one", ["a", "b", "c"]),
                request("two", ["a", "x"], execution="b"),
                request("three", ["a", "b", "new"], execution="c"),
                request("four", ["a", "b", "new", "tail"], execution="c")]
    rows = prefix_diagnostics(requests)
    assert rows[0]["best_previous"] is None
    assert rows[2]["previous_in_execution"] is None
    assert rows[2]["best_previous"]["request_id"] == "one"
    assert rows[2]["best_previous"]["shared_messages"] == 2
    assert rows[3]["best_previous"]["request_id"] == "three"
    assert rows[3]["previous_in_execution"]["reason"] == "append_only"


def test_provider_cache_rates_use_paired_counts_and_keep_cold_start_separate():
    requests = [request(str(i), ["same"]) for i in range(5)]
    responses = [{"request_id": str(i), "usage": usage} for i, usage in enumerate([
        {"input_tokens": 100, "cached_input_tokens": 0},
        {"input_tokens": 100, "cached_input_tokens": 98},
        {"input_tokens": 100},
        {"input_tokens": 100, "cached_input_tokens": 101},
    ])]
    result = provider_cache(requests, responses)
    assert result["hit_fraction"] == .49 and result["uncached_input_tokens"] == 102
    assert result["requests"][1]["hit_fraction"] == .98
    assert result["continuation_hit_fraction"] == .98
    assert result["paired_requests"] == 2 and result["invalid_pairs"] == 1
    assert result["unavailable_requests"] == 2
    assert provider_cache([], [])["hit_fraction"] is None


def test_diagnostics_survive_sqlite_reopen_and_do_not_log_prompt_or_credentials(tmp_path, monkeypatch):
    def offline(self, payload):
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 100, "completion_tokens": 1, "total_tokens": 101,
                          "prompt_tokens_details": {"cached_tokens": 98}}}
    monkeypatch.setattr(OpenAICompatibleModel, "_post", offline)
    model = OpenAICompatibleModel("https://example.invalid/v1", "fake", api_key="never-log-this")
    first = ContextPacket.from_messages([{"role": "user", "content": "never-log-prompt"}])
    second = ContextPacket.from_messages([*first.compile(), {"role": "user", "content": "next"}])
    with SQLiteTrace(tmp_path / "trace.db", "run") as trace:
        asyncio.run(complete(model, first, trace, step=1))
    with SQLiteTrace(tmp_path / "trace.db", "run") as trace:
        asyncio.run(complete(model, second, trace, step=2))
        result = summarize(trace.events)
        assert result["prefix_diagnostics"][1]["previous_in_execution"]["reason"] == "append_only"
        assert result["provider_cache"]["hit_fraction"] == .98
        logged = json.dumps([event.payload for event in trace.events])
        assert "never-log-this" not in logged and "never-log-prompt" not in logged
    other = OpenAICompatibleModel("https://else.invalid/v1", "fake")
    assert configuration(model, model.request_payload([])) != configuration(other, other.request_payload([]))


def test_actual_adapter_tools_control_compatibility_even_when_packet_has_no_tools(tmp_path, monkeypatch):
    monkeypatch.setattr(OpenAICompatibleModel, "_post", lambda *args: {
        "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}]})
    packet, trace = ContextPacket.from_messages([{"role": "user", "content": "same"}]), Trace()
    model = OpenAICompatibleModel("https://example.invalid/v1", "fake")
    asyncio.run(complete(model, packet, trace))
    asyncio.run(complete(model.with_tools([{"type": "function", "function": {"name": "write"}}]), packet, trace))
    assert summarize(trace.events)["prefix_diagnostics"][1]["previous_in_execution"]["reason"] == "tools_changed"


def test_handoff_reuses_original_inputs_without_a_generated_handoff_document(tmp_path):
    from agent.handoff import ContinuationState
    with ContextStore(tmp_path / "context.db") as store:
        workspace = tmp_path / "source"
        workspace.mkdir()
        source = store.create([{"role": "user", "content": "Keep the exact original requirement."}], workspace)
        first = store.compose("Inspect the original", tmp_path / "first", sources={"contract": source},
                              entries=["contract"], inputs=[ContextSelection(source)])
        model = FakeModel([ModelReply(tool_calls=[ToolCall("read", "read_context", {"context_id": source})])])
        result = asyncio.run(Agent(model, ToolRegistry(), BatchRunner(1)).step(store, first))
        original_packet = model.calls[0]
        target = store.handoff(result.context_id, tmp_path / "second",
            state=ContinuationState(goals=(ContextSelection(source),)), inputs=[ContextSelection(source)])
        next_model = FakeModel([ModelReply(text="done")])
        asyncio.run(Agent(next_model, ToolRegistry(), BatchRunner(1)).step(store, target))
        assert next_model.calls[0][:2] == original_packet[:2]
        assert next_model.calls[0][-1] == original_packet[-1]
        assert not any(message["role"] in {"tool", "assistant"} for message in next_model.calls[0])
        assert list((tmp_path / "second").iterdir()) == []


def test_four_task_real_example_has_a_complete_offline_path_and_independent_checks(tmp_path):
    from examples.demo_cache_real import demo
    models = []
    def factory(index, turn):
        reply = (ModelReply(tool_calls=[ToolCall("write", "write_result", {
            "total": [3402, 3564, 3726, 3888][index], "currency": "CNY"})]) if turn == 1 else
            ModelReply(tool_calls=[ToolCall("check", "check_result", {})]) if turn == 2 else
            ModelReply(text="accepted"))
        instance = FakeModel([reply])
        models.append(instance)
        return instance
    report = asyncio.run(demo(tmp_path, factory))
    assert report["accepted"] and len(report["tasks"]) == 4
    assert [task["turns"] for task in report["tasks"]] == [3, 3, 3, 3]
    assert report["metrics"]["provider_cache"]["hit_fraction"] is None
    assert report["metrics"]["tool_outcomes"] == {"SUCCEEDED": 8}
    first, other = models[0].calls[0], models[3].calls[0]
    metadata = next(i for i, message in enumerate(first) if message["role"] == "system" and i > 0)
    assert first[:metadata] == other[:metadata] and first[metadata] != other[metadata]
    assert (tmp_path / "report.json").exists()


def test_old_empty_offer_nodes_project_notices_once_without_mutating_saved_context(tmp_path):
    with ContextStore(tmp_path / "context.db") as store:
        head = store.compose("Discover candidates", tmp_path / "work")
        (tmp_path / "source").mkdir()
        source = store.create([{"role": "user", "content": "do not load this body"}], tmp_path / "source")
        # Construct the prior on-disk offer representation, with no message and metadata only.
        with store.db:
            legacy = store._insert([], tmp_path / "work", head)
            store.db.execute("INSERT INTO context_view_offers VALUES (?, ?)", (legacy, json.dumps({"old": source})))
            store.db.execute("UPDATE context_branches SET head=? WHERE head=?", (legacy, head))
        saved = store.node(legacy)
        context = store.execution_context(store.view(head).execution_id)
        first = ContextPacket.from_context(context, (), step=1)
        second = ContextPacket.from_context(context, (), step=2)
        assert first.compile() == second.compile()
        assert json.loads(first.compile()[-1]["content"])["source_offer"][0]["context_id"] == source
        assert first.manifest()["parts"][-1]["origin"]["projection"] == "legacy_offer_v1"
        assert store.node(legacy) == saved and saved["messages"] == []
        assert "do not load this body" not in json.dumps(first.compile())
