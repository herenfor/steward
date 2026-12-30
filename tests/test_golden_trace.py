"""Offline golden traces at the loop/model and client/wire boundaries."""
import ast
import asyncio
import json
import sys
import uuid
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from importlib.util import resolve_name
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock

import pytest

from agent_runtime.batch import BatchRunner
from steward import context, snapshots
from steward.dag import Store
from steward.llm import (
    _ACTIVE_BRANCH, ModelReply, OpenAIStreamClient, RequestRecord, Telemetry, ToolCall, Usage,
)
from steward.loop import RunResult, run_branch, step
from steward.tools import TOOL_NAMES, Tools
from steward.workflows import speculative_race

CHECK = 'python3 -c "assert True"'
WRAPPED = 'echo wrap && ' + CHECK
PAD = 'x' * 512
SYSTEM = r'''You are a pragmatic software engineer working in the repository at the current working directory.
- Use `read`, `glob`, and `grep` for file inspection and search. During unknown-code investigation, follow the trail with parallel `read`/`glob`/`grep` calls in a single turn; on large files, use `read(..., outline=true)` to map symbol line numbers before reading target `offset`/`limit` slices.
- Use `edit` for targeted replacements (including multi-hunk `edits` or multi-file `*** Begin Patch` via `patch`) and `write` for new files or full rewrites. Any file modification must go through `edit` or `write`.
- Use `bash` for compilers, typechecks, test suites, git status/diff, or CLI tools. Long `bash` output is automatically saved to a session spill file (`full output at <path>`) that `read` and `grep` can inspect directly — do not redirect command logs to `/tmp`. Never pipe tests, builds or checks to `head` or `tail`. Always check `[exit code: N]`.
- Batch independent searches and targeted reads. When behavior, callers, edge cases and existing work are clear, edit. Investigate further for specific gaps. Combine related changes in one `edit(patch=...)` or `edit(file_path=..., edits=[...])` call.
- Fix the root cause cleanly with minimal, idiomatic code, run the relevant checks/tests to verify, and stop with a concise summary once checks pass.'''

CONTEXT = {"role": "context", "content": r'''Workspace note: this directory has no .git repository; use read/glob/grep instead of git commands.

To verify workspace changes, pass each configured command to bash verbatim. The configured commands are ["python3 -c \"assert True\""]'''}


@pytest.fixture
def repo(tmp_path):
    ws = tmp_path / "ws"
    ws.mkdir()
    (ws / "big").write_text(f"old\n{PAD}\n")
    (ws / "small").write_text("ok\n")
    with Store(tmp_path / "state.db") as store:
        tools = Tools(db=store.db, workspace=ws, spill_dir=tmp_path / "spill",
                      verification_commands=(CHECK,))
        yield store, store.create_root(ws), tools


class RecordingModel:
    def __init__(self, *replies):
        self.replies = iter(replies)
        self.requests = []

    async def complete(self, messages, tools, *, branch_id):
        self.requests.append(deepcopy((branch_id, messages, tools)))
        return next(self.replies)


def wire(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def user(text):
    return {"role": "user", "content": text}


def assistant(*calls):
    return {"role": "assistant", "content": None, "tool_calls": [
        {"id": c.call_id, "type": "function", "function": {
            "name": c.name, "arguments": json.dumps(c.arguments, ensure_ascii=False)}} for c in calls
    ]}


def tool(call, text):
    return {"role": "tool", "tool_call_id": call.call_id, "content": text}


def test_loop_golden_trace(repo):
    store, branch, tools = repo
    base = store.tree_id(branch)
    task = "Update big and verify."
    store.append_user(branch, task)
    big = ToolCall("big", "read", {"file_path": "big"})
    small = ToolCall("small", "read", {"file_path": "small"})
    sub = ToolCall("sub", "read", {"file_path": "big", "offset": 2, "limit": 1})
    edit = ToolCall("edit", "edit", {"file_path": "big", "old_string": "old", "new_string": "new"})
    fresh = replace(sub, call_id="fresh")  # Same bytes, but the edit invalidated this range.
    wrap = ToolCall("wrap", "bash", {"command": WRAPPED})
    check = ToolCall("check", "bash", {"command": CHECK})
    model = RecordingModel(
        ModelReply(tool_calls=[big, small]), ModelReply(tool_calls=[sub, edit]),
        ModelReply(tool_calls=[fresh, wrap]), ModelReply(text="Done?"),
        ModelReply(tool_calls=[check]), ModelReply(text="Verified."),
    )
    events = []
    result = asyncio.run(run_branch(store, branch, model, tools, BatchRunner(4), on_event=events.append))

    edited = store.tree_id(branch)
    assert result == RunResult(branch, "COMPLETE", 5, "Verified.", edited, None, 0,
                               {"read": 4, "edit": 1, "bash": 2})
    assert edited != base
    assert [e["tree_id"] for e in events if e["type"] == "step.committed"] == [base] + [edited] * 4
    assert [(e["type"], e["call_id"]) for e in events if e.get("call_id") in {"big", "small"}] == [
        ("tool.started", "big"), ("tool.started", "small"), ("tool.finished", "big"), ("tool.finished", "small")]
    assert [(r["command"], r["exit_code"], r["tree_id"]) for r in store.receipts(branch)] == [
        (WRAPPED, 0, edited), (CHECK, 0, edited)]

    start = [{"role": "system", "content": SYSTEM}, user(task), CONTEXT]
    reads = [*start, assistant(big, small), tool(big, f"1: old\n2: {PAD}\n\n(End of file - total 2 lines)"),
             tool(small, "1: ok\n\n(End of file - total 1 lines)")]
    changed = [*reads, assistant(sub, edit), tool(sub, "[Unchanged in context: big lines 2-2 (of 2 lines) "
                                                      "are identical to the earlier read of lines 1-2 above.]"),
               tool(edit, f"Updated big (lines 1-1):\n1: new\n2: {PAD}")]
    wrapped = [*changed, assistant(fresh, wrap), tool(fresh, f"2: {PAD}\n\n(End of file - total 2 lines)"),
               tool(wrap, "wrap\n[exit code: 0]\n[steward: wrapped command does not record a verification "
                    f"receipt; run '{CHECK}' verbatim.]")]
    correction = [*wrapped, {"role": "assistant", "content": "Done?"},
                  {"role": "context", "content": f"Run these checks on the current tree: '{CHECK}' (missing)"}]
    verified = [*wrapped, assistant(check), tool(check, "[exit code: 0]")]
    for (bid, messages, defs), expected in zip(model.requests, [start, reads, changed, wrapped,
                                                                correction, verified], strict=True):
        assert bid == branch
        assert defs == tools.definitions()
        assert wire(messages) == wire(expected)


class FoldModel(RecordingModel):
    soft_fold_tokens = 3000
    hard_context_tokens = 4000

    def __init__(self, *replies):
        super().__init__(*replies)
        self.bind_cache_group = Mock()
        self.telemetry = Telemetry()
        self.telemetry.clear_gauge = Mock(wraps=self.telemetry.clear_gauge)

    def seed_gauge(self, branch, messages, tokens):
        self.telemetry.observe(branch, messages, RequestRecord(branch, tokens, 0, tokens, 0, 0, 1))


def test_soft_fold_handoff_and_anchored_claim(repo):
    store, branch, tools = repo
    store.append_user(branch, "Inspect big.")
    model = FoldModel(
        ModelReply(text="Read it.\nNo change.", tool_calls=[ToolCall("r", "read", {"file_path": "big"})]),
        ModelReply(text="SUMMARY: Inspected big.\nCLAIM: big | First line is old."),
    )
    model.seed_gauge(branch, [{"role": "system", "content": SYSTEM}, user("Inspect big."), CONTEXT], 3000)
    result = asyncio.run(step(store, branch, model, tools, BatchRunner(4)))
    assert result.folded
    main, handoff = model.requests
    assert (main[0], main[2]) == (branch, tools.definitions())
    assert (handoff[0], handoff[2]) == (f"{branch}:handoff", None)
    assert handoff[1][-1] == {"role": "context", "content": context.HANDOFF_PROMPT}
    model.bind_cache_group.assert_called_once_with(f"{branch}:handoff", branch)
    model.telemetry.clear_gauge.assert_called_once_with(branch)
    assert model.telemetry.token_gauge(branch) is None
    fold, = store.folds(branch)
    assert fold['receipt'] == ('[Earlier work folded: 3 messages | epoch #1]\n## Mission & Ledger\n'
                               f'{context.NOGIT_NOTE}\n'
                               'verification=missing; changed_files=0 (+0/-0)\n## Cognitive Handoff\n'
                               'SUMMARY: Inspected big.\n## Command Receipts\n'
                               '## Recon Evidence Index (checkpoint snapshot)\nbig | inspected: 1-2 | claim')

    assert store.stale_claims(branch) == []
    (tools.workspace / "big").write_text("new\n")
    store.append_user(branch, "Revisit.", tree_id=snapshots.capture(store.db, tools.workspace))
    claim, = store.stale_claims(branch)
    assert (claim["text"], claim["paths"]) == ("First line is old.", ["big"])


def test_preflight_at_hard_limit_rebuilds_transient_hints(repo):
    store, branch, tools = repo
    old = {"role": "assistant", "content": "old work " * 200}
    store.append_user(branch, "Original task.")
    store.append_node(branch, [CONTEXT, old])
    store.append_user(branch, "Continue.")
    hint = "[steward: lease renewed]"
    system = {"role": "system", "content": SYSTEM}
    latest = user("Continue.\n\n" + hint)
    model = FoldModel(ModelReply(text="Done."))
    # Exactly at the guard including transient bytes; without the gauge this prompt fits.
    model.seed_gauge(branch, [system, user("Original task."), CONTEXT, old, latest], model.hard_context_tokens)
    result = asyncio.run(step(store, branch, model, tools, BatchRunner(4), _lease_hint=hint))
    assert result.folded and result.state == "COMPLETE"
    model.telemetry.clear_gauge.assert_called_once_with(branch)
    assert model.telemetry.token_gauge(branch) is None
    receipt = ('[Earlier work folded: 2 messages | epoch #1]\n## Mission & Ledger\n'
               f'{context.NOGIT_NOTE}\n'
               'verification=missing; changed_files=0 (+0/-0)\n## Cognitive Handoff\nSUMMARY: '
               + old['content'][:240] + '\n## Command Receipts\n## Recon Evidence Index (checkpoint snapshot)')
    check_only = {"role": "context", "content": context.CHECK_NOTE_PREFIX + json.dumps([CHECK], ensure_ascii=False)}
    rebuilt = [system, user("Original task."), user(receipt), user("Continue."),
               {**check_only, "content": check_only["content"] + "\n\n" + hint}]
    assert model.requests == [(branch, rebuilt, tools.definitions())]
    assert store.node(result.head_id)["messages"] == [check_only, {"role": "assistant", "content": "Done."}]


class WireClient(OpenAIStreamClient):
    def __init__(self, api, *replies):
        super().__init__("http://offline", "test", api=api)
        self.replies = iter(replies)
        self.requests = []

    def _stream_once(self, payload):
        self.requests.append((_ACTIVE_BRANCH.get(), deepcopy(payload)))
        return next(self.replies)


@pytest.mark.parametrize("api", ["responses", "chat"])
def test_closing_and_handoff_pin_tools(repo, api):
    _, branch, tools = repo
    client = WireClient(api, ModelReply(text="Map."), ModelReply(text="Done."), ModelReply(text="Summary."))
    handoff = f"{branch}:handoff"
    client.bind_cache_group(handoff, branch)
    start = [user("Inspect.")]
    tail = [*start, {"role": "assistant", "content": "Map."}]
    asyncio.run(client.complete(start, tools=tools.definitions(), branch_id=branch))
    asyncio.run(client.complete([*tail, user("Close.")], tools=None, branch_id=branch))
    asyncio.run(client.complete([*tail, user("Hand off.")], tools=None, branch_id=handoff))
    assert [(bid, p["tool_choice"]) for bid, p in client.requests] == [
        (branch, "auto"), (branch, "none"), (handoff, "none")]
    schemas = [wire(p["tools"]) for _, p in client.requests]
    assert schemas[0] == schemas[1] == schemas[2]
    assert client.telemetry.summary()["append_only_rate"] == 1.0


def test_race_recon_and_every_candidate_share_wire_prefix(repo, tmp_path):
    store, branch, tools = repo
    # Both candidates stop without edits; neither can cancel the other's request.
    client = WireClient("responses", ModelReply(tool_calls=[ToolCall("r", "read", {"file_path": "small"})]),
                        ModelReply(text="Mapped."), ModelReply(text="Done."), ModelReply(text="Done."))
    race = asyncio.run(speculative_race(
        store, store.branch(branch).head_id, "Inspect small.", client, BatchRunner(4),
        recon_steps=2, workspaces=[tmp_path / "one", tmp_path / "two"], spill_dir=tools.spill_dir))
    assert race.recon_steps == len(race.results) == 2
    assert Counter(bid for bid, _ in client.requests) == {race.recon_branch: 2, **dict.fromkeys(race.results, 1)}
    first = client.requests[0][1]
    assert [t["name"] for t in first["tools"]] == ["bash", "edit", "glob", "grep", "read", "write"]
    seen_keys = set()
    for bid, payload in client.requests:
        expected_key = str(uuid.uuid5(uuid.NAMESPACE_OID, bid))
        assert payload["prompt_cache_key"] == expected_key
        seen_keys.add(expected_key)
        assert wire(payload["tools"]) == wire(first["tools"])
    assert len(seen_keys) == 3


def sse(*events):
    return BytesIO(b"".join(b"data: " + wire(e) + b"\n\n" for e in events) + b"data: [DONE]\n\n")


PARSED = ModelReply(text="Read.", reasoning="Plan.", tool_calls=[ToolCall("r", "read", {"file_path": "big"})],
                    usage=Usage(11, 4, 7, 5, 16, 2), finish_reason="tool_calls", service_tier="default", model="test")


def test_responses_sse_and_json_parity():
    client = OpenAIStreamClient("http://offline", "test", api="responses")
    items = [
        {"type": "reasoning", "id": "rs_1", "encrypted_content": "opaque",
         "summary": [{"type": "summary_text", "text": "Plan."}]},
        {"type": "message", "role": "assistant", "status": "completed",
         "content": [{"type": "output_text", "text": "Read.", "annotations": []}]},
        {"type": "function_call", "id": "fc_1", "call_id": "r", "name": "read", "arguments": '{"file_path":"big"}'},
    ]
    response = {"status": "completed", "output": items, "service_tier": "default", "usage": {
        "input_tokens": 11, "input_tokens_details": {"cached_tokens": 4},
        "output_tokens": 5, "output_tokens_details": {"reasoning_tokens": 2}}}
    streamed = client._parse_responses_sse(sse(
        {"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Plan."},
        {"type": "response.output_text.delta", "output_index": 1, "delta": "Read."},
        {"type": "response.output_item.added", "output_index": 2, "item": {**items[2], "arguments": ""}},
        {"type": "response.function_call_arguments.delta", "output_index": 2, "delta": items[2]["arguments"]},
        {"type": "response.output_item.done", "output_index": 2, "item": {**items[2], "arguments": ""}},
        {"type": "response.completed", "response": response}))
    plain = client._parse_responses_json(wire(response))
    assert replace(streamed, ttft_ms=None) == plain == replace(PARSED, response_items=items)


def test_chat_sse_and_json_parity():
    client = OpenAIStreamClient("http://offline", "test", api="chat")
    fn = {"name": "read", "arguments": '{"file_path":"big"}'}
    call = {"id": "r", "type": "function", "function": fn}
    message = {"role": "assistant", "reasoning_content": "Plan.", "content": "Read.", "tool_calls": [call]}
    meta = {"service_tier": "default", "usage": {"prompt_tokens": 11, "prompt_tokens_details": {"cached_tokens": 4},
                                               "completion_tokens": 5, "completion_tokens_details": {"reasoning_tokens": 2}}}
    streamed = client._parse_sse(sse(
        {"choices": [{"delta": {"reasoning_content": "Plan.", "content": "Read.", "tool_calls": [
            {**call, "index": 0, "function": {"name": "read", "arguments": '{"file_path":'}}]}}]},
        {"choices": [{"delta": {"tool_calls": [{"index": 0, "function": {"arguments": '"big"}'}}]},
                      "finish_reason": "tool_calls"}]},
        {**meta, "choices": []}))
    plain = client._parse_nonstream(wire({**meta, "choices": [{"message": message, "finish_reason": "tool_calls"}]}))
    assert replace(streamed, ttft_ms=None) == plain == PARSED


def test_steward_import_boundaries_and_tool_surface():
    assert TOOL_NAMES == ("read", "edit", "write", "glob", "grep", "bash")
    for path in sorted((Path(__file__).resolve().parents[1] / "steward").glob("*.py")):
        allowed = sys.stdlib_module_names | {"agent_runtime", "steward"}
        allowed -= {"sqlite3"}
        if path.name not in {"bridge.py", "gc.py", "mcp.py"}:
            allowed -= {"subprocess"}
        for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [resolve_name("." * node.level + (node.module or ""), "steward")]
            else:
                continue
            for name in names:
                assert name.partition(".")[0] in allowed, f"{path.name}:{node.lineno} imports {name}"
