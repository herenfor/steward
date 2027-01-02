"""Causal session trace builder, terminal tree renderer, and offline HTML Flight Recorder.

All causal graph queries go through ``Store`` and ``snapshots`` (zero SQLite
or SQL in Python).  The HTML viewer is 100% self-contained with zero external
network resources and strict XSS / ``</script>`` escaping.
"""
from __future__ import annotations

import heapq
import json
import re
import time
from collections import Counter
from dataclasses import replace
from pathlib import Path
from typing import Any

from . import config, context, snapshots, workflows
from .dag import EFFECT_INTENT, Branch, Store

TRACE_SCHEMA = "steward.trace.v1"
MAX_NODE_DIFF_BYTES = 48_000
MAX_TOTAL_DIFF_BYTES = 512_000
MAX_SESSION_DIFF_BYTES = 256_000
_DIFF_TRUNCATED_NOTICE = "\n... [diff truncated in trace]\n"
_TOOL_PREVIEW_CHARS = 240
_SPILL_PATH_RE = re.compile(r"full output at ([^\]]+)\]")


def _truncate_utf8(text: str, max_bytes: int, suffix: str) -> tuple[str, int, bool]:
    """Truncate ``text`` cleanly on UTF-8 boundaries to at most ``max_bytes``."""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text, len(raw), False
    suffix_bytes = suffix.encode("utf-8")
    budget = max(0, max_bytes - len(suffix_bytes))
    if budget <= 0:
        clipped = suffix.lstrip("\n")
        return clipped, len(clipped.encode("utf-8")), True
    body = raw[:budget].decode("utf-8", errors="ignore")
    if "\n" in body and not body.endswith("\n"):
        trimmed = body.rsplit("\n", 1)[0]
        if trimmed:
            body = trimmed
    result = body + suffix
    return result, len(result.encode("utf-8")), True


def _is_race_workspace(workspace: Path | None) -> bool:
    if workspace is None:
        return False
    return any(part.startswith("steward-race-") for part in workspace.parts)


def _classify_branch(branch: Branch, chain: list[dict],
                     active_branch_id: str | None) -> str:
    if branch.branch_id == active_branch_id:
        return "active"
    if branch.system_prompt == workflows.REVIEW_SYSTEM_PROMPT:
        return "review"
    if branch.system_prompt == workflows.PROBE_SYSTEM_PROMPT:
        return "probe"
    if _is_race_workspace(branch.workspace):
        return "candidate"
    for node in chain:
        for message in node.get("messages", []):
            text = str(message.get("content", ""))
            if (message.get("role") == "user"
                    and ("\n\nStrategy: " in text or text.startswith("[Race candidate "))):
                return "candidate"
    return "fork"


def _parse_tool_arguments(raw: Any) -> tuple[Any, str]:
    if isinstance(raw, dict):
        return raw, json.dumps(raw, ensure_ascii=False, indent=2)
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}, "{}"
        try:
            parsed = json.loads(text)
        except ValueError:
            return raw, raw
        return parsed, json.dumps(parsed, ensure_ascii=False, indent=2)
    return raw, json.dumps(raw, ensure_ascii=False)


def _preview_text(text: str, limit: int = _TOOL_PREVIEW_CHARS) -> str:
    compact = " ".join(text.splitlines()).strip()
    if len(compact) <= limit:
        return compact
    return compact[: max(0, limit - 1)].rstrip() + "…"


def _parse_node_messages(raw_messages: list[dict]) -> dict[str, Any]:
    user_parts: list[str] = []
    assistant_parts: list[str] = []
    reasoning_parts: list[str] = []
    normalized_messages: list[dict[str, Any]] = []
    tool_calls_list: list[dict[str, Any]] = []
    tool_results_list: list[dict[str, Any]] = []
    tool_results_by_id: dict[str, dict[str, Any]] = {}
    tool_counter: Counter[str] = Counter()

    for message in raw_messages:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role", "unknown"))
        content = message.get("content")
        text = content if isinstance(content, str) else (
            "" if content is None else json.dumps(content, ensure_ascii=False)
        )
        reasoning = message.get("reasoning_content")
        if not isinstance(reasoning, str):
            reasoning = ""

        if role == "user":
            if text:
                user_parts.append(text)
            user_msg: dict[str, Any] = {"role": "user", "content": text}
            if raw_images := message.get("images"):
                user_msg["images"] = [
                    {"mime_type": img.get("mime_type"), "blob_sha256": img.get("blob_sha256")}
                    for img in raw_images if isinstance(img, dict)
                ]
            normalized_messages.append(user_msg)
        elif role == "assistant":
            if text:
                assistant_parts.append(text)
            if reasoning:
                reasoning_parts.append(reasoning)
            parsed_calls: list[dict[str, Any]] = []
            for call in message.get("tool_calls") or []:
                if not isinstance(call, dict):
                    continue
                fn = call.get("function") if isinstance(call.get("function"), dict) else {}
                call_id = str(call.get("id") or "")
                name = str(fn.get("name") or call.get("name") or "unknown")
                args_obj, args_pretty = _parse_tool_arguments(
                    fn.get("arguments") if "arguments" in fn else call.get("arguments")
                )
                tool_counter[name] += 1
                entry = {
                    "id": call_id,
                    "name": name,
                    "arguments": args_obj,
                    "arguments_text": args_pretty,
                    "result": None,
                }
                parsed_calls.append(entry)
                tool_calls_list.append(entry)
            normalized_messages.append({
                "role": "assistant",
                "content": text,
                "reasoning_content": reasoning,
                "reasoning_chars": len(reasoning),
                "tool_calls": [
                    {"id": c["id"], "name": c["name"], "arguments": c["arguments"]}
                    for c in parsed_calls
                ],
            })
        elif role == "tool":
            call_id = str(message.get("tool_call_id") or "")
            failed = context.tool_result_failed(text)
            rc = context.exit_code(text)
            spill_match = _SPILL_PATH_RE.search(text)
            spill_path = spill_match.group(1) if spill_match else None
            res: dict[str, Any] = {
                "tool_call_id": call_id,
                "content": text,
                "preview": _preview_text(text),
                "length": len(text),
                "failed": failed,
                "has_steward_hint": "[steward:" in text,
                "has_spill": spill_path is not None or ("spill" in text.lower() and (
                    "saved" in text.lower() or "path" in text.lower() or "output" in text.lower()
                )),
            }
            if rc is not None:
                res["exit_code"] = rc
            if spill_path is not None:
                res["spill_path"] = spill_path
            if '_steward_effect' in message:
                res['_steward_effect'] = message['_steward_effect']
            tool_results_list.append(res)
            if call_id:
                tool_results_by_id[call_id] = res
            norm_tool: dict[str, Any] = {
                "role": "tool",
                "tool_call_id": call_id,
                "content": text,
                "preview": res["preview"],
                "length": res["length"],
                "failed": failed,
            }
            if rc is not None:
                norm_tool["exit_code"] = rc
            if spill_path is not None:
                norm_tool["spill_path"] = spill_path
            normalized_messages.append(norm_tool)
        elif role == EFFECT_INTENT:
            normalized_messages.append({**message, 'content': f"External intent: {message.get('title', '')}"})
        else:
            normalized_messages.append({"role": role, "content": text})
        if '_steward_effect' in message:
            normalized_messages[-1]['_steward_effect'] = message['_steward_effect']

    for call in tool_calls_list:
        if call["id"] and call["id"] in tool_results_by_id:
            call["result"] = tool_results_by_id[call["id"]]

    if not raw_messages:
        kind = "root"
    elif normalized_messages and normalized_messages[0]['role'] == EFFECT_INTENT:
        kind = EFFECT_INTENT
    elif tool_calls_list:
        kind = "tool_step"
    elif user_parts and not assistant_parts:
        kind = "user"
    elif assistant_parts and not user_parts:
        kind = "assistant"
    else:
        kind = "mixed"

    reasoning_joined = "\n\n".join(reasoning_parts)
    return {
        "kind": kind,
        "messages": normalized_messages,
        "user_text": "\n\n".join(user_parts),
        "assistant_text": "\n\n".join(assistant_parts),
        "reasoning_content": reasoning_joined,
        "reasoning_chars": len(reasoning_joined),
        "tool_calls": tool_calls_list,
        "tool_results": tool_results_list,
        "tool_summary": dict(tool_counter),
    }


def _read_session_runs(runs_path: Path | str | None,
                       session_id: str | None) -> list[dict]:
    if not runs_path or not session_id:
        return []
    path = Path(runs_path)
    if not path.is_file():
        return []
    rows: list[dict] = []
    try:
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict) and row.get("session_id") == session_id:
                rows.append(row)
    except OSError:
        return []
    return rows


def _aggregate_telemetry(runs: list[dict]) -> dict[str, Any]:
    calls = 0
    attempts = 0
    failed_attempts = 0
    retries = 0
    prompt_tokens = 0
    cached_tokens = 0
    uncached_tokens = 0
    completion_tokens = 0
    reasoning_tokens = 0
    elapsed_ms = 0.0
    for row in runs:
        if isinstance(row.get("elapsed_ms"), (int, float)):
            elapsed_ms += float(row["elapsed_ms"])
        telemetry = row.get("telemetry")
        if not isinstance(telemetry, dict):
            continue
        calls += int(telemetry.get("calls") or telemetry.get("requests") or 0)
        attempts += int(telemetry.get("attempts") or 0)
        failed_attempts += int(telemetry.get("failed_attempts") or 0)
        retries += int(telemetry.get("retries") or 0)
        prompt_tokens += int(telemetry.get("prompt_tokens") or 0)
        cached_tokens += int(telemetry.get("cached_tokens") or 0)
        uncached_tokens += int(telemetry.get("uncached_tokens") or 0)
        completion_tokens += int(telemetry.get("completion_tokens") or 0)
        reasoning_tokens += int(telemetry.get("reasoning_tokens") or 0)
    return {
        "runs": len(runs),
        "calls": calls,
        "attempts": attempts,
        "failed_attempts": failed_attempts,
        "retries": retries,
        "prompt_tokens": prompt_tokens,
        "cached_tokens": cached_tokens,
        "uncached_tokens": uncached_tokens,
        "completion_tokens": completion_tokens,
        "reasoning_tokens": reasoning_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "cache_hit_rate": round(cached_tokens / prompt_tokens, 4) if prompt_tokens else 0.0,
        "elapsed_ms": round(elapsed_ms, 3),
    }


def _topological_order(raw_nodes: dict[str, dict],
                       children: dict[str, list[str]],
                       first_seen: dict[str, int]) -> list[str]:
    heap: list[tuple[int, int, str]] = []
    seen: set[str] = set()
    for nid, node in raw_nodes.items():
        parent = node.get("parent")
        if parent is None or parent not in raw_nodes:
            heapq.heappush(heap, (int(node.get("created_ms") or 0), first_seen[nid], nid))
    ordered: list[str] = []
    while heap:
        _, _, nid = heapq.heappop(heap)
        if nid in seen:
            continue
        seen.add(nid)
        ordered.append(nid)
        for child_id in children.get(nid, []):
            if child_id not in seen and child_id in raw_nodes:
                child = raw_nodes[child_id]
                heapq.heappush(
                    heap,
                    (int(child.get("created_ms") or 0), first_seen[child_id], child_id),
                )
    if len(ordered) < len(raw_nodes):
        remaining = sorted(
            (nid for nid in raw_nodes if nid not in seen),
            key=lambda nid: (int(raw_nodes[nid].get("created_ms") or 0), first_seen[nid]),
        )
        ordered.extend(remaining)
    return ordered


def build_session_trace(
    store: Store,
    active_branch_id: str | None = None,
    entry: dict | None = None,
    runs_path: Path | str | None = None,
    *,
    branch_id: str | None = None,
    after_node_id: str | None = None,
    include_diffs: bool = True,
    max_diff_bytes: int | None = None,
) -> dict[str, Any]:
    """Build a complete, JSON-serializable causal trace for a Steward session."""
    entry_dict = entry if isinstance(entry, dict) else {}
    all_branches = store.branches()
    if entry_dict.get('_expired'):
        all_branches = [replace(b, state='INCOMPLETE') if b.state == 'RUNNING' else b for b in all_branches]
    if active_branch_id is None:
        active_branch_id = entry_dict.get("branch_id")
    if active_branch_id is None and all_branches:
        active_branch_id = all_branches[-1].branch_id

    chains_by_branch: dict[str, list[dict]] = {}
    folds_by_branch: dict[str, list[dict]] = {}
    receipts_by_branch: dict[str, list[dict]] = {}
    roles_by_branch: dict[str, str] = {}

    raw_nodes: dict[str, dict] = {}
    first_seen: dict[str, int] = {}
    node_branches: dict[str, list[str]] = {}
    branch_heads: dict[str, list[str]] = {}
    children: dict[str, list[str]] = {}
    node_receipts: dict[str, list[dict]] = {}
    node_folds: dict[str, list[dict]] = {}
    seen_receipt_ids: dict[str, set[int]] = {}
    seen_fold_ids: dict[str, set[int]] = {}
    counter = 0

    for branch in all_branches:
        bid = branch.branch_id
        chain = store.raw_chain(bid)
        chains_by_branch[bid] = chain
        roles_by_branch[bid] = _classify_branch(branch, chain, active_branch_id)
        folds = store.folds(bid)
        receipts = store.receipts(bid, limit=None)
        folds_by_branch[bid] = folds
        receipts_by_branch[bid] = receipts

        branch_heads.setdefault(branch.head_id, []).append(bid)
        for node in chain:
            nid = node["id"]
            if nid not in raw_nodes:
                raw_nodes[nid] = node
                first_seen[nid] = counter
                counter += 1
            branches_for_node = node_branches.setdefault(nid, [])
            if bid not in branches_for_node:
                branches_for_node.append(bid)
            parent_id = node.get("parent")
            if parent_id is not None:
                kids = children.setdefault(parent_id, [])
                if nid not in kids:
                    kids.append(nid)

        for receipt in receipts:
            nid = receipt.get("node_id")
            if not nid:
                continue
            rid = receipt.get("execution_id", receipt.get("id"))
            seen_ids = seen_receipt_ids.setdefault(nid, set())
            if rid is not None and rid in seen_ids:
                continue
            if rid is not None:
                seen_ids.add(rid)
            node_receipts.setdefault(nid, []).append({
                **receipt,
                "id": rid,
                "branch_id": receipt.get("execution_branch_id", receipt.get("branch_id")),
            })

        for fold in folds:
            nid = fold.get("checkpoint_node_id")
            if not nid:
                continue
            fid = fold.get("id")
            seen_ids = seen_fold_ids.setdefault(nid, set())
            if fid is not None and fid in seen_ids:
                continue
            if fid is not None:
                seen_ids.add(fid)
            node_folds.setdefault(nid, []).append(fold)

    recon_fork_nodes: set[str] = set()
    for node in raw_nodes.values():
        if any(
            isinstance(m, dict)
            and m.get("role") == "user"
            and str(m.get("content", "")).startswith("[Race candidate ")
            for m in node.get("messages", [])
        ):
            anc = node.get("parent")
            while anc and anc in raw_nodes and not raw_nodes[anc].get("messages"):
                anc = raw_nodes[anc].get("parent")
            if anc:
                recon_fork_nodes.add(anc)
    if recon_fork_nodes:
        for branch in all_branches:
            bid = branch.branch_id
            if roles_by_branch.get(bid) == "fork" and branch.workspace is None:
                if any(n["id"] in recon_fork_nodes for n in chains_by_branch.get(bid, [])):
                    roles_by_branch[bid] = "probe"

    ordered_ids = _topological_order(raw_nodes, children, first_seen)

    # Identify logical attachment for zero-history review forks (carry_history=False).
    non_review_ordered = [
        nid for nid in ordered_ids
        if any(roles_by_branch.get(bid) != "review" for bid in node_branches.get(nid, []))
    ]
    attached_by_branch: dict[str, tuple[str | None, str | None]] = {}
    attached_by_node: dict[str, tuple[str | None, str | None]] = {}

    for branch in all_branches:
        bid = branch.branch_id
        if roles_by_branch.get(bid) != "review":
            attached_by_branch[bid] = (None, None)
            continue
        chain = chains_by_branch.get(bid) or []
        if not chain:
            attached_by_branch[bid] = (None, None)
            continue
        root_node = chain[0]
        target_tree = root_node.get("tree_id")
        if root_node.get("parent") is not None or not target_tree:
            attached_by_branch[bid] = (None, None)
            continue
        root_ts = int(root_node.get("created_ms") or 0)
        matching = [
            nid for nid in non_review_ordered
            if nid != root_node["id"] and raw_nodes[nid].get("tree_id") == target_tree
        ]
        prior = [
            nid for nid in matching
            if int(raw_nodes[nid].get("created_ms") or 0) <= root_ts
        ]
        candidates = prior or matching
        matched_node = candidates[-1] if candidates else None
        if matched_node is not None:
            attached_by_branch[bid] = (matched_node, target_tree)
            attached_by_node[root_node["id"]] = (matched_node, target_tree)
        else:
            attached_by_branch[bid] = (None, None)

    # Compute parent_branch_id for branch topology (forks + attached reviews).
    branch_node_sets = {
        bid: {node["id"] for node in chain}
        for bid, chain in chains_by_branch.items()
    }
    branch_order = [b.branch_id for b in all_branches]
    parent_branch_map: dict[str, str | None] = {}
    fork_point_map: dict[str, str | None] = {}
    for index, branch in enumerate(all_branches):
        bid = branch.branch_id
        att_node, _att_tree = attached_by_branch.get(bid, (None, None))
        if att_node is not None:
            owners = [
                other for other in branch_order
                if other != bid
                and roles_by_branch.get(other) != "review"
                and att_node in branch_node_sets.get(other, set())
            ]
            # Prefer a branch whose head is att_node, then active, then earliest.
            head_owners = [o for o in owners if o in branch_heads.get(att_node, [])]
            if head_owners:
                parent_branch_map[bid] = head_owners[0]
            elif active_branch_id in owners:
                parent_branch_map[bid] = active_branch_id
            elif owners:
                parent_branch_map[bid] = owners[0]
            else:
                parent_branch_map[bid] = None
            fork_point_map[bid] = att_node
            continue

        earlier = branch_order[:index]
        chain = chains_by_branch.get(bid) or []
        parent_bid: str | None = None
        fork_nid: str | None = None
        for node in reversed(chain):
            nid = node["id"]
            holders = [other for other in earlier if nid in branch_node_sets.get(other, set())]
            if holders:
                parent_bid = holders[0]
                fork_nid = nid
                break
        parent_branch_map[bid] = parent_bid
        fork_point_map[bid] = fork_nid

    # Determine session baseline & active head.
    if branch_id is not None and branch_id not in chains_by_branch:
        raise ValueError(f"unknown branchId: {branch_id}")
    if after_node_id is not None and after_node_id not in raw_nodes:
        raise ValueError(f"unknown afterNodeId: {after_node_id}")

    active_branch = next((b for b in all_branches if b.branch_id == active_branch_id), None)
    base_tree = entry_dict.get("base_tree")
    if base_tree is None and active_branch is not None:
        base_tree = store.root_tree(active_branch.branch_id)
    if base_tree is None and all_branches:
        base_tree = store.root_tree(all_branches[0].branch_id)
    active_tree = active_branch.tree_id if active_branch is not None else None

    selected_pairs = list(enumerate(ordered_ids))
    if branch_id is not None:
        target_nodes = set(branch_node_sets.get(branch_id, set()))
        for bid, (att_node, _att_tree) in attached_by_branch.items():
            if att_node is not None and att_node in target_nodes:
                target_nodes.update(branch_node_sets.get(bid, set()))
        selected_pairs = [(idx, nid) for idx, nid in selected_pairs if nid in target_nodes]
    if after_node_id is not None:
        after_idx = ordered_ids.index(after_node_id)
        selected_pairs = [(idx, nid) for idx, nid in selected_pairs if idx > after_idx]

    diff_budget = MAX_TOTAL_DIFF_BYTES if max_diff_bytes is None else max(0, int(max_diff_bytes))
    session_diff_budget = MAX_SESSION_DIFF_BYTES if max_diff_bytes is None else max(0, int(max_diff_bytes))

    # Build node list with parsed messages and capped diffs vs parent tree.
    total_diff_bytes = 0
    nodes_payload: list[dict[str, Any]] = []
    for step_idx, nid in selected_pairs:
        raw = raw_nodes[nid]
        parent_id = raw.get("parent")
        parent_tree = raw_nodes[parent_id].get("tree_id") if parent_id in raw_nodes else None
        node_tree = raw.get("tree_id")

        changed_files: list[str] = []
        diff_text = ""
        diff_truncated = False
        if parent_tree and node_tree and parent_tree != node_tree:
            changed_files = snapshots.changed_files(store.db, parent_tree, node_tree)
            if include_diffs:
                remaining = diff_budget - total_diff_bytes
                if remaining <= 0:
                    diff_text = _DIFF_TRUNCATED_NOTICE.lstrip("\n")
                    diff_truncated = True
                else:
                    raw_diff = snapshots.tree_diff(store.db, parent_tree, node_tree)
                    if raw_diff:
                        limit = min(MAX_NODE_DIFF_BYTES, remaining)
                        diff_text, used_bytes, diff_truncated = _truncate_utf8(
                            raw_diff, limit, _DIFF_TRUNCATED_NOTICE
                        )
                        if diff_truncated and remaining <= MAX_NODE_DIFF_BYTES:
                            total_diff_bytes = diff_budget
                        else:
                            total_diff_bytes += used_bytes

        parsed = _parse_node_messages(raw.get("messages", []))
        att_node, att_tree = attached_by_node.get(nid, (None, None))
        nodes_payload.append({
            "index": step_idx,
            "id": nid,
            "parent": parent_id,
            "tree_id": node_tree,
            "supersedes": raw.get("supersedes"),
            "created_ms": raw.get("created_ms"),
            "branches": list(node_branches.get(nid, [])),
            "head_of": list(branch_heads.get(nid, [])),
            "children": list(children.get(nid, [])),
            "attached_to_node": att_node,
            "attached_to_tree": att_tree,
            "changed_files": changed_files,
            "diff": diff_text,
            "diff_truncated": diff_truncated,
            "receipts": list(node_receipts.get(nid, [])),
            "folds": list(node_folds.get(nid, [])),
            **parsed,
        })

    # Build branch summaries.
    branches_payload: list[dict[str, Any]] = []
    for branch in all_branches:
        bid = branch.branch_id
        chain = chains_by_branch.get(bid) or []
        role = roles_by_branch[bid]
        ref_base = base_tree or (chain[0].get("tree_id") if chain else None)
        branch_changed = (
            snapshots.changed_files(store.db, ref_base, branch.tree_id)
            if ref_base and branch.tree_id and ref_base != branch.tree_id
            else []
        )
        verdict = None
        verdict_reason = None
        if role == "review":
            for node in reversed(chain):
                for message in reversed(node.get("messages", [])):
                    if message.get("role") == "assistant" and isinstance(message.get("content"), str):
                        v, r = workflows._parse_verdict(message["content"])
                        if v != "NO_VERDICT":
                            verdict, verdict_reason = v, r
                            break
                if verdict is not None:
                    break
        att_node, att_tree = attached_by_branch.get(bid, (None, None))
        branches_payload.append({
            "branch_id": bid,
            "role": role,
            "state": branch.state,
            "head_id": branch.head_id,
            "root_id": chain[0]["id"] if chain else None,
            "tree_id": branch.tree_id,
            "workspace": str(branch.workspace) if branch.workspace else None,
            "system_prompt": branch.system_prompt,
            "created_ms": branch.created_ms,
            "node_count": len(chain),
            "node_ids": [node["id"] for node in chain],
            "changed_files": branch_changed,
            "folds": folds_by_branch.get(bid, []),
            "receipts": receipts_by_branch.get(bid, []),
            "parent_branch_id": parent_branch_map.get(bid),
            "fork_point_node": fork_point_map.get(bid),
            "attached_to_node": att_node,
            "attached_to_tree": att_tree,
            "verdict": verdict,
            "verdict_reason": verdict_reason,
        })

    # Full session diff (base_tree -> active_tree).
    session_changed_files: list[str] = []
    session_diff = ""
    session_diff_truncated = False
    if base_tree and active_tree and base_tree != active_tree:
        session_changed_files = snapshots.changed_files(store.db, base_tree, active_tree)
        if include_diffs:
            raw_session_diff = snapshots.tree_diff(store.db, base_tree, active_tree)
            if raw_session_diff:
                session_diff, _, session_diff_truncated = _truncate_utf8(
                    raw_session_diff, session_diff_budget, _DIFF_TRUNCATED_NOTICE
                )

    raw_tree_stats = snapshots.tree_stats(store.db)
    tree_stats = {
        **raw_tree_stats,
        "stored_bytes": raw_tree_stats.get("blob_stored_bytes", 0),
    }

    session_id = entry_dict.get("session_id")
    if isinstance(session_id, str) and session_id and not store.read_only:
        live_extra = config.read_live_state(session_id, store.store_root)
        if live_extra:
            entry_dict = {**entry_dict, **live_extra}
    workspace = (
        entry_dict.get("workspace")
        or (str(active_branch.workspace) if active_branch and active_branch.workspace else None)
    )
    matching_runs = _read_session_runs(runs_path, session_id)
    live_tel = entry_dict.get("live_telemetry")
    runs_for_telemetry = list(matching_runs)
    if isinstance(live_tel, dict) and (live_tel.get("calls") or live_tel.get("attempts")):
        if not matching_runs or entry_dict.get("live_unrecorded") or entry_dict.get("owner_pid"):
            in_flight = live_tel.get("in_flight")
            extra_ms = float(in_flight.get("elapsed_ms") or 0.0) if isinstance(in_flight, dict) else 0.0
            runs_for_telemetry.append({
                "telemetry": live_tel,
                "elapsed_ms": float(live_tel.get("elapsed_ms") or 0.0) + extra_ms,
            })
    telemetry = _aggregate_telemetry(runs_for_telemetry)

    unique_fold_count = sum(len(items) for items in node_folds.values())
    unique_receipt_count = sum(len(items) for items in node_receipts.values())

    return {
        "schema": TRACE_SCHEMA,
        "generated_ms": int(time.time() * 1000),
        "incremental": after_node_id is not None,
        "after_node_id": after_node_id,
        "filter_branch_id": branch_id,
        "include_diffs": include_diffs,
        "session": {
            "session_id": session_id,
            "workspace": workspace,
            "active_branch_id": active_branch.branch_id if active_branch else active_branch_id,
            "active_state": active_branch.state if active_branch else None,
            "base_node": entry_dict.get("base_node"),
            "base_tree": base_tree,
            "active_head_id": active_branch.head_id if active_branch else None,
            "active_tree_id": active_tree,
            "updated_ms": entry_dict.get("updated_ms"),
        },
        "summary": {
            "branch_count": len(branches_payload),
            "node_count": len(nodes_payload),
            "fold_count": unique_fold_count,
            "receipt_count": unique_receipt_count,
            "changed_files": session_changed_files,
            "telemetry": telemetry,
        },
        "tree_stats": tree_stats,
        "session_diff": session_diff,
        "session_diff_truncated": session_diff_truncated,
        "branches": branches_payload,
        "nodes": nodes_payload,
        "children": children,
        "branch_heads": branch_heads,
        "runs": matching_runs,
    }


def _format_bytes(size: int) -> str:
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size / (1024 * 1024):.2f} MB"


def render_trace_text(trace: dict[str, Any], *, html_path: str | Path | None = None) -> str:
    """Render a clean, scannable terminal causal tree & telemetry summary."""
    session = trace.get("session") or {}
    summary = trace.get("summary") or {}
    stats = trace.get("tree_stats") or {}
    telemetry = summary.get("telemetry") or {}
    branches = trace.get("branches") or []

    stored_bytes = int(stats.get("stored_bytes", stats.get("blob_stored_bytes", 0)) or 0)
    lines: list[str] = [
        f"session: {session.get('session_id') or '(unindexed)'}",
        f"workspace: {session.get('workspace') or '(none)'}",
        f"active: {session.get('active_branch_id') or '(none)'} ({session.get('active_state') or 'UNKNOWN'})",
        f"graph: {summary.get('branch_count', len(branches))} branches, "
        f"{summary.get('node_count', 0)} unique nodes, "
        f"{summary.get('fold_count', 0)} folds, "
        f"{summary.get('receipt_count', 0)} receipts",
        f"bonsai: trees={stats.get('trees', 0)} "
        f"keyframes={stats.get('keyframes', 0)} "
        f"deltas={stats.get('deltas', 0)} "
        f"stored={_format_bytes(stored_bytes)} ({stored_bytes} B)",
        f"telemetry: calls={telemetry.get('calls', 0)} "
        f"retries={telemetry.get('retries', 0)} "
        f"prompt={telemetry.get('prompt_tokens', 0):,} "
        f"cached={telemetry.get('cached_tokens', 0):,} "
        f"({float(telemetry.get('cache_hit_rate', 0.0)):.1%} hit) "
        f"completion={telemetry.get('completion_tokens', 0):,}"
        + (f" reasoning={telemetry.get('reasoning_tokens', 0):,}"
           if telemetry.get("reasoning_tokens") else ""),
    ]
    if html_path is not None:
        lines.append(f"html: {html_path}")

    lines.append("")
    lines.append("causal branches:")

    by_id = {b["branch_id"]: b for b in branches}
    kids_by_branch: dict[str, list[dict]] = {b["branch_id"]: [] for b in branches}
    roots: list[dict] = []
    for branch in branches:
        parent_bid = branch.get("parent_branch_id")
        if parent_bid and parent_bid in by_id and parent_bid != branch["branch_id"]:
            kids_by_branch[parent_bid].append(branch)
        else:
            roots.append(branch)

    def _describe_branch(branch: dict) -> str:
        bid = branch["branch_id"]
        role = branch.get("role", "fork")
        state = branch.get("state", "?")
        nodes_n = branch.get("node_count", 0)
        changed = branch.get("changed_files") or []
        folds_n = len(branch.get("folds") or [])
        receipts = branch.get("receipts") or []
        parts = [f"{bid} [{role}] {state} · {nodes_n} nodes"]
        if changed:
            shown = ", ".join(changed[:4]) + (f" (+{len(changed) - 4})" if len(changed) > 4 else "")
            parts.append(f"files={len(changed)} ({shown})")
        else:
            parts.append("files=0")
        parts.append(f"folds={folds_n}")
        if receipts:
            ok_count = sum(1 for r in receipts if r.get("exit_code") == 0)
            parts.append(f"receipts={len(receipts)} ({ok_count} ok)")
        else:
            parts.append("receipts=0")
        if branch.get("attached_to_node"):
            parts.append(f"attached→{str(branch['attached_to_node'])[:10]}")
        elif branch.get("fork_point_node"):
            parts.append(f"from→{str(branch['fork_point_node'])[:10]}")
        if branch.get("verdict"):
            parts.append(f"verdict={branch['verdict']}")
        return " · ".join(parts)

    visited: set[str] = set()

    def _walk(branch: dict, prefix: str, is_last: bool, is_root: bool) -> None:
        bid = branch["branch_id"]
        if bid in visited:
            return
        visited.add(bid)
        connector = "" if is_root else ("└─ " if is_last else "├─ ")
        lines.append(f"  {prefix}{connector}{_describe_branch(branch)}")
        next_prefix = prefix if is_root else prefix + ("   " if is_last else "│  ")
        children_list = kids_by_branch.get(bid) or []
        for idx, child in enumerate(children_list):
            _walk(child, next_prefix, idx == len(children_list) - 1, False)

    for idx, root in enumerate(roots):
        _walk(root, "", idx == len(roots) - 1, len(roots) == 1)
    for branch in branches:
        if branch["branch_id"] not in visited:
            _walk(branch, "", True, False)

    return "\n".join(lines)


def _safe_embedded_json(payload: dict[str, Any]) -> str:
    """Serialize JSON safe for embedding inside ``<script type="application/json">``."""
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return (
        raw.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


_HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Steward Flight Recorder</title>
<style>
:root {
  --bg: #0b1117;
  --bg-elev: #111923;
  --bg-card: #15202d;
  --bg-subtle: #0e1620;
  --bg-hover: #1b2938;
  --bg-active: #1e3147;
  --border: #223041;
  --border-strong: #32465e;
  --ink: #e6edf3;
  --ink-muted: #8b9cb3;
  --ink-dim: #63748a;
  --accent: #38bdf8;
  --emerald: #34d399;
  --emerald-bg: rgba(52, 211, 153, 0.12);
  --amber: #fbbf24;
  --amber-bg: rgba(251, 191, 36, 0.13);
  --rose: #fb7185;
  --rose-bg: rgba(251, 113, 133, 0.13);
  --violet: #a78bfa;
  --violet-bg: rgba(167, 139, 250, 0.14);
  --sky: #38bdf8;
  --sky-bg: rgba(56, 189, 248, 0.13);
  --slate: #94a3b8;
  --slate-bg: rgba(148, 163, 184, 0.13);
  --diff-add-bg: rgba(46, 160, 67, 0.16);
  --diff-add-ink: #7ee787;
  --diff-del-bg: rgba(248, 81, 73, 0.16);
  --diff-del-ink: #ffa198;
  --diff-hunk-bg: rgba(56, 189, 248, 0.11);
  --diff-hunk-ink: #79c0ff;
  --shadow: 0 1px 2px rgba(0, 0, 0, 0.35);
  --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, Helvetica, Arial, sans-serif;
  --mono: "JetBrains Mono", "SFMono-Regular", Menlo, Consolas, "Liberation Mono", monospace;
}

[data-theme="light"] {
  --bg: #f4f6f9;
  --bg-elev: #ffffff;
  --bg-card: #ffffff;
  --bg-subtle: #f8fafc;
  --bg-hover: #eef2f7;
  --bg-active: #e0eefb;
  --border: #d7dfe8;
  --border-strong: #b6c3d3;
  --ink: #17202a;
  --ink-muted: #526377;
  --ink-dim: #7b8ba0;
  --accent: #0284c7;
  --emerald: #059669;
  --emerald-bg: rgba(5, 150, 105, 0.11);
  --amber: #b45309;
  --amber-bg: rgba(217, 119, 6, 0.12);
  --rose: #e11d48;
  --rose-bg: rgba(225, 29, 72, 0.10);
  --violet: #6d28d9;
  --violet-bg: rgba(109, 40, 217, 0.10);
  --sky: #0284c7;
  --sky-bg: rgba(2, 132, 199, 0.10);
  --slate: #475569;
  --slate-bg: rgba(71, 85, 105, 0.10);
  --diff-add-bg: #e6ffec;
  --diff-add-ink: #116329;
  --diff-del-bg: #ffebe9;
  --diff-del-ink: #a40e26;
  --diff-hunk-bg: #ddf4ff;
  --diff-hunk-ink: #0550ae;
  --shadow: 0 1px 2px rgba(15, 23, 42, 0.06);
}

* { box-sizing: border-box; }
html, body {
  margin: 0;
  padding: 0;
  height: 100%;
  background: var(--bg);
  color: var(--ink);
  font-family: var(--sans);
  font-size: 13px;
  line-height: 1.5;
  -webkit-font-smoothing: antialiased;
}
button, input { font-family: inherit; font-size: inherit; color: inherit; }
code, pre, .mono { font-family: var(--mono); }

.app {
  display: flex;
  flex-direction: column;
  height: 100vh;
  overflow: hidden;
}

/* Header Telemetry Bar */
.topbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px 14px;
  padding: 10px 16px;
  background: var(--bg-elev);
  border-bottom: 1px solid var(--border);
  flex-shrink: 0;
}
.brand {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 700;
  letter-spacing: 0.04em;
  font-size: 12px;
  text-transform: uppercase;
  color: var(--ink);
}
.brand-dot {
  width: 9px;
  height: 9px;
  border-radius: 50%;
  background: var(--emerald);
  box-shadow: 0 0 0 3px var(--emerald-bg);
}
.sep { width: 1px; height: 18px; background: var(--border); }
.session-meta {
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
}
.session-id {
  font-family: var(--mono);
  font-size: 12px;
  color: var(--ink);
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 5px;
  padding: 2px 7px;
}
.ws-pill {
  font-family: var(--mono);
  font-size: 12px;
  color: var(--ink-muted);
  max-width: 240px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.badge {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-family: var(--mono);
  font-size: 11px;
  font-weight: 600;
  padding: 2px 8px;
  border-radius: 999px;
  border: 1px solid transparent;
  white-space: nowrap;
}
.badge-complete { color: var(--emerald); background: var(--emerald-bg); border-color: rgba(52,211,153,0.3); }
.badge-incomplete { color: var(--amber); background: var(--amber-bg); border-color: rgba(251,191,36,0.32); }
.badge-failed { color: var(--rose); background: var(--rose-bg); border-color: rgba(251,113,133,0.32); }
.badge-other { color: var(--sky); background: var(--sky-bg); border-color: rgba(56,189,248,0.3); }

.telemetry-strip {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-left: auto;
  flex-wrap: wrap;
}
.metric-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 3px 9px;
  font-size: 11.5px;
  color: var(--ink-muted);
}
.metric-pill strong { color: var(--ink); font-family: var(--mono); font-weight: 600; }
.cache-bar {
  width: 48px;
  height: 6px;
  background: var(--border);
  border-radius: 999px;
  overflow: hidden;
}
.cache-fill {
  height: 100%;
  background: var(--emerald);
  border-radius: 999px;
}
.theme-btn {
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 4px 10px;
  font-size: 11.5px;
  cursor: pointer;
  color: var(--ink-muted);
}
.theme-btn:hover { background: var(--bg-hover); color: var(--ink); border-color: var(--border-strong); }

/* Adaptive Workbench */
.workbench {
  display: grid;
  grid-template-columns: minmax(320px, 410px) 1fr;
  flex: 1;
  min-height: 0;
  overflow: hidden;
}
@media (max-width: 960px) {
  .workbench { grid-template-columns: 1fr; grid-template-rows: 42vh 1fr; }
}

/* Left Rail */
.rail {
  display: flex;
  flex-direction: column;
  background: var(--bg-elev);
  border-right: 1px solid var(--border);
  min-height: 0;
  overflow: hidden;
}
.rail-controls {
  padding: 10px 12px;
  border-bottom: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  gap: 8px;
  flex-shrink: 0;
}
.filter-row {
  display: flex;
  flex-wrap: wrap;
  gap: 5px;
}
.filter-pill {
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 999px;
  padding: 3px 9px;
  font-size: 11.5px;
  color: var(--ink-muted);
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 5px;
}
.filter-pill:hover { background: var(--bg-hover); color: var(--ink); }
.filter-pill.active {
  background: var(--bg-active);
  color: var(--ink);
  border-color: var(--accent);
}
.filter-count {
  font-family: var(--mono);
  font-size: 10.5px;
  opacity: 0.78;
}
.search-wrap {
  position: relative;
  display: flex;
  align-items: center;
}
.search-input {
  width: 100%;
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 6px 28px 6px 10px;
  font-size: 12px;
  color: var(--ink);
  outline: none;
}
.search-input:focus { border-color: var(--accent); }
.search-hint {
  position: absolute;
  right: 8px;
  font-family: var(--mono);
  font-size: 10.5px;
  color: var(--ink-dim);
  border: 1px solid var(--border);
  border-radius: 4px;
  padding: 0 4px;
  pointer-events: none;
}
.dag-scroll {
  flex: 1;
  overflow-y: auto;
  overflow-x: hidden;
  position: relative;
}
.dag-canvas {
  display: flex;
  align-items: stretch;
  min-height: 100%;
}
.dag-svg {
  flex-shrink: 0;
  display: block;
}
.dag-rows {
  flex: 1;
  min-width: 0;
}
.node-row {
  height: 58px;
  padding: 6px 12px 6px 4px;
  border-bottom: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  justify-content: center;
  gap: 3px;
  cursor: pointer;
  transition: background 0.08s ease;
}
.node-row:hover { background: var(--bg-hover); }
.node-row.selected {
  background: var(--bg-active);
  box-shadow: inset 3px 0 0 var(--accent);
}
.node-row-top {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
}
.step-num {
  font-family: var(--mono);
  font-size: 11px;
  color: var(--ink-dim);
  flex-shrink: 0;
}
.role-tag {
  font-family: var(--mono);
  font-size: 10px;
  font-weight: 600;
  padding: 0 5px;
  border-radius: 4px;
  text-transform: uppercase;
  flex-shrink: 0;
}
.role-active { color: var(--emerald); background: var(--emerald-bg); }
.role-review { color: var(--violet); background: var(--violet-bg); }
.role-probe { color: var(--sky); background: var(--sky-bg); }
.role-candidate { color: var(--amber); background: var(--amber-bg); }
.role-fork { color: var(--slate); background: var(--slate-bg); }

.node-title {
  font-size: 12px;
  color: var(--ink);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  flex: 1;
  min-width: 0;
}
.node-row-bot {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  overflow: hidden;
}
.chip {
  display: inline-flex;
  align-items: center;
  gap: 3px;
  font-family: var(--mono);
  font-size: 10.5px;
  padding: 1px 6px;
  border-radius: 4px;
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  color: var(--ink-muted);
  white-space: nowrap;
}
.chip-mut { color: var(--amber); border-color: rgba(251,191,36,0.35); background: var(--amber-bg); }
.chip-fold { color: var(--violet); border-color: rgba(167,139,250,0.35); background: var(--violet-bg); }
.chip-ok { color: var(--emerald); border-color: rgba(52,211,153,0.35); background: var(--emerald-bg); }
.chip-fail { color: var(--rose); border-color: rgba(251,113,133,0.35); background: var(--rose-bg); }
.chip-head { color: var(--accent); border-color: rgba(56,189,248,0.38); background: var(--sky-bg); }

.rail-footer {
  padding: 6px 12px;
  border-top: 1px solid var(--border);
  font-size: 11px;
  color: var(--ink-dim);
  display: flex;
  justify-content: space-between;
  flex-shrink: 0;
}

/* Main Inspector */
.main {
  display: flex;
  flex-direction: column;
  min-width: 0;
  min-height: 0;
  overflow: hidden;
  background: var(--bg);
}
.tabs {
  display: flex;
  align-items: center;
  gap: 2px;
  padding: 8px 16px 0;
  background: var(--bg-elev);
  border-bottom: 1px solid var(--border);
  flex-shrink: 0;
}
.tab-btn {
  background: transparent;
  border: 1px solid transparent;
  border-bottom: 2px solid transparent;
  padding: 6px 12px 8px;
  font-size: 12.5px;
  font-weight: 500;
  color: var(--ink-muted);
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.tab-btn:hover { color: var(--ink); }
.tab-btn.active {
  color: var(--ink);
  border-bottom-color: var(--accent);
}
.inspector-scroll {
  flex: 1;
  overflow-y: auto;
  padding: 16px 20px 40px;
}
.stack {
  display: flex;
  flex-direction: column;
  gap: 14px;
  max-width: 1120px;
}

/* Metadata Bar */
.meta-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 12px;
  padding: 10px 14px;
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 8px;
  box-shadow: var(--shadow);
}
.meta-kv {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 11.5px;
  color: var(--ink-muted);
}
.meta-kv code {
  color: var(--ink);
  background: var(--bg-subtle);
  padding: 1px 6px;
  border-radius: 4px;
  border: 1px solid var(--border);
}
.jump-btn {
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 4px;
  padding: 1px 7px;
  font-family: var(--mono);
  font-size: 11.5px;
  color: var(--accent);
  cursor: pointer;
}
.jump-btn:hover { background: var(--bg-hover); border-color: var(--accent); }

/* Cards & Drawers */
.card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 8px;
  overflow: hidden;
  box-shadow: var(--shadow);
}
.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 8px 13px;
  background: var(--bg-subtle);
  border-bottom: 1px solid var(--border);
  font-size: 12px;
  font-weight: 600;
  color: var(--ink);
}
.card-body {
  padding: 12px 14px;
}
.prose {
  white-space: pre-wrap;
  word-break: break-word;
  font-size: 13px;
  line-height: 1.55;
  margin: 0;
}
.code-block {
  margin: 0;
  padding: 10px 12px;
  background: var(--bg-subtle);
  border: 1px solid var(--border);
  border-radius: 6px;
  font-family: var(--mono);
  font-size: 11.8px;
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-word;
  overflow-x: auto;
  max-height: 420px;
  overflow-y: auto;
}

details.drawer {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 8px;
  overflow: hidden;
  box-shadow: var(--shadow);
}
details.drawer > summary {
  list-style: none;
  cursor: pointer;
  padding: 9px 13px;
  background: var(--bg-subtle);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  font-size: 12px;
  font-weight: 600;
  color: var(--ink);
  user-select: none;
}
details.drawer > summary::-webkit-details-marker { display: none; }
details.drawer[open] > summary { border-bottom: 1px solid var(--border); }
.drawer-body { padding: 12px 14px; }

/* Tool Cards */
.tool-card {
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 8px;
  overflow: hidden;
  box-shadow: var(--shadow);
}
.tool-head {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 8px 13px;
  background: var(--bg-subtle);
  border-bottom: 1px solid var(--border);
  flex-wrap: wrap;
}
.tool-name {
  font-family: var(--mono);
  font-size: 12px;
  font-weight: 700;
  color: var(--accent);
}
.tool-id {
  font-family: var(--mono);
  font-size: 11px;
  color: var(--ink-dim);
}
.tool-section {
  padding: 10px 13px;
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.tool-label {
  font-size: 11px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--ink-dim);
}
.steward-callout {
  padding: 8px 11px;
  border-radius: 6px;
  border: 1px solid rgba(251, 191, 36, 0.35);
  background: var(--amber-bg);
  color: var(--amber);
  font-family: var(--mono);
  font-size: 11.5px;
  white-space: pre-wrap;
  word-break: break-word;
}

/* Receipts & Folds Strip */
.ledger-strip {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.receipt-row {
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 9px 12px;
  background: var(--bg-card);
  border: 1px solid var(--border);
  border-radius: 8px;
}
.receipt-top {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.receipt-cmd {
  font-family: var(--mono);
  font-size: 12px;
  color: var(--ink);
  word-break: break-all;
}
.fold-row {
  padding: 9px 12px;
  background: var(--violet-bg);
  border: 1px solid rgba(167, 139, 250, 0.35);
  border-radius: 8px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}

/* Unified Diff Viewer */
.diff-files {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  padding: 10px 13px;
  border-bottom: 1px solid var(--border);
  background: var(--bg-subtle);
}
.file-pill {
  font-family: var(--mono);
  font-size: 11.5px;
  padding: 2px 8px;
  border-radius: 5px;
  background: var(--bg-card);
  border: 1px solid var(--border);
  color: var(--ink);
  cursor: pointer;
}
.file-pill:hover { border-color: var(--accent); color: var(--accent); }
.diff-body {
  font-family: var(--mono);
  font-size: 11.8px;
  line-height: 1.48;
  overflow-x: auto;
  max-height: 620px;
  overflow-y: auto;
}
.diff-line {
  padding: 0 13px;
  white-space: pre;
  min-height: 1.48em;
}
.diff-add { background: var(--diff-add-bg); color: var(--diff-add-ink); }
.diff-del { background: var(--diff-del-bg); color: var(--diff-del-ink); }
.diff-hunk { background: var(--diff-hunk-bg); color: var(--diff-hunk-ink); font-weight: 600; padding-top: 2px; padding-bottom: 2px; }
.diff-file { background: var(--bg-subtle); color: var(--ink); font-weight: 700; border-top: 1px solid var(--border); padding-top: 4px; padding-bottom: 4px; }
.diff-ctx { color: var(--ink-muted); }

/* Tables */
.data-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 12px;
}
.data-table th, .data-table td {
  text-align: left;
  padding: 8px 10px;
  border-bottom: 1px solid var(--border);
  vertical-align: top;
}
.data-table th {
  font-size: 11px;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--ink-dim);
  background: var(--bg-subtle);
}
.empty-state {
  padding: 28px 18px;
  text-align: center;
  color: var(--ink-muted);
  border: 1px dashed var(--border);
  border-radius: 8px;
}
</style>
</head>
<body>
<div class="app">
  <header class="topbar" id="topbar"></header>
  <div class="workbench">
    <aside class="rail">
      <div class="rail-controls">
        <div class="filter-row" id="filter-row"></div>
        <div class="search-wrap">
          <input id="search-input" class="search-input" type="search" placeholder="Filter tools, files, text, reasoning..." autocomplete="off">
          <span class="search-hint">/</span>
        </div>
      </div>
      <div class="dag-scroll" id="dag-scroll">
        <div class="dag-canvas" id="dag-canvas"></div>
      </div>
      <div class="rail-footer">
        <span id="rail-count">0 nodes</span>
        <span class="mono">j / k or ↑ / ↓</span>
      </div>
    </aside>
    <main class="main">
      <div class="tabs" id="tabs"></div>
      <div class="inspector-scroll" id="inspector"></div>
    </main>
  </div>
</div>
<script id="steward-trace-data" type="application/json">__STEWARD_TRACE_JSON__</script>
<script>
(function () {
  "use strict";

  var TRACE = JSON.parse(document.getElementById("steward-trace-data").textContent || "{}");
  var ROW_H = 58;
  var LANE_W = 16;
  var LANE_PAD = 14;
  var SVG_NS = "http://www.w3.org/2000/svg";

  var ROLE_COLORS = {
    active: "#34d399",
    review: "#a78bfa",
    probe: "#38bdf8",
    candidate: "#fbbf24",
    fork: "#94a3b8"
  };

  var branches = TRACE.branches || [];
  var nodes = TRACE.nodes || [];
  var branchById = {};
  var branchLane = {};
  branches.forEach(function (b, idx) {
    branchById[b.branch_id] = b;
    branchLane[b.branch_id] = idx;
  });
  // Put active branch on lane 0 when present for cleaner reading.
  var activeId = (TRACE.session && TRACE.session.active_branch_id) || null;
  if (activeId && branchLane[activeId] !== undefined && branchLane[activeId] !== 0) {
    var oldLane = branchLane[activeId];
    Object.keys(branchLane).forEach(function (bid) {
      if (branchLane[bid] === 0) branchLane[bid] = oldLane;
    });
    branchLane[activeId] = 0;
  }

  var nodeById = {};
  nodes.forEach(function (n) { nodeById[n.id] = n; });

  function primaryBranchOf(node) {
    var bs = node.branches || [];
    if (activeId && bs.indexOf(activeId) !== -1) return activeId;
    if (node.head_of && node.head_of.length > 0) return node.head_of[0];
    return bs[0] || null;
  }

  function primaryRoleOf(node) {
    var bid = primaryBranchOf(node);
    return (bid && branchById[bid]) ? branchById[bid].role : "fork";
  }

  function laneOf(node) {
    var bid = primaryBranchOf(node);
    if (bid && branchLane[bid] !== undefined) return branchLane[bid];
    return 0;
  }

  var state = {
    roleFilter: "all",
    query: "",
    selectedNodeId: null,
    activeTab: "step"
  };

  // Default selection: active branch head, else last node.
  if (activeId && branchById[activeId] && branchById[activeId].head_id && nodeById[branchById[activeId].head_id]) {
    state.selectedNodeId = branchById[activeId].head_id;
  } else if (nodes.length > 0) {
    state.selectedNodeId = nodes[nodes.length - 1].id;
  }

  function h(tag, attrs, children) {
    var el = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        var v = attrs[k];
        if (v === null || v === undefined || v === false) return;
        if (k === "className") el.className = v;
        else if (k === "text") el.textContent = String(v);
        else if (k.indexOf("on") === 0 && typeof v === "function") el.addEventListener(k.slice(2).toLowerCase(), v);
        else if (k === "open") { if (v) el.setAttribute("open", ""); }
        else el.setAttribute(k, String(v));
      });
    }
    if (children !== undefined && children !== null) {
      var arr = Array.isArray(children) ? children : [children];
      arr.forEach(function (c) {
        if (c === null || c === undefined || c === false) return;
        if (typeof c === "string" || typeof c === "number") el.appendChild(document.createTextNode(String(c)));
        else el.appendChild(c);
      });
    }
    return el;
  }

  function svgEl(tag, attrs) {
    var el = document.createElementNS(SVG_NS, tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        if (attrs[k] !== null && attrs[k] !== undefined) el.setAttribute(k, String(attrs[k]));
      });
    }
    return el;
  }

  function fmtNum(n) {
    return Number(n || 0).toLocaleString();
  }

  function fmtBytes(bytes) {
    var b = Number(bytes || 0);
    if (b < 1024) return b + " B";
    if (b < 1024 * 1024) return (b / 1024).toFixed(1) + " KB";
    return (b / (1024 * 1024)).toFixed(2) + " MB";
  }

  function fmtTime(ms) {
    if (!ms) return "—";
    try {
      var d = new Date(Number(ms));
      return d.toISOString().replace("T", " ").replace(/\.\d+Z$/, "Z");
    } catch (e) {
      return String(ms);
    }
  }

  function stateBadgeClass(st) {
    if (st === "COMPLETE") return "badge badge-complete";
    if (st === "INCOMPLETE") return "badge badge-incomplete";
    if (st === "FAILED") return "badge badge-failed";
    return "badge badge-other";
  }

  function baseName(p) {
    if (!p) return "(no workspace)";
    var parts = String(p).replace(/[\\/]+$/, "").split(/[\\/]/);
    return parts[parts.length - 1] || p;
  }

  function nodeMatchesRole(node, roleFilter) {
    if (roleFilter === "all") return true;
    var bs = node.branches || [];
    for (var i = 0; i < bs.length; i++) {
      var b = branchById[bs[i]];
      if (b && b.role === roleFilter) return true;
    }
    return false;
  }

  function nodeSearchHaystack(node) {
    if (node._haystack !== undefined) return node._haystack;
    var parts = [
      node.id || "",
      node.tree_id || "",
      node.user_text || "",
      node.assistant_text || "",
      node.reasoning_content || "",
      (node.changed_files || []).join(" ")
    ];
    (node.tool_calls || []).forEach(function (tc) {
      parts.push(tc.name || "");
      parts.push(tc.arguments_text || "");
      if (tc.result && tc.result.content) parts.push(tc.result.content);
    });
    (node.receipts || []).forEach(function (r) { parts.push(r.command || ""); });
    (node.folds || []).forEach(function (f) { parts.push(f.receipt || ""); });
    node._haystack = parts.join("\n").toLowerCase();
    return node._haystack;
  }

  function filteredNodes() {
    var q = state.query.trim().toLowerCase();
    return nodes.filter(function (n) {
      if (!nodeMatchesRole(n, state.roleFilter)) return false;
      if (q && nodeSearchHaystack(n).indexOf(q) === -1) return false;
      return true;
    });
  }

  function renderTopbar() {
    var topbar = document.getElementById("topbar");
    topbar.textContent = "";
    var session = TRACE.session || {};
    var summary = TRACE.summary || {};
    var tel = summary.telemetry || {};
    var stats = TRACE.tree_stats || {};
    var hitPct = Math.round(Number(tel.cache_hit_rate || 0) * 100);
    var storedBytes = stats.stored_bytes !== undefined ? stats.stored_bytes : stats.blob_stored_bytes;

    if (session.session_id) {
      document.title = "Steward Trace · " + session.session_id;
    }

    topbar.appendChild(h("div", { className: "brand" }, [
      h("span", { className: "brand-dot" }),
      h("span", { text: "Steward // Flight Recorder" })
    ]));
    topbar.appendChild(h("div", { className: "sep" }));
    topbar.appendChild(h("div", { className: "session-meta" }, [
      h("span", { className: "session-id", text: session.session_id || "(session)" }),
      h("span", { className: "ws-pill", title: session.workspace || "", text: baseName(session.workspace) }),
      h("span", { className: stateBadgeClass(session.active_state), text: session.active_state || "UNKNOWN" })
    ]));

    var retries = Number(tel.retries || 0);
    var reasoningToks = Number(tel.reasoning_tokens || 0);
    var tokSummary = fmtNum(tel.prompt_tokens) + " in / " + fmtNum(tel.completion_tokens) + " out" +
      (reasoningToks > 0 ? (" (" + fmtNum(reasoningToks) + " think)") : "");
    var cachePill = h("div", { className: "metric-pill", title: "Prompt / Cached / Completion tokens across session runs" }, [
      h("span", { text: "Tokens" }),
      h("strong", { text: tokSummary }),
      h("span", { className: "cache-bar" }, [
        h("span", { className: "cache-fill", style: "width:" + Math.max(0, Math.min(100, hitPct)) + "%" })
      ]),
      h("strong", { text: hitPct + "% cache" })
    ]);

    var retryPill = h("div", { className: "metric-pill" }, [
      h("span", { text: "Retries" }),
      h("strong", { style: retries > 0 ? "color:var(--amber)" : "", text: String(retries) })
    ]);

    var bonsaiPill = h("div", { className: "metric-pill", title: "Bonsai content-addressed snapshot store" }, [
      h("span", { text: "Bonsai" }),
      h("strong", { text: (stats.trees || 0) + " trees · " + (stats.keyframes || 0) + "kf/" + (stats.deltas || 0) + "Δ · " + fmtBytes(storedBytes) })
    ]);

    var isDark = document.documentElement.getAttribute("data-theme") !== "light";
    var themeBtn = h("button", {
      className: "theme-btn",
      type: "button",
      text: isDark ? "☀ Light" : "☾ Dark",
      onClick: function () {
        var cur = document.documentElement.getAttribute("data-theme");
        document.documentElement.setAttribute("data-theme", cur === "light" ? "dark" : "light");
        renderTopbar();
      }
    });

    topbar.appendChild(h("div", { className: "telemetry-strip" }, [
      cachePill, retryPill, bonsaiPill, themeBtn
    ]));
  }

  function renderFilters() {
    var row = document.getElementById("filter-row");
    row.textContent = "";
    var defs = [
      { id: "all", label: "All" },
      { id: "active", label: "Active" },
      { id: "review", label: "Review" },
      { id: "probe", label: "Probe" },
      { id: "candidate", label: "Candidates" }
    ];
    if (branches.some(function (b) { return b.role === "fork"; })) {
      defs.push({ id: "fork", label: "Forks" });
    }
    defs.forEach(function (d) {
      var count = nodes.filter(function (n) { return nodeMatchesRole(n, d.id); }).length;
      row.appendChild(h("button", {
        type: "button",
        className: "filter-pill" + (state.roleFilter === d.id ? " active" : ""),
        onClick: function () {
          state.roleFilter = d.id;
          renderDag();
        }
      }, [
        h("span", { text: d.label }),
        h("span", { className: "filter-count", text: String(count) })
      ]));
    });
  }

  function nodeSummaryText(node) {
    if (node.kind === "steward.effect.intent") return node.messages[0].content;
    if (node.kind === "root") {
      return node.attached_to_node ? "blind review root" : "snapshot root";
    }
    if (node.user_text) {
      var first = node.user_text.replace(/\s+/g, " ").trim();
      return first.length > 72 ? first.slice(0, 71) + "…" : first;
    }
    if (node.assistant_text) {
      var a = node.assistant_text.replace(/\s+/g, " ").trim();
      return a.length > 72 ? a.slice(0, 71) + "…" : a;
    }
    if (node.tool_calls && node.tool_calls.length > 0) {
      return node.tool_calls.map(function (c) { return c.name; }).join(", ");
    }
    return node.id;
  }

  function renderDag() {
    renderFilters();
    var visible = filteredNodes();
    var canvas = document.getElementById("dag-canvas");
    canvas.textContent = "";
    document.getElementById("rail-count").textContent = visible.length + " / " + nodes.length + " nodes";

    if (visible.length === 0) {
      canvas.appendChild(h("div", { className: "empty-state", style: "margin:14px;width:100%", text: "No nodes match current filter." }));
      return;
    }

    var rowIdxById = {};
    var usedLanes = {};
    var laneList = [];
    visible.forEach(function (n, idx) {
      rowIdxById[n.id] = idx;
      var l = laneOf(n);
      if (usedLanes[l] === undefined) {
        usedLanes[l] = true;
        laneList.push(l);
      }
    });
    laneList.sort(function (a, b) { return a - b; });
    var compactLane = {};
    laneList.forEach(function (l, i) { compactLane[l] = i; });
    var laneCount = Math.max(1, laneList.length);
    var svgW = Math.min(180, Math.max(36, LANE_PAD * 2 + (laneCount - 1) * LANE_W));
    var svgH = visible.length * ROW_H;

    var svg = svgEl("svg", {
      class: "dag-svg",
      width: svgW,
      height: svgH,
      viewBox: "0 0 " + svgW + " " + svgH
    });

    function xFor(node) {
      var l = compactLane[laneOf(node)] || 0;
      if (laneCount === 1) return svgW / 2;
      var step = Math.min(LANE_W, (svgW - LANE_PAD * 2) / Math.max(1, laneCount - 1));
      return LANE_PAD + l * step;
    }
    function yFor(idx) {
      return idx * ROW_H + ROW_H / 2;
    }

    // Draw parent->child and blind-review attachment edges.
    visible.forEach(function (n, idx) {
      var x2 = xFor(n);
      var y2 = yFor(idx);
      var role = primaryRoleOf(n);
      var color = ROLE_COLORS[role] || ROLE_COLORS.fork;

      if (n.parent && rowIdxById[n.parent] !== undefined) {
        var pIdx = rowIdxById[n.parent];
        var pNode = visible[pIdx];
        var x1 = xFor(pNode);
        var y1 = yFor(pIdx);
        var midY = (y1 + y2) / 2;
        var d = (x1 === x2)
          ? ("M " + x1 + " " + y1 + " L " + x2 + " " + y2)
          : ("M " + x1 + " " + y1 + " C " + x1 + " " + midY + ", " + x2 + " " + midY + ", " + x2 + " " + y2);
        svg.appendChild(svgEl("path", {
          d: d,
          fill: "none",
          stroke: color,
          "stroke-width": 2,
          "stroke-opacity": 0.72
        }));
      }

      if (n.attached_to_node && rowIdxById[n.attached_to_node] !== undefined) {
        var aIdx = rowIdxById[n.attached_to_node];
        var aNode = visible[aIdx];
        var ax1 = xFor(aNode);
        var ay1 = yFor(aIdx);
        var aMidY = (ay1 + y2) / 2;
        var ad = "M " + ax1 + " " + ay1 + " C " + ax1 + " " + aMidY + ", " + x2 + " " + aMidY + ", " + x2 + " " + y2;
        svg.appendChild(svgEl("path", {
          d: ad,
          fill: "none",
          stroke: ROLE_COLORS.review,
          "stroke-width": 2,
          "stroke-dasharray": "4 3",
          "stroke-opacity": 0.9
        }));
      }
    });

    // Draw node circles.
    visible.forEach(function (n, idx) {
      var cx = xFor(n);
      var cy = yFor(idx);
      var role = primaryRoleOf(n);
      var color = ROLE_COLORS[role] || ROLE_COLORS.fork;
      var isHead = (n.head_of || []).length > 0;
      var isSel = n.id === state.selectedNodeId;
      if (isSel) {
        svg.appendChild(svgEl("circle", {
          cx: cx, cy: cy, r: 9,
          fill: color, "fill-opacity": 0.22
        }));
      }
      if (isHead) {
        svg.appendChild(svgEl("circle", {
          cx: cx, cy: cy, r: 6.5,
          fill: "none", stroke: color, "stroke-width": 1.6
        }));
      }
      svg.appendChild(svgEl("circle", {
        cx: cx, cy: cy, r: n.kind === "root" ? 4.2 : 4,
        fill: n.kind === "root" ? "var(--bg-elev)" : color,
        stroke: color,
        "stroke-width": 2
      }));
    });

    var rowsWrap = h("div", { className: "dag-rows" });
    visible.forEach(function (n) {
      var role = primaryRoleOf(n);
      var top = h("div", { className: "node-row-top" }, [
        h("span", { className: "step-num", text: "#" + n.index }),
        h("span", { className: "role-tag role-" + role, text: role }),
        h("span", { className: "node-title", text: nodeSummaryText(n) })
      ]);

      var chips = [];
      var ts = n.tool_summary || {};
      var toolNames = Object.keys(ts);
      if (toolNames.length > 0) {
        var label = toolNames.map(function (k) { return k + " ×" + ts[k]; }).join(", ");
        chips.push(h("span", { className: "chip", text: label }));
      } else if (n.kind === "user") {
        chips.push(h("span", { className: "chip", text: "user" }));
      } else if (n.kind === "assistant") {
        chips.push(h("span", { className: "chip", text: "reply" }));
      } else if (n.attached_to_node) {
        chips.push(h("span", { className: "chip", text: "attached → " + n.attached_to_node.slice(0, 8) }));
      }

      if (n.changed_files && n.changed_files.length > 0) {
        chips.push(h("span", { className: "chip chip-mut", text: "● +" + n.changed_files.length + "f" }));
      }
      if (n.folds && n.folds.length > 0) {
        chips.push(h("span", { className: "chip chip-fold", text: "⊞ fold" }));
      }
      if (n.receipts && n.receipts.length > 0) {
        var allOk = n.receipts.every(function (r) { return r.exit_code === 0; });
        chips.push(h("span", {
          className: "chip " + (allOk ? "chip-ok" : "chip-fail"),
          text: (allOk ? "✓ " : "✗ ") + n.receipts.length
        }));
      }
      if (n.head_of && n.head_of.length > 0) {
        chips.push(h("span", { className: "chip chip-head", text: "HEAD" }));
      }

      var rowEl = h("div", {
        className: "node-row" + (n.id === state.selectedNodeId ? " selected" : ""),
        "data-node-id": n.id,
        onClick: function () { selectNode(n.id, false); }
      }, [top, h("div", { className: "node-row-bot" }, chips)]);
      rowsWrap.appendChild(rowEl);
    });

    canvas.appendChild(svg);
    canvas.appendChild(rowsWrap);
  }

  function renderDiffPanel(title, files, diffText, truncated) {
    var card = h("div", { className: "card" });
    card.appendChild(h("div", { className: "card-head" }, [
      h("span", { text: title }),
      h("span", { className: "chip", text: (files || []).length + " file" + ((files || []).length === 1 ? "" : "s") })
    ]));

    if (!diffText && (!files || files.length === 0)) {
      card.appendChild(h("div", { className: "card-body" }, [
        h("div", { className: "empty-state", text: "No workspace file changes." })
      ]));
      return card;
    }

    var diffBody = h("div", { className: "diff-body" });
    var anchors = {};

    if (files && files.length > 0) {
      var pillWrap = h("div", { className: "diff-files" });
      files.forEach(function (f) {
        pillWrap.appendChild(h("button", {
          type: "button",
          className: "file-pill",
          text: f,
          onClick: function () {
            if (anchors[f]) anchors[f].scrollIntoView({ behavior: "smooth", block: "start" });
          }
        }));
      });
      card.appendChild(pillWrap);
    }

    var lines = (diffText || "").split("\n");
    lines.forEach(function (line) {
      var cls = "diff-line diff-ctx";
      if (line.indexOf("--- ") === 0 || line.indexOf("+++ ") === 0 || line.indexOf("diff --git ") === 0) {
        cls = "diff-line diff-file";
      } else if (line.indexOf("@@") === 0) {
        cls = "diff-line diff-hunk";
      } else if (line.indexOf("+") === 0) {
        cls = "diff-line diff-add";
      } else if (line.indexOf("-") === 0) {
        cls = "diff-line diff-del";
      }
      var el = h("div", { className: cls, text: line });
      if (line.indexOf("--- ") === 0 || line.indexOf("+++ ") === 0) {
        var stripped = line.slice(4).replace(/^(?:base|head|a|b)\//, "");
        if (stripped && !anchors[stripped]) anchors[stripped] = el;
      }
      diffBody.appendChild(el);
    });

    card.appendChild(diffBody);
    if (truncated) {
      card.appendChild(h("div", {
        className: "steward-callout",
        style: "margin:10px 13px",
        text: "Diff truncated to preserve compact single-file trace size."
      }));
    }
    return card;
  }

  function renderToolResultContent(result) {
    var text = (result && result.content) || "";
    var lines = text.split("\n");
    var stewardLines = [];
    var regularLines = [];
    lines.forEach(function (line) {
      if (line.indexOf("[steward:") !== -1 || /spill.*saved|saved.*spill/i.test(line)) {
        stewardLines.push(line);
      } else {
        regularLines.push(line);
      }
    });
    var container = h("div", { style: "display:flex;flex-direction:column;gap:8px" });
    if (stewardLines.length > 0) {
      container.appendChild(h("div", { className: "steward-callout", text: stewardLines.join("\n") }));
    }
    var bodyText = regularLines.join("\n").trim();
    if (bodyText || stewardLines.length === 0) {
      container.appendChild(h("pre", { className: "code-block", text: bodyText || text || "(empty)" }));
    }
    return container;
  }

  function renderTabs() {
    var tabs = document.getElementById("tabs");
    tabs.textContent = "";
    var sessionFiles = (TRACE.summary && TRACE.summary.changed_files) || [];
    var items = [
      { id: "step", label: "Step Forensics" },
      { id: "diff", label: "Full Session Diff", count: sessionFiles.length },
      { id: "branches", label: "Branches & Runs", count: branches.length }
    ];
    items.forEach(function (it) {
      var children = [h("span", { text: it.label })];
      if (it.count !== undefined) {
        children.push(h("span", { className: "chip", text: String(it.count) }));
      }
      tabs.appendChild(h("button", {
        type: "button",
        className: "tab-btn" + (state.activeTab === it.id ? " active" : ""),
        onClick: function () {
          state.activeTab = it.id;
          renderTabs();
          renderInspector();
        }
      }, children));
    });
  }

  function renderStepTab(stack) {
    var node = state.selectedNodeId ? nodeById[state.selectedNodeId] : null;
    if (!node) {
      stack.appendChild(h("div", { className: "empty-state", text: "Select a causal node on the left to inspect." }));
      return;
    }

    // Node metadata bar
    var parentNode = node.parent ? nodeById[node.parent] : null;
    var deltaStr = "—";
    if (parentNode && parentNode.created_ms && node.created_ms) {
      var diffMs = Math.max(0, Number(node.created_ms) - Number(parentNode.created_ms));
      deltaStr = "+" + (diffMs / 1000).toFixed(2) + "s";
    }
    var metaItems = [
      h("span", { className: "meta-kv" }, ["node ", h("code", { text: node.id })]),
      h("span", { className: "meta-kv" }, [
        "parent ",
        node.parent
          ? h("button", { type: "button", className: "jump-btn", text: node.parent, onClick: function () { selectNode(node.parent, true); } })
          : h("code", { text: "root" })
      ]),
      h("span", { className: "meta-kv" }, ["tree ", h("code", { text: node.tree_id ? node.tree_id.slice(0, 12) : "none" })]),
      h("span", { className: "meta-kv" }, ["time ", h("code", { text: fmtTime(node.created_ms) + " (" + deltaStr + ")" })])
    ];
    if (node.attached_to_node) {
      metaItems.push(h("span", { className: "meta-kv" }, [
        "reviewed ",
        h("button", {
          type: "button",
          className: "jump-btn",
          text: node.attached_to_node,
          onClick: function () { selectNode(node.attached_to_node, true); }
        })
      ]));
    }
    (node.branches || []).forEach(function (bid) {
      var b = branchById[bid];
      var role = b ? b.role : "fork";
      metaItems.push(h("span", { className: "role-tag role-" + role, text: bid + " (" + role + ")" }));
    });
    stack.appendChild(h("div", { className: "meta-bar" }, metaItems));

    (node.messages || []).forEach(function (message) {
      var intent = message.role === "steward.effect.intent";
      var effect = intent ? message : message._steward_effect;
      if (!effect || !effect.effect_id) return;
      var label = intent ? "External intent" : effect.residual ? "Residual external effects" :
                  effect.failed ? "External call failed" : "External call settled";
      stack.appendChild(h("p", { className: "prose mono", text: label + ": " +
        (effect.title || "") + " (" + effect.effect_id + ")" }));
    });

    // Kernel Receipts & Folds Strip
    var hasReceipts = node.receipts && node.receipts.length > 0;
    var hasFolds = node.folds && node.folds.length > 0;
    if (hasReceipts || hasFolds) {
      var strip = h("div", { className: "ledger-strip" });
      (node.receipts || []).forEach(function (r) {
        var ok = r.exit_code === 0;
        var rowChildren = [
          h("div", { className: "receipt-top" }, [
            h("span", { className: "badge " + (ok ? "badge-complete" : "badge-failed"), text: "RECEIPT exit=" + r.exit_code }),
            h("span", { className: "receipt-cmd", text: r.command || "" }),
            r.tree_id ? h("span", { className: "chip", text: "tree=" + String(r.tree_id).slice(0, 10) }) : null
          ])
        ];
        if (r.output) {
          rowChildren.push(h("details", { className: "drawer", style: "box-shadow:none" }, [
            h("summary", {}, [
              h("span", { text: "Command output" }),
              h("span", { className: "chip", text: fmtNum(r.output.length) + " chars" })
            ]),
            h("div", { className: "drawer-body" }, [
              h("pre", { className: "code-block", text: r.output })
            ])
          ]));
        }
        strip.appendChild(h("div", { className: "receipt-row" }, rowChildren));
      });
      (node.folds || []).forEach(function (f) {
        strip.appendChild(h("div", { className: "fold-row" }, [
          h("div", { className: "receipt-top" }, [
            h("span", { className: "role-tag role-review", text: "CONTEXT FOLD #" + f.id }),
            f.tree_id ? h("span", { className: "chip", text: "tree=" + String(f.tree_id).slice(0, 10) }) : null
          ]),
          h("p", { className: "prose mono", style: "font-size:11.8px", text: f.receipt || "" })
        ]));
      });
      stack.appendChild(strip);
    }

    // Collapsible Reasoning Drawer
    if (node.reasoning_content) {
      stack.appendChild(h("details", { className: "drawer" }, [
        h("summary", {}, [
          h("span", { text: "Reasoning Trace" }),
          h("span", { className: "chip", text: fmtNum(node.reasoning_chars) + " chars" })
        ]),
        h("div", { className: "drawer-body" }, [
          h("pre", { className: "code-block", text: node.reasoning_content })
        ])
      ]));
    }

    // User message card
    if (node.user_text) {
      stack.appendChild(h("div", { className: "card" }, [
        h("div", { className: "card-head" }, [
          h("span", { text: "User Message" }),
          h("span", { className: "chip", text: fmtNum(node.user_text.length) + " chars" })
        ]),
        h("div", { className: "card-body" }, [
          h("p", { className: "prose", text: node.user_text })
        ])
      ]));
    }

    // Assistant prose card
    if (node.assistant_text) {
      stack.appendChild(h("div", { className: "card" }, [
        h("div", { className: "card-head" }, [
          h("span", { text: "Assistant Message" }),
          h("span", { className: "chip", text: fmtNum(node.assistant_text.length) + " chars" })
        ]),
        h("div", { className: "card-body" }, [
          h("p", { className: "prose", text: node.assistant_text })
        ])
      ]));
    }

    // Tool Call + Result paired cards
    (node.tool_calls || []).forEach(function (tc) {
      var res = tc.result;
      var bodyItems = [
        h("div", { className: "tool-label", text: "Arguments" }),
        h("pre", { className: "code-block", text: tc.arguments_text || "{}" })
      ];
      if (res) {
        var openByDefault = (res.length || 0) <= 1600 || res.has_steward_hint || res.has_spill;
        bodyItems.push(h("details", { className: "drawer", open: openByDefault, style: "box-shadow:none" }, [
          h("summary", {}, [
            h("span", { text: "Tool Result" }),
            h("span", { className: "chip", text: fmtNum(res.length) + " chars" })
          ]),
          h("div", { className: "drawer-body" }, [renderToolResultContent(res)])
        ]));
      }
      stack.appendChild(h("div", { className: "tool-card" }, [
        h("div", { className: "tool-head" }, [
          h("span", { className: "tool-name", text: tc.name }),
          h("span", { className: "tool-id", text: tc.id }),
          res && res.has_steward_hint ? h("span", { className: "chip chip-mut", text: "steward hint" }) : null,
          res && res.has_spill ? h("span", { className: "chip chip-fold", text: "spill notice" }) : null
        ]),
        h("div", { className: "tool-section" }, bodyItems)
      ]));
    });

    // Step Workspace Diff Panel
    if ((node.changed_files && node.changed_files.length > 0) || node.diff) {
      stack.appendChild(renderDiffPanel(
        "Step Workspace Delta",
        node.changed_files || [],
        node.diff || "",
        Boolean(node.diff_truncated)
      ));
    }

    if (node.kind === "root" && !node.user_text && !node.assistant_text && !(node.tool_calls || []).length) {
      stack.appendChild(h("div", { className: "card" }, [
        h("div", { className: "card-head" }, [h("span", { text: "Snapshot Anchor" })]),
        h("div", { className: "card-body" }, [
          h("p", {
            className: "prose",
            text: node.attached_to_node
              ? ("Zero-history blind review root bound to snapshot " + (node.tree_id || "none") + " (from node " + node.attached_to_node + ").")
              : ("Initial immutable workspace snapshot " + (node.tree_id || "none") + ".")
          })
        ])
      ]));
    }
  }

  function renderFullDiffTab(stack) {
    var session = TRACE.session || {};
    var summary = TRACE.summary || {};
    var title = "Full Session Diff (" +
      (session.base_tree ? session.base_tree.slice(0, 10) : "base") + " → " +
      (session.active_tree_id ? session.active_tree_id.slice(0, 10) : "head") + ")";
    stack.appendChild(renderDiffPanel(
      title,
      summary.changed_files || [],
      TRACE.session_diff || "",
      Boolean(TRACE.session_diff_truncated)
    ));
  }

  function renderBranchesTab(stack) {
    var bRows = branches.map(function (b) {
      return h("tr", {}, [
        h("td", {}, [
          h("button", {
            type: "button",
            className: "jump-btn",
            text: b.branch_id,
            onClick: function () {
              state.activeTab = "step";
              renderTabs();
              selectNode(b.head_id, true);
            }
          })
        ]),
        h("td", {}, [h("span", { className: "role-tag role-" + b.role, text: b.role })]),
        h("td", {}, [h("span", { className: stateBadgeClass(b.state), text: b.state })]),
        h("td", { className: "mono", text: String(b.node_count || 0) }),
        h("td", { className: "mono", text: (b.changed_files || []).join(", ") || "—" }),
        h("td", { className: "mono", text: String((b.folds || []).length) + " / " + String((b.receipts || []).length) }),
        h("td", { className: "mono", text: b.verdict || (b.attached_to_node ? ("→ " + b.attached_to_node.slice(0, 10)) : "—") })
      ]);
    });

    stack.appendChild(h("div", { className: "card" }, [
      h("div", { className: "card-head" }, [
        h("span", { text: "Causal Branches" }),
        h("span", { className: "chip", text: branches.length + " total" })
      ]),
      h("div", { style: "overflow-x:auto" }, [
        h("table", { className: "data-table" }, [
          h("thead", {}, [h("tr", {}, [
            h("th", { text: "Branch (Head)" }),
            h("th", { text: "Role" }),
            h("th", { text: "State" }),
            h("th", { text: "Nodes" }),
            h("th", { text: "Changed Files" }),
            h("th", { text: "Folds / Receipts" }),
            h("th", { text: "Verdict / Link" })
          ])]),
          h("tbody", {}, bRows)
        ])
      ])
    ]));

    var runs = TRACE.runs || [];
    if (runs.length > 0) {
      var rRows = runs.map(function (r) {
        var t = r.telemetry || {};
        return h("tr", {}, [
          h("td", { className: "mono", text: r.timestamp || "—" }),
          h("td", { className: "mono", text: r.mode || "run" }),
          h("td", { className: "mono", text: r.model || "—" }),
          h("td", {}, [h("span", { className: stateBadgeClass(r.state), text: r.state || "—" })]),
          h("td", { className: "mono", text: String(r.steps || 0) }),
          h("td", { className: "mono", text: fmtNum(t.prompt_tokens) + " / " + fmtNum(t.cached_tokens) + " / " + fmtNum(t.completion_tokens) }),
          h("td", { className: "mono", text: r.elapsed_ms !== undefined ? (Number(r.elapsed_ms) / 1000).toFixed(2) + "s" : "—" }),
          h("td", { className: "mono", text: r.error || "—" })
        ]);
      });
      stack.appendChild(h("div", { className: "card" }, [
        h("div", { className: "card-head" }, [
          h("span", { text: "Recorded Runs (runs.jsonl)" }),
          h("span", { className: "chip", text: runs.length + " runs" })
        ]),
        h("div", { style: "overflow-x:auto" }, [
          h("table", { className: "data-table" }, [
            h("thead", {}, [h("tr", {}, [
              h("th", { text: "Timestamp" }),
              h("th", { text: "Mode" }),
              h("th", { text: "Model" }),
              h("th", { text: "State" }),
              h("th", { text: "Steps" }),
              h("th", { text: "Prompt / Cached / Out" }),
              h("th", { text: "Elapsed" }),
              h("th", { text: "Error" })
            ])]),
            h("tbody", {}, rRows)
          ])
        ])
      ]));
    }
  }

  function renderInspector() {
    var root = document.getElementById("inspector");
    root.textContent = "";
    var stack = h("div", { className: "stack" });
    if (state.activeTab === "step") renderStepTab(stack);
    else if (state.activeTab === "diff") renderFullDiffTab(stack);
    else renderBranchesTab(stack);
    root.appendChild(stack);
  }

  function selectNode(nodeId, scrollIntoView) {
    if (!nodeById[nodeId]) return;
    state.selectedNodeId = nodeId;
    if (state.activeTab !== "step") {
      state.activeTab = "step";
      renderTabs();
    }
    renderDag();
    renderInspector();
    if (scrollIntoView) {
      var rows = document.querySelectorAll(".node-row");
      for (var i = 0; i < rows.length; i++) {
        if (rows[i].getAttribute("data-node-id") === nodeId) {
          rows[i].scrollIntoView({ block: "nearest", behavior: "smooth" });
          break;
        }
      }
    }
  }

  var searchInput = document.getElementById("search-input");
  searchInput.addEventListener("input", function () {
    state.query = searchInput.value;
    renderDag();
  });

  document.addEventListener("keydown", function (ev) {
    var tag = (document.activeElement && document.activeElement.tagName || "").toLowerCase();
    if (tag === "input" || tag === "textarea") {
      if (ev.key === "Escape") {
        searchInput.blur();
      }
      return;
    }
    if (ev.key === "/") {
      ev.preventDefault();
      searchInput.focus();
      return;
    }
    if (ev.key === "j" || ev.key === "ArrowDown" || ev.key === "k" || ev.key === "ArrowUp") {
      var visible = filteredNodes();
      if (visible.length === 0) return;
      ev.preventDefault();
      var idx = -1;
      for (var i = 0; i < visible.length; i++) {
        if (visible[i].id === state.selectedNodeId) { idx = i; break; }
      }
      var nextIdx;
      if (ev.key === "j" || ev.key === "ArrowDown") {
        nextIdx = idx < 0 ? 0 : Math.min(visible.length - 1, idx + 1);
      } else {
        nextIdx = idx < 0 ? visible.length - 1 : Math.max(0, idx - 1);
      }
      selectNode(visible[nextIdx].id, true);
    }
  });

  renderTopbar();
  renderTabs();
  renderDag();
  renderInspector();
})();
</script>
</body>
</html>
"""


def render_trace_html(trace: dict[str, Any]) -> str:
    """Render a 100% offline, self-contained HTML Flight Recorder report."""
    embedded = _safe_embedded_json(trace)
    return _HTML_TEMPLATE.replace("__STEWARD_TRACE_JSON__", embedded)
