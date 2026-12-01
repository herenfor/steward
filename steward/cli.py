"""Standard-library CLI for Steward: config, run, replay, review and sessions."""
from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import os
import sys
import time
from pathlib import Path, PurePosixPath
from typing import Any

from agent_runtime.batch import BatchRunner

from . import config, snapshots
from .dag import Store
from .llm import OpenAIStreamClient, Telemetry
from .tools import DEFAULT_SYSTEM_PROMPT
from .workflows import ReviewResult, blind_review, run_turn_inplace

_TEXT_PREVIEW = 160


def _make_model(resolved: dict, telemetry: Telemetry):
    """Factory kept separate so offline tests can replace it without networking."""
    if not resolved.get("base_url") or not resolved.get("model"):
        raise ValueError("base_url and model are required; run `steward config` first")
    return OpenAIStreamClient(
        resolved["base_url"], resolved["model"],
        api_key=resolved.get("api_key", ""),
        telemetry=telemetry,
        reasoning_effort=resolved.get("reasoning_effort"),
    )


def _resolved_for_run(args) -> dict:
    cfg = config.load_config()
    return config.resolve_profile(
        cfg,
        getattr(args, "profile", None),
        {
            "base_url": getattr(args, "base_url", None),
            "api_key": getattr(args, "api_key", None),
            "model": getattr(args, "model", None),
            "effort": getattr(args, "effort", None),
        },
    )


def _cwd(args) -> Path:
    return Path(getattr(args, "cwd", None) or os.getcwd()).expanduser().resolve()


def _find_session_entry(session_id: str) -> tuple[Path, dict] | None:
    for workspace, entry in config.load_index().items():
        if isinstance(entry, dict) and entry.get("session_id") == session_id:
            return Path(workspace), entry
    return None


def _new_entry(cwd: Path, session_id: str, branch_id: str, head_id: str,
               tree_id: str | None) -> dict:
    return {
        "session_id": session_id,
        "branch_id": branch_id,
        "base_node": head_id,
        "base_tree": tree_id,
        "workspace": str(cwd),
        "updated_ms": int(time.time() * 1000),
    }


def _open_store(path: Path) -> Store:
    store = Store(path)
    store.__enter__()
    return store


def _open_session(args, resolved: dict) -> tuple[Store, str, dict, Path]:
    config.ensure_state_dir()
    cwd = _cwd(args)
    entry = None
    session_id = getattr(args, "session", None)
    if session_id:
        found = _find_session_entry(session_id)
        if found is not None:
            stored_cwd, entry = found
            if getattr(args, "cwd", None) is None:
                cwd = stored_cwd
    elif getattr(args, "continue_", False):
        entry = config.lookup_session(cwd)
        if entry:
            session_id = entry.get("session_id")
    if entry is None:
        session_id = session_id or config.new_session_id()
        entry = None
        db_path = config.session_db_path(session_id)
        store = _open_store(db_path)
        guide = config.load_workspace_guide(cwd, enabled=not getattr(args, "no_guide", False))
        prompt = DEFAULT_SYSTEM_PROMPT + (f"\n\n{guide}" if guide else "")
        branch_id = store.create_root(cwd, prompt)
        branch = store.branch(branch_id)
        entry = _new_entry(cwd, session_id, branch_id, branch.head_id, branch.tree_id)
        config.update_session_index(cwd, entry)
        return store, branch_id, entry, cwd

    db_path = config.session_db_path(session_id)
    if not db_path.is_file():
        raise FileNotFoundError(f"session database is missing: {db_path}")
    store = _open_store(db_path)
    branch_id = entry.get("branch_id")
    if not isinstance(branch_id, str) or not branch_id:
        store.close()
        raise ValueError("session index has no active branch")
    try:
        store.branch(branch_id)
    except (KeyError, ValueError):
        store.close()
        raise ValueError("session branch no longer exists") from None
    return store, branch_id, entry, cwd


def _event_text(event: dict) -> str:
    kind = event.get("type", "event")
    if kind == "step.started":
        return f"[step {event.get('step')}]"
    if kind == "tool.started":
        arguments = json.dumps(event.get("arguments"), ensure_ascii=False)
        return f"  -> {event.get('name')} {arguments[:_TEXT_PREVIEW]}"
    if kind == "tool.finished":
        preview = str(event.get("preview", "")).splitlines()
        first = preview[0] if preview else ""
        return f"  <- {event.get('name')} {first[:_TEXT_PREVIEW]}"
    if kind == "step.committed":
        return (f"  [committed {str(event.get('node_id', ''))[:10]} "
                f"tree={str(event.get('tree_id', ''))[:10]} folded={event.get('folded')}]")
    return json.dumps(event, ensure_ascii=False)


def _make_sink(args):
    output = getattr(args, "output", "text")

    def sink(event: dict) -> None:
        event.setdefault("ts_ms", int(time.time() * 1000))
        if output == "jsonl":
            row = {"schema": "steward.event.v1", **event}
            print(json.dumps(row, ensure_ascii=False), flush=True)
        elif output == "text":
            print(_event_text(event), file=sys.stderr, flush=True)

    return sink


def _review_payload(review: ReviewResult | None) -> dict | None:
    if review is None:
        return None
    return {
        "branch_id": review.branch_id,
        "verdict": review.verdict,
        "reason": review.reason,
        "text": review.text,
        "steps": review.steps,
        "state": review.state,
        "skipped": review.skipped,
        "tool_counts": review.tool_counts,
    }


def _telemetry_payload(telemetry: Telemetry) -> dict:
    summary = telemetry.summary()
    summary["calls"] = summary.get("requests", 0)
    return summary


_RUN_TELEMETRY_KEYS = (
    "calls", "attempts", "failed_attempts", "retries", "last_error",
    "prompt_tokens", "cached_tokens", "uncached_tokens", "cache_hit_rate",
    "append_only_rate", "completion_tokens",
)


def _run_telemetry(telemetry: Telemetry) -> dict:
    summary = _telemetry_payload(telemetry)
    return {key: summary.get(key) for key in _RUN_TELEMETRY_KEYS}


def _record_run(*, session_id: str, branch_id: str, cwd: Path, resolved: dict,
                review_enabled: bool, result, telemetry: Telemetry,
                elapsed_ms: float) -> None:
    review = _review_payload(result.review) if result.review is not None else None
    config.append_run({
        "session_id": session_id,
        "branch_id": branch_id,
        "cwd": str(cwd),
        "model": resolved.get("model"),
        "reasoning_effort": resolved.get("reasoning_effort"),
        "review_enabled": bool(review_enabled),
        "state": result.state,
        "steps": result.steps,
        "elapsed_ms": round(elapsed_ms, 3),
        "error": result.error,
        "folded": result.folded,
        "tool_counts": result.tool_counts,
        "files_changed": result.files_changed,
        "review_verdict": review["verdict"] if review else None,
        "telemetry": _run_telemetry(telemetry),
    })


def _result_payload(*, session_id: str, result, elapsed_ms: float,
                    telemetry: Telemetry) -> dict:
    return {
        "schema": "steward.result.v1",
        "session_id": session_id,
        "branch_id": result.branch_id,
        "head_id": result.head_id,
        "tree_id": result.tree_id,
        "state": result.state,
        "steps": result.steps,
        "text": result.text,
        "error": result.error,
        "files_changed": result.files_changed,
        "review": _review_payload(result.review),
        "telemetry": _telemetry_payload(telemetry),
        "elapsed_ms": round(elapsed_ms, 3),
    }


async def _execute_turn(store: Store, branch_id: str, prompt: str, resolved: dict,
                        telemetry: Telemetry, args, sink,
                        baseline_tree: str | None = None) -> tuple[Any, Path]:
    cwd = Path(store.branch(branch_id).workspace or _cwd(args)).resolve()
    client = _make_model(resolved, telemetry)
    result = await run_turn_inplace(
        store, branch_id, prompt, client, BatchRunner(4),
        baseline_tree=baseline_tree,
        review=bool(getattr(args, "review", False)),
        max_steps=int(getattr(args, "max_steps", 120)),
        env=None,
        spill_dir=config.state_dir() / "spill",
        on_event=sink if getattr(args, "output", "text") != "json" else None,
    )
    return result, cwd


def _cmd_run(args) -> int:
    positional = getattr(args, "prompt", None)
    option = getattr(args, "prompt_option", None)
    if positional is not None and option is not None and positional != option:
        print("steward run: positional prompt and --prompt differ", file=sys.stderr)
        return 2
    prompt = option if option is not None else positional
    if prompt is None and not sys.stdin.isatty():
        prompt = sys.stdin.read().strip()
    if not isinstance(prompt, str) or not prompt.strip():
        print("steward run requires a prompt (argument, -p, or stdin)", file=sys.stderr)
        return 2
    try:
        resolved = _resolved_for_run(args)
        store, branch_id, entry, cwd = _open_session(args, resolved)
    except Exception as exc:  # noqa: BLE001 - CLI reports cleanly
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    telemetry = Telemetry()
    sink = _make_sink(args)
    session_id = entry["session_id"]
    started = time.monotonic()
    try:
        sink({"type": "session.started", "session_id": session_id,
              "branch_id": branch_id, "cwd": str(cwd),
              "model": resolved.get("model"), "review": bool(args.review)})
        result, cwd = asyncio.run(
            _execute_turn(store, branch_id, prompt, resolved, telemetry, args, sink,
                          baseline_tree=entry.get("base_tree")))
        elapsed_ms = (time.monotonic() - started) * 1000.0
        entry["branch_id"] = result.branch_id
        entry["updated_ms"] = int(time.time() * 1000)
        config.update_session_index(cwd, entry)
        _record_run(session_id=session_id, branch_id=result.branch_id, cwd=cwd,
                    resolved=resolved, review_enabled=bool(args.review),
                    result=result, telemetry=telemetry, elapsed_ms=elapsed_ms)
        if result.review is not None:
            sink({"type": "review.finished", "branch_id": result.review.branch_id,
                  "verdict": result.review.verdict, "reason": result.review.reason,
                  "steps": result.review.steps})
        sink({"type": "turn.completed", "session_id": session_id,
              "branch_id": result.branch_id, "state": result.state,
              "steps": result.steps, "files_changed": result.files_changed})
        if result.error:
            print(f"steward: run failed: {result.error}", file=sys.stderr)
        if args.output == "json":
            print(json.dumps(_result_payload(session_id=session_id, result=result,
                                             elapsed_ms=elapsed_ms, telemetry=telemetry),
                             ensure_ascii=False))
        elif args.output == "text":
            if result.text:
                print(result.text)
        return 0 if result.state == "COMPLETE" else 1
    except Exception as exc:  # noqa: BLE001 - every failed run is still recorded
        elapsed_ms = (time.monotonic() - started) * 1000.0
        try:
            config.append_run({
                "session_id": session_id, "branch_id": branch_id, "cwd": str(cwd),
                "model": resolved.get("model"),
                "reasoning_effort": resolved.get("reasoning_effort"),
                "review_enabled": bool(args.review), "state": "FAILED",
                "steps": 0, "elapsed_ms": round(elapsed_ms, 3), "folded": 0,
                "tool_counts": {}, "files_changed": [], "review_verdict": None,
                "telemetry": _run_telemetry(telemetry),
                "error": f"{type(exc).__name__}: {exc}",
            })
        except Exception:  # noqa: BLE001 - never mask the original error
            pass
        print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        store.close()


def _print_config(cfg: dict) -> None:
    print(f"config: {config.config_path()}")
    print(f"default_profile: {cfg.get('default_profile', 'default')}")
    for name, profile in sorted((cfg.get("profiles") or {}).items()):
        if not isinstance(profile, dict):
            continue
        print(f"[{name}]")
        print(f"  base_url: {profile.get('base_url', '')}")
        print(f"  model: {profile.get('model', '')}")
        print(f"  reasoning_effort: {profile.get('reasoning_effort')}")
        print(f"  api_key: {config.mask_api_key(profile.get('api_key'))}")


def _interactive_config(cfg: dict, profile: str) -> int:
    name = input(f"Profile 名（默认 {profile}）: ").strip() or profile
    profile_cfg = cfg.setdefault("profiles", {}).setdefault(name, {})
    base_url = input(f"Base URL [{profile_cfg.get('base_url', '')}]: ").strip()
    if base_url:
        profile_cfg["base_url"] = config.normalise_base_url(base_url)
    key = getpass.getpass("API Key（不回显，留空保留）: ").strip()
    if key:
        profile_cfg["api_key"] = key
    models: list[str] = []
    if profile_cfg.get("base_url"):
        try:
            models = config.list_remote_models(
                profile_cfg["base_url"], profile_cfg.get("api_key", ""))
            if models:
                print("可选模型: " + ", ".join(models))
        except Exception as exc:  # noqa: BLE001 - discovery is optional
            print(f"模型列表获取失败（可稍后 --check）: {exc}", file=sys.stderr)
    model = input(f"Model [{profile_cfg.get('model', '')}]: ").strip()
    if model:
        profile_cfg["model"] = model
    effort = input("Reasoning Effort [none/minimal/low/medium/high/xhigh/max，留空不变]: ").strip()
    if effort:
        profile_cfg["reasoning_effort"] = _parse_effort(effort)
    cfg["default_profile"] = name
    path = config.save_config(cfg)
    print(f"saved {path}")
    return 0


def _parse_effort(value: str | None) -> str | None:
    if value is None or value == "none":
        return None
    if value not in config.VALID_EFFORTS:
        raise ValueError(f"invalid reasoning_effort: {value!r}")
    return value


def _cmd_config(args) -> int:
    cfg = config.load_config()
    profile = args.profile or cfg.get("default_profile") or "default"
    if args.show:
        _print_config(cfg)
        return 0
    if args.check:
        try:
            resolved = config.resolve_profile(cfg, profile, {
                "base_url": args.base_url, "api_key": args.api_key,
                "model": args.model, "effort": args.effort,
            })
            if not resolved["base_url"]:
                raise ValueError("base_url is not configured")
            models = config.list_remote_models(resolved["base_url"], resolved["api_key"])
        except Exception as exc:  # noqa: BLE001
            print(f"config check failed: {exc}", file=sys.stderr)
            return 1
        print("\n".join(models) if models else "(no models returned)")
        return 0
    updates = any(value is not None for value in
                  (args.base_url, args.api_key, args.model, args.effort))
    if not updates and not args.set_default:
        if sys.stdin.isatty() and sys.stdout.isatty():
            return _interactive_config(cfg, profile)
        print("no config changes requested; use --base-url/--model/--api-key or --show",
              file=sys.stderr)
        return 2
    profile_cfg = cfg.setdefault("profiles", {}).setdefault(profile, {})
    if args.base_url:
        profile_cfg["base_url"] = config.normalise_base_url(args.base_url)
    if args.api_key:
        profile_cfg["api_key"] = args.api_key
    if args.model:
        profile_cfg["model"] = args.model
    if args.effort is not None:
        profile_cfg["reasoning_effort"] = _parse_effort(args.effort)
    if args.set_default:
        cfg["default_profile"] = profile
    path = config.save_config(cfg)
    print(f"saved {path}")
    if args.show:
        _print_config(cfg)
    return 0


def _open_existing(args) -> tuple[Store, str, dict, Path]:
    session_id = getattr(args, "session", None)
    found = _find_session_entry(session_id) if session_id else None
    if session_id and found is None:
        raise ValueError(f"unknown session: {session_id}")
    if found is None:
        cwd = Path(os.getcwd()).resolve()
        entry = config.lookup_session(cwd)
        if entry is None:
            raise ValueError("no session for this workspace; run `steward run` first")
    else:
        cwd, entry = found
    sid = entry.get("session_id")
    if not isinstance(sid, str):
        raise ValueError("session index has no session_id")
    store = _open_store(config.session_db_path(sid))
    branch_id = entry.get("branch_id")
    if not isinstance(branch_id, str):
        store.close()
        raise ValueError("session index has no active branch")
    try:
        store.branch(branch_id)
    except (KeyError, ValueError):
        store.close()
        raise ValueError("session branch no longer exists") from None
    return store, branch_id, entry, cwd.resolve()


def _last_user_task(store: Store, branch_id: str) -> str:
    for message in reversed(store.projection(branch_id)):
        if (message.get("role") == "user"
                and not str(message.get("content", "")).startswith("[Earlier work folded:")):
            return str(message.get("content", ""))
    return "Review the current workspace changes."


def _cmd_review(args) -> int:
    try:
        store, branch_id, entry, cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        branch = store.branch(branch_id)
        current_tree = branch.tree_id
        baseline = entry.get("base_tree")
        files = (snapshots.changed_files(store.db, baseline, current_tree)
                 if baseline and current_tree else [])
        if not files:
            print("No changes to review.")
            return 0
        resolved = _resolved_for_run(args)
        review = asyncio.run(blind_review(
            store, branch.head_id, _last_user_task(store, branch_id),
            _make_model(resolved, Telemetry()), BatchRunner(4),
            baseline_tree=baseline, max_steps=8,
            spill_dir=config.state_dir() / "spill",
        ))
        payload = _review_payload(review)
        if args.output == "json":
            print(json.dumps({"schema": "steward.review.v1", **payload},
                             ensure_ascii=False))
        else:
            print(f"{review.verdict}: {review.reason}")
        return 0 if review.verdict == "APPROVED" else 1
    finally:
        store.close()


def _cmd_diff(args) -> int:
    try:
        store, branch_id, entry, _cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        baseline = entry.get("base_tree")
        current = store.tree_id(branch_id)
        text = (snapshots.tree_diff(store.db, baseline, current)
                if baseline and current else "")
        if text:
            sys.stdout.write(text)
        else:
            print("No changes.")
        return 0
    finally:
        store.close()


def _status_payload(store: Store, branch_id: str, entry: dict) -> dict:
    branch = store.branch(branch_id)
    baseline = entry.get("base_tree")
    files = (snapshots.changed_files(store.db, baseline, branch.tree_id)
             if baseline and branch.tree_id else [])
    return {
        "session_id": entry.get("session_id"),
        "branch_id": branch_id,
        "head_id": branch.head_id,
        "tree_id": branch.tree_id,
        "workspace": str(branch.workspace) if branch.workspace else None,
        "state": branch.state,
        "base_tree": baseline,
        "files_changed": files,
        "receipts": store.receipts(branch_id, limit=5),
    }


def _cmd_status(args) -> int:
    try:
        store, branch_id, entry, _cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        payload = _status_payload(store, branch_id, entry)
        if args.output == "json":
            print(json.dumps(payload, ensure_ascii=False, default=str))
        else:
            print(f"session: {payload['session_id']}")
            print(f"branch: {payload['branch_id']}")
            print(f"head: {payload['head_id']}")
            print(f"tree: {payload['tree_id']}")
            print(f"state: {payload['state']}")
            print(f"workspace: {payload['workspace']}")
            print("files changed: " + (", ".join(payload["files_changed"]) or "(none)"))
            print("recent receipts:")
            for receipt in payload["receipts"]:
                print(f"  {receipt.get('id')} {receipt.get('exit_code')} "
                      f"{str(receipt.get('command', ''))[:100]}")
        return 0
    finally:
        store.close()


def _cmd_sessions(args) -> int:
    index = config.load_index()
    if args.output == "json":
        print(json.dumps(index, ensure_ascii=False, default=str))
        return 0
    if not index:
        print("(no sessions)")
        return 0
    for workspace, entry in sorted(index.items()):
        if not isinstance(entry, dict):
            continue
        print(f"{entry.get('session_id')}  {workspace}  "
              f"branch={entry.get('branch_id')}  base={entry.get('base_tree')}")
    return 0


def _safe_unlink(workspace: Path, relative: str) -> None:
    pure = PurePosixPath(snapshots.normalise_path(relative))
    if any(part in snapshots.DEFAULT_IGNORES for part in pure.parts):
        return
    path = workspace.joinpath(*pure.parts)
    try:
        if path.is_dir() and not path.is_symlink():
            return
        path.unlink(missing_ok=True)
    except OSError:
        return


def _undo_in_store(store: Store, branch_id: str, entry: dict, target: str | None,
                   cwd: Path) -> tuple[str, str]:
    branch = store.branch(branch_id)
    chain = store.raw_chain(branch_id)
    chain_ids = {node["id"] for node in chain}
    if target is None:
        user_nodes = [node for node in chain
                      if any(message.get("role") == "user" for message in node["messages"])]
        if not user_nodes:
            raise ValueError("no user turn to undo")
        target = user_nodes[-1].get("parent")
        if target is None:
            raise ValueError("the first user turn has no parent node")
    if target not in chain_ids:
        raise ValueError(f"node is not an ancestor of the current branch: {target}")
    target_tree = store.node(target)["tree_id"]
    current_tree = branch.tree_id
    if target_tree is None:
        raise ValueError("target node has no snapshot")
    if current_tree is not None:
        current = {item["path"]: item for item in snapshots.entries(store.db, current_tree)}
        wanted = {item["path"]: item for item in snapshots.entries(store.db, target_tree)}
        for relative in sorted(current.keys() - wanted.keys(), reverse=True):
            _safe_unlink(cwd, relative)
    snapshots.materialize(store.db, target_tree, cwd)
    new_branch = store.fork_in_place(target, cwd, carry_history=True)
    entry["branch_id"] = new_branch
    entry["updated_ms"] = int(time.time() * 1000)
    config.update_session_index(cwd, entry)
    return new_branch, target


def _cmd_undo(args) -> int:
    try:
        store, branch_id, entry, cwd = _open_existing(args)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    try:
        new_branch, target = _undo_in_store(store, branch_id, entry, args.to, cwd)
        print(f"undid to {target}; active branch {new_branch}")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    finally:
        store.close()


def _cmd_stats(args) -> int:
    summary = config.summarise_runs()
    if args.output == "json":
        print(json.dumps(summary, ensure_ascii=False))
    else:
        print(f"runs: {summary['total_runs']}")
        print(f"completed: {summary['completed']} ({summary['completion_rate']:.2%})")
        print(f"average steps: {summary['average_steps']}")
        print(f"total tokens: {summary['total_tokens']}")
        print(f"prompt tokens: {summary['total_prompt_tokens']}")
        print(f"completion tokens: {summary['total_completion_tokens']}")
        print(f"cached tokens: {summary['total_cached_tokens']}")
        print(f"cache hit rate: {summary['cache_hit_rate']:.2%}")
        rate = summary["average_append_only_rate"]
        print(f"append-only rate: {'n/a' if rate is None else f'{rate:.2%}'}")
        print(f"folds: {summary['total_folds']}")
        print(f"review verdicts: {summary['review_verdicts']}")
    return 0


def _review_in_store(store: Store, branch_id: str, entry: dict,
                     resolved: dict) -> ReviewResult:
    branch = store.branch(branch_id)
    baseline = entry.get("base_tree")
    review = asyncio.run(blind_review(
        store, branch.head_id, _last_user_task(store, branch_id),
        _make_model(resolved, Telemetry()), BatchRunner(4),
        baseline_tree=baseline, max_steps=8,
        spill_dir=config.state_dir() / "spill",
    ))
    return review


def _cmd_repl(args) -> int:
    try:
        resolved = _resolved_for_run(args)
        store, branch_id, entry, cwd = _open_session(args, resolved)
    except Exception as exc:  # noqa: BLE001
        print(f"steward: {exc}", file=sys.stderr)
        return 1
    telemetry = Telemetry()
    args.output = "text"
    sink = _make_sink(args)
    print("Steward REPL. /help for commands, /exit to leave.", file=sys.stderr)
    try:
        while True:
            try:
                line = input("steward> ")
            except EOFError:
                break
            except KeyboardInterrupt:
                print(file=sys.stderr)
                continue
            text = line.strip()
            if not text:
                continue
            if text.startswith("/"):
                command, _, rest = text.partition(" ")
                if command in {"/exit", "/quit"}:
                    break
                if command == "/help":
                    print("/review /diff /status /undo /effort <level|none> "
                          "/model <id> /help /exit")
                elif command == "/diff":
                    current = store.tree_id(branch_id)
                    baseline = entry.get("base_tree")
                    diff = (snapshots.tree_diff(store.db, baseline, current)
                            if baseline and current else "")
                    print(diff or "No changes.")
                elif command == "/status":
                    payload = _status_payload(store, branch_id, entry)
                    print(json.dumps(payload, ensure_ascii=False, default=str))
                elif command == "/review":
                    try:
                        review = _review_in_store(store, branch_id, entry, resolved)
                        print(f"{review.verdict}: {review.reason}")
                    except Exception as exc:  # noqa: BLE001
                        print(f"review failed: {exc}", file=sys.stderr)
                elif command == "/undo":
                    try:
                        branch_id, target = _undo_in_store(
                            store, branch_id, entry, rest.strip() or None, cwd)
                        print(f"undid to {target}; active branch {branch_id}")
                    except Exception as exc:  # noqa: BLE001
                        print(f"undo failed: {exc}", file=sys.stderr)
                elif command == "/effort":
                    try:
                        resolved["reasoning_effort"] = _parse_effort(rest.strip() or "none")
                        print(f"effort: {resolved['reasoning_effort']}")
                    except ValueError as exc:
                        print(str(exc), file=sys.stderr)
                elif command == "/model":
                    if not rest.strip():
                        print(f"model: {resolved.get('model')}")
                    else:
                        resolved["model"] = rest.strip()
                        print(f"model: {resolved['model']}")
                else:
                    print("unknown command; /help", file=sys.stderr)
                continue
            started = time.monotonic()
            try:
                result, cwd = asyncio.run(
                    _execute_turn(store, branch_id, text, resolved, telemetry, args, sink,
                                  baseline_tree=entry.get("base_tree")))
            except KeyboardInterrupt:
                print("interrupted; session preserved", file=sys.stderr)
                continue
            except Exception as exc:  # noqa: BLE001
                print(f"steward: {type(exc).__name__}: {exc}", file=sys.stderr)
                continue
            elapsed_ms = (time.monotonic() - started) * 1000.0
            branch_id = result.branch_id
            entry["branch_id"] = branch_id
            entry["updated_ms"] = int(time.time() * 1000)
            config.update_session_index(cwd, entry)
            _record_run(session_id=entry["session_id"], branch_id=branch_id,
                        cwd=cwd, resolved=resolved, review_enabled=bool(args.review),
                        result=result, telemetry=telemetry, elapsed_ms=elapsed_ms)
            if result.text:
                print(result.text)
    finally:
        store.close()
    return 0


def _add_run_args(parser: argparse.ArgumentParser, *, top_level: bool) -> None:
    if top_level:
        parser.add_argument("-p", "--prompt", help="Prompt text for a one-shot run.")
    else:
        parser.add_argument("prompt", nargs="?", default=argparse.SUPPRESS,
                            help="Prompt text.")
        parser.add_argument("-p", "--prompt", dest="prompt_option", default=None,
                            help="Prompt text (alias for the positional prompt).")
    parser.add_argument("--cwd", default=None, help="Workspace directory.")
    parser.add_argument("-c", "--continue", dest="continue_", action="store_true",
                        help="Continue the most recent session for this workspace.")
    parser.add_argument("--session", default=None, help="Session id.")
    parser.add_argument("--review", action="store_true", help="Run blind review and repair.")
    parser.add_argument("--base-url", default=None, help="Override OpenAI-compatible base URL.")
    parser.add_argument("--api-key", default=None, help="Override API key.")
    parser.add_argument("--model", default=None, help="Override model id.")
    parser.add_argument("--profile", default=None, help="Config profile name.")
    parser.add_argument("--effort", default=None,
                        help="Reasoning effort (none/minimal/low/medium/high/xhigh/max).")
    parser.add_argument("--max-steps", type=int, default=120, dest="max_steps")
    parser.add_argument("--no-guide", action="store_true", dest="no_guide")
    parser.add_argument("--output", choices=("text", "json", "jsonl"), default="text")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="steward")
    _add_run_args(parser, top_level=True)
    sub = parser.add_subparsers(dest="command")

    config_parser = sub.add_parser("config", help="Manage OpenAI-compatible profiles.")
    config_parser.add_argument("--profile", default=None)
    config_parser.add_argument("--base-url", default=None)
    config_parser.add_argument("--api-key", default=None)
    config_parser.add_argument("--model", default=None)
    config_parser.add_argument("--effort", default=None)
    config_parser.add_argument("--set-default", action="store_true")
    config_parser.add_argument("--show", action="store_true")
    config_parser.add_argument("--check", action="store_true")

    run_parser = sub.add_parser("run", help="Run one turn in the current workspace.")
    _add_run_args(run_parser, top_level=False)

    for name in ("review", "diff", "status", "sessions", "undo", "stats"):
        child = sub.add_parser(name)
        if name in {"review", "diff", "status", "undo"}:
            child.add_argument("--session", default=None)
        if name in {"review", "status", "sessions", "stats"}:
            child.add_argument("--output", choices=("text", "json"), default="text")
        if name == "undo":
            child.add_argument("--to", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    if args.command is None:
        if args.prompt is None and not sys.stdin.isatty():
            args.prompt = sys.stdin.read().strip()
        if args.prompt:
            return _cmd_run(args)
        if sys.stdin.isatty() and sys.stdout.isatty():
            return _cmd_repl(args)
        print("steward: no prompt and no interactive terminal", file=sys.stderr)
        return 2
    if args.command == "config":
        return _cmd_config(args)
    if args.command == "run":
        return _cmd_run(args)
    if args.command == "review":
        return _cmd_review(args)
    if args.command == "diff":
        return _cmd_diff(args)
    if args.command == "status":
        return _cmd_status(args)
    if args.command == "sessions":
        return _cmd_sessions(args)
    if args.command == "undo":
        return _cmd_undo(args)
    if args.command == "stats":
        return _cmd_stats(args)
    parser.error(f"unknown command: {args.command}")
    return 2
