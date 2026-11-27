"""只读查看持久化时间线：python -m agent.cli trace RUN_ID --db steward.db。"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from .trace import Event
from .metrics import summarize


def render_timeline(events: list[Event]) -> str:
    lines = []
    unfinished: set[str] = set()
    unfinished_requests = set()
    origin = events[0].at if events else 0.0
    for event in events:
        data = event.payload
        prefix = f"+{event.at - origin:.3f}s #{event.seq} {event.kind} step={data.get('step', '-')}"
        if event.kind == "model_request":
            unfinished_requests.add(data['request_id'])
            packet = data['packet']
            lines.append(f"{prefix} request={data['request_id']} messages={packet['message_count']} "
                         f"message_bytes={packet['messages_bytes']} tools_bytes={packet['tools_bytes']}")
        elif event.kind == "model_response":
            unfinished_requests.discard(data['request_id'])
            usage = data['usage']
            lines.append(f"{prefix} request={data['request_id']} outcome={data['outcome']} "
                         f"elapsed={data['elapsed']:.3f}s usage={usage['status']} "
                         f"input_tokens={usage.get('input_tokens')} output_tokens={usage.get('output_tokens')}")
        elif event.kind == "model":
            lines.append(f"{prefix} elapsed={data.get('elapsed', 0):.3f}s "
                         f"tools={','.join(data.get('tool_calls', [])) or '-'}")
        elif event.kind == "tool":
            for result in data["results"]:
                unfinished.discard(result["task_id"])
                elapsed = result.get("elapsed")
                duration = f"{elapsed:.3f}s" if elapsed is not None else "unknown"
                lines.append(f"{prefix} task={result['task_id']} elapsed={duration} "
                             f"state={result['state']} cleanup={result['cleanup']} "
                             f"returncode={result['returncode']}")
        else:
            if event.kind == "tool_started":
                unfinished.update(data["task_ids"])
            lines.append(f"{prefix} {json.dumps(data, ensure_ascii=False)}")
    for task_id in sorted(unfinished):
        lines.append(f"task={task_id} state=UNKNOWN cleanup=UNKNOWN (no completion event)")
    for request_id in sorted(unfinished_requests):
        lines.append(f"request={request_id} outcome=UNKNOWN usage=unavailable (no response event)")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect a persisted agent run")
    commands = parser.add_subparsers(dest="command", required=True)
    trace = commands.add_parser("trace", help="print the event timeline")
    trace.add_argument("run_id")
    trace.add_argument("--db", default="steward.db", type=Path)
    trace.add_argument("--metrics", action="store_true", help="print metadata and usage aggregates as JSON")
    args = parser.parse_args(argv)
    try:
        db = sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            events = [Event(seq, kind, json.loads(payload), at) for seq, kind, payload, at
                      in db.execute("SELECT seq, kind, payload, at FROM events "
                                    "WHERE run_id=? ORDER BY seq", (args.run_id,))]
        finally:
            db.close()
        if not events:
            print(f"No events for run_id={args.run_id}", file=sys.stderr)
            return 1
        if args.metrics:
            print(json.dumps({"run_id": args.run_id, **summarize(events)}, ensure_ascii=False, indent=2))
        else:
            print(f"run_id={args.run_id}")
            print(render_timeline(events))
        return 0
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as exc:
        print(f"Cannot read trace: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
