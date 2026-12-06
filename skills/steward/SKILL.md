---
name: steward
description: Delegates self-contained coding, debugging, speculative multi-candidate racing, zero-history blind code review, causal snapshot rollback, and offline trace export to the local Steward CLI worker (~/.local/bin/steward). Use when isolating heavy repository exploration or multi-step edits out of the main agent context, racing parallel implementation strategies against a test check, running an independent diff review, or inspecting and rolling back Steward causal sessions.
---

# Steward CLI Worker

Steward (`~/.local/bin/steward`) is a headless causal-snapshot coding worker backed by a Rust Bonsai snapshot tree and SQLite causal DAG. Invoke it to execute bounded tasks in an isolated context window with parallel tool batching, dual-limit cognitive folding (`250K` attention soft limit + pre-flight hard window guardrail), SHA-256 anchored file claims, hard verification gates (`--check`), diskless batch `grep`, and instant rollback.

## When to Use

- **Context-isolated execution (`run`)**: Multi-file bug investigation, refactoring, or feature work that would otherwise fill your main context with raw file reads and test logs.
- **Speculative parallel strategies (`race`)**: Ambiguous bugs or performance fixes where racing 2–4 independent candidates against `--check` finds a verified patch faster than sequential trial-and-error.
- **Independent diff audit (`review`)**: Zero-history blind review that inspects only the task prompt and snapshot diff without seeing the author's chain of thought.
- **Session recovery & forensics (`status`, `undo`, `trace`)**: Resuming an interrupted (`130`/`143`) or `INCOMPLETE` run, reverting a bad turn via causal snapshot, or exporting an offline HTML flight-recorder report.

Skip Steward for trivial 1–2 file lookups or single-line edits that are faster to apply directly.

## Invocation Rules

1. **Binary path**: Prefer `~/.local/bin/steward` (non-login subshells may omit `~/.local/bin` from `PATH`).
2. **Explicit workspace & structured output**: Always pass `--cwd <repo_dir>` and `--output json` when calling from an agent.
3. **Verification gates (`--check`)**: Whenever the project has deterministic checks (unit tests, typechecker, linter), pass repeatable `--check "<exact_cmd>"`. Steward records shell receipts per snapshot tree and refuses `COMPLETE` (or `race` winner publication) until every configured check passes on the final tree.
4. **Prompt quality**: State the goal, relevant files/constraints, and acceptance criteria in `-p "..."`. Steward starts with a fresh context unless `-c` is passed.
5. **Credentials safety**: Never read `~/.config/steward/config.json` directly. Use `~/.local/bin/steward config --show` (which masks `api_key`) or `~/.local/bin/steward config --check` to verify connectivity.

## Core Workflows

### 1. Context-Isolated Task (`run`)

```bash
~/.local/bin/steward run \
  --cwd /path/to/repo \
  --check "pytest -q tests/test_target.py" \
  --output json \
  -p "Fix the off-by-one pagination bug in src/pager.py and add a regression test."
```

- Add `--review` to run an automatic zero-history blind review (plus a bounded repair turn if `NEEDS_FIX` is found) before returning.
- Control file-tool scope with `--permissions read-only|workspace-write|full-access` (also configurable via `STEWARD_PERMISSIONS` or `steward config --permissions ...`):
  - `read-only`: closed workspace/snapshot audit (`read`, `glob`, `grep` only; refuses symlinks and external paths).
  - `workspace-write` (default): writes stay locked inside `--cwd` (refusing symlinks), while explicit `read`/`glob`/`grep` can inspect host files (`~/...`, sibling worktrees, symlinked dependencies).
  - `full-access`: allows explicit external `edit`/`write` when running inside an outer OS sandbox (`race` candidates clamp back to `workspace-write`; diskless `review`/`recon` always stay snapshot-only).
- Override model settings per call only when requested (`--profile <name>`, `--model <id>`, `--effort low|medium|high|xhigh`).

### 2. Speculative Multi-Candidate Race (`race`)

```bash
~/.local/bin/steward race \
  --cwd /path/to/repo \
  -n 3 \
  --check "cargo test -p core" \
  --output json \
  -p "Eliminate the deadlock when closing idle channels."
```

- Pass `--recon` (or `--recon-steps <N>`) on unfamiliar or multi-file bugs so Steward runs a shared diskless read-only exploration trunk first, warming the KV cache and loading key files once before forking the candidate worktrees.
- Pass repeatable `--strategy "<hint>"` to steer each candidate explicitly (when both `-n` and `--strategy` are given, counts must match).
- By default, `race` shares host `node_modules` / `.venv` read-only across isolated candidate worktrees. Pass **`--no-share-deps`** whenever the task installs, upgrades, or mutates packages.
- Delta-only publication writes **only** paths changed by the winning candidate back to `--cwd` and preserves unrelated concurrent edits on the host.

### 3. Continuation vs. New Independent Turn

- **Resume pending/interrupted work** (preserves history and any active verification lock):
  ```bash
  ~/.local/bin/steward run --cwd /path/to/repo -c --output json \
    -p "Continue fixing the failing edge case and re-run the check."
  ```
- **Start an independent task in the same workspace session** (deterministically folds heavy prior-turn history at the turn boundary, resets task baseline, and clears prior verification locks):
  ```bash
  ~/.local/bin/steward run --cwd /path/to/repo -c --new-turn --output json \
    -p "Now update docs/cli.md to document the new flag."
  ```

### 4. Blind Review, Inspection, Rollback, & Trace

```bash
# Zero-history review of current session changes against baseline (0 = APPROVED, 1 = NEEDS_FIX / NO_VERDICT / ERROR)
~/.local/bin/steward review --cwd /path/to/repo --output json

# Inspect active session state, changed files, verification_required, and recent receipts
~/.local/bin/steward status --cwd /path/to/repo --output json

# View unified snapshot diff against session baseline
~/.local/bin/steward diff --cwd /path/to/repo

# Roll back workspace files and branch head to before the last user turn (or --to <node_id>)
~/.local/bin/steward undo --cwd /path/to/repo

# Export self-contained offline HTML flight recorder (branches, folded nodes, diffs, telemetry)
~/.local/bin/steward trace --cwd /path/to/repo --html /tmp/steward-trace.html
```

## Exit Codes & JSON Schemas

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Task reached `COMPLETE` (without `--review` hitting `ERROR`), or `review` verdict is `APPROVED`. |
| `1` | Task ended `INCOMPLETE` / `FAILED`, `run --review` hit review `ERROR` (author branch remains `COMPLETE`; re-run `steward review`), no verified `race` winner, or `review` returned non-`APPROVED`. |
| `2` | CLI usage / argument validation error. |
| `130` / `143` | Gracefully interrupted (`SIGINT` / `SIGTERM`); active branches saved as `INCOMPLETE` (resumable with `-c`). |

- **`run --output json` (`steward.result.v1`)**: `session_id`, `branch_id`, `head_id`, `tree_id`, `state`, `steps`, `files_changed`, `text`, `error`, `review`, `telemetry`, `elapsed_ms`.
- **`race --output json` (`steward.race.v1`)**: `session_id`, `branch_id`, `recon_branch`, `recon_steps`, `winner_branch`, `tree_id`, `state`, `verification` (`passed` | `failed` | `unverified` | `unknown`), `winner_verification`, `files_changed`, `candidates`, `text`, `error`.
- **`review --output json` (`steward.review.v1`)**: `verdict` (`APPROVED` | `NEEDS_FIX` | `NO_DIFF` | `NO_VERDICT` | `ERROR`), `reason`, `steps`, `state`, `error`, `skipped`.
