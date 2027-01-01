---
name: steward
description: >-
  Delegates context-isolated multi-file coding, parallel causal worldline split-fold,
  Off-Bonsai reference manual / Domain Pack / SKILL.md tasks (--read-dir / --pack / --skill / --probe),
  speculative multi-candidate racing, zero-history blind diff review, and concurrent-save-safe
  rollback to Steward (via steward_* MCP tools or ~/.local/bin/steward). Use whenever broad
  exploration, multi-module refactoring, hypothesis racing, or independent code review would
  bloat the outer agent context.
---

# Steward Context-Isolated Worker

## 1. Outer-Agent Delegation Rules (Read First)

1. **Prefer MCP tools over shell & honor windowed `RUNNING` handles**: When `steward_run`, `steward_race`, `steward_review`, and `steward_manage` MCP tools are available in your tool list (Claude Code, Codex, Antigravity, or DSH plugin), **call the MCP tool directly** instead of `bash`. MCP runs outside per-command network/filesystem sandboxes, honors 40-minute worldline budgets, and streams live progress. Long `steward_run` / `steward_race` MCP calls automatically yield a `state: "RUNNING"` handle (`steward.mcp.job.v1`) at ~110s (`wait_seconds`, default `110`) so ~3-minute host MCP RPC timeouts never kill Steward mid-step; whenever `state: "RUNNING"` is returned, call `steward_manage(action="wait", job_id=...)` until completion (or `action="cancel"` to stop it).
2. **Budget `max_steps` for deep `--split` refactors**: `max_steps` (`--max-steps`, default `120`) is shared across trunk + `--split` slices (`(remaining - 6) // K` per slice). Raise `max_steps` (e.g. `200-320`) alongside `timeout_seconds` (`--run-timeout`) for heavy 3–4 slice refactors; on `steward_race`, `max_steps` sets the per-candidate step budget.
3. **CLI fallback**: Only fall back to `~/.local/bin/steward ... --cwd <repo_dir> --output json` when MCP tools are not mounted. In hosts with short shell timeouts, set command timeout `>= 900000` ms or run asynchronously; in `csh` / LSF / `module load` clusters where login profiles reset `PATH`, set `STEWARD_BASH_LOGIN=0`.
4. **No post-completion regurgitation**: When Steward returns `state: "COMPLETE"` with `verified: true` (or `APPROVED`), **trust `files_changed` and the returned delivery summary**. Do **not** re-read every modified file back into your outer context unless diagnosing a follow-up integration issue.
5. **Always attach `--check` (`checks`)**: Pass repeatable deterministic test/build commands whenever available so Steward enforces physical per-tree verification receipts before reporting `COMPLETE`.
6. **Skip Steward** for trivial 1–2 file lookups or single-line edits faster to apply directly.
7. **Credentials & diagnostics**: Never read `~/.config/steward/config.json` or `auth.json` (`steward.auth.v1`) directly. Inspect readiness with `steward_manage(action="doctor")` or `~/.local/bin/steward doctor --output json`, `~/.local/bin/steward config --show`, and `~/.local/bin/steward mcp list --output json` (`steward.mcp.v1`). Wire harnesses or sign in via `~/.local/bin/steward connect`.

## 2. Mode Selection Matrix

| Task Shape | MCP Tool | CLI Equivalent | Key Options & Guidance |
| :--- | :--- | :--- | :--- |
| **Multi-file feature / refactor** | `steward_run` | `steward run` | Adaptive parallel worldlines (`merge_trees`); pass `split=true` (`--split`, `--max-worldlines`) when Trunk defines shared interfaces first and fans out disjoint slices; raise `max_steps` (e.g. `200-320`) + `timeout_seconds` for heavy 3–4 slice refactors; add `review=true` (`--review`) for auto blind review. |
| **Large SDK / EDA / manual task** | `steward_run` | `steward run --read-dir` / `--pack` | Mounts external docs/packs (`pack.json`, `steward.pack.v1`) Off-Bonsai and unlocks diskless `STEWARD_PROBE` (`--probe`) research branches. |
| **Ambiguous bug + tight test** | `steward_race` | `steward race` | Races 2–4 isolated candidates (`--recon` shared recon; optional `max_steps` per candidate; pass `--no-share-deps` if mutating `node_modules`/`.venv`). **Only use when `checks` (`--check`) is tight.** |
| **Zero-history blind diff audit** | `steward_review` | `steward review` | Audits uncommitted `git diff` or Steward session baseline in `read-only` isolation (`APPROVED` vs `NEEDS_FIX`). |
| **Wait / cancel / status / diff / undo** | `steward_manage` | `steward status` / `diff` / `undo` | `action="wait"` / `"cancel"` continues or stops a background `state: "RUNNING"` MCP job (`steward.mcp.job.v1`); `undo` inverts Steward edits without deleting concurrent user saves (`--workspace-only` crosses external effects). |

## 3. CLI & Capability Reference

```bash
# Isolated run, continuation (-c), or clean turn boundary (-c --new-turn)
~/.local/bin/steward run --cwd /path/to/repo --check "pytest -q" --review --output json -p "Task goal and invariants"
~/.local/bin/steward run --cwd /path/to/repo -c --new-turn --output json -p "Follow-up independent task"

# Speculative race with shared diskless recon
~/.local/bin/steward race --cwd /path/to/repo --recon -n 3 --check "cargo test -p core" --output json -p "Fix channel close deadlock"

# Blind review, session inspection, rollback, HTML trace, storage GC & orphan fencing
~/.local/bin/steward review --cwd /path/to/repo --output json
~/.local/bin/steward status --cwd /path/to/repo --output json
~/.local/bin/steward sessions --output json
~/.local/bin/steward stats --output json
~/.local/bin/steward telemetry status --output json  # on | off | summary | errors --limit 20 | clear --yes | migrate
~/.local/bin/steward diff --cwd /path/to/repo
~/.local/bin/steward undo --cwd /path/to/repo
~/.local/bin/steward trace --cwd /path/to/repo --html /tmp/steward-trace.html
~/.local/bin/steward gc --dry-run --prune-older-than 30d --output json
~/.local/bin/steward reap --session <id> --force --undo --output json  # emits steward.reap.v1

# Harness wiring, MCP server bridge, external MCP client, passive skills & ACP v1 server
~/.local/bin/steward connect
~/.local/bin/steward mcp-serve
~/.local/bin/steward skill list --cwd /path/to/repo --discover-external --output json  # steward.skills.v1; --skill <name> / --no-skills
~/.local/bin/steward mcp list --output json  # add | remove | enable | disable | login | logout; --mcp <name> / --no-mcp (mcp_list & mcp_call)
~/.local/bin/steward acp --read-dir /opt/vendor/docs
```

- **Permissions (`--permissions`)**: `read-only` | `read-only-exec` | `workspace-write` (default) | `full-access`.
- **Model & reasoning (`--profile`, `--model`, `--effort`)**: Efforts span `none` | `minimal` | `low` | `medium` | `high` | `xhigh` | `max` | `ultra` | `persistent` (converged to model family). Supports native `chat`, `responses`, `anthropic`, and `gemini` wire protocols.
- **ACP & causal telemetry**: Open ACP sessions support live `_steward/reconfigure` (`steward_capabilities_update`), `_steward/reap`, and opt-in Desk `ask_host` (`_steward/ask_host`) + `steward_milestone` (`steward.milestone.v1`). Loopback proxies receive `X-Steward-Session` causal headers (external endpoints require `STEWARD_CAUSAL_HEADERS=1`).
