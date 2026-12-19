---
name: steward
description: >-
  Delegates self-contained coding, multi-module causal worldline split-fold,
  Off-Bonsai reference manual / Domain Pack / SKILL.md tasks (--read-dir / --pack / --skill / --probe),
  speculative multi-candidate racing, zero-history blind code review,
  concurrent-save-safe causal snapshot rollback, and offline trace export to the
  local Steward CLI worker (~/.local/bin/steward). Use when isolating heavy
  repository or manual exploration and multi-step edits out of the main agent
  context, slicing broad refactors across parallel worldlines, racing hypotheses
  against a tight check, running independent diff reviews, or serving ACP v1
  (with live _steward/reconfigure hot-plug and negotiated Desk bidirectional escalation).
---

# Steward CLI Worker

Steward (`~/.local/bin/steward`) is a 6-tool causal-snapshot coding microkernel backed by a Rust Bonsai snapshot engine (with K-way Myers `merge_trees` and diskless `grep`) and a SQLite causal DAG. Invoke it to execute bounded tasks in an isolated context window with Byte-0 KV-cache preservation, 4-section CWSP hysteresis folding (`180K/250K`), causal worldline split-fold (`ALL-of-K`), diskless epistemic probe-fold (`STEWARD_PROBE`), Off-Bonsai read-only mounts (`--read-dir` / `--pack`), hard verification receipts (`--check`), and concurrent-save-preserving rollback (`undo`).

## When to Use & Concurrency Selection

- **Context-isolated coding & broad multi-module work (`run`, `ALL-of-K`)**: Multi-file features, migrations, or refactors. Steward executes shared spine edits on Trunk, adaptively splits independent slices across 2–4 isolated worldlines (or eagerly with `--split`), merges authored hunks in Rust (`merge_trees`), and verifies on the live workspace.
- **Manual-heavy / proprietary SDK / EDA tasks (`run --read-dir` / `--pack`)**: Mounts multi-hundred-MB reference trees or Domain Packs (`steward.pack.v1`) Off-Bonsai (0 bytes added to snapshot `.db`) and evaporates heavy manual lookups via diskless `STEWARD_PROBE` branches.
- **Ambiguous narrow bugs with a tight oracle (`race`, `ANY-of-N`)**: Races 2–4 competing hypotheses concurrently and publishes only the first candidate passing `--check` (physical Occam's razor). **Only use `race` when `--check` is tight**; weak checks bias toward superficial guard-clause shortcuts.
- **Independent diff audit (`review`)**: Diskless, zero-history blind review inspecting only the task prompt, `tree_diff`, and snapshot/mounted reference files.
- **Forensics, recovery & IDE/bot hosting (`status`, `diff`, `undo`, `trace`, `acp`)**: Inspect causal state, invert authored deltas (`M -> B`) without deleting concurrent user edits, export an offline HTML trace, or serve ACP v1 over stdio.

Skip Steward for trivial 1–2 file lookups or single-line edits that are faster to apply directly.

## Invocation Rules

Personal installations can use prebuilt release archives on Linux, macOS, and WSL2 without a checkout, Rust, or PyPI dependencies. Extract the matching release and run `./install.sh` with `--skill antigravity`, `--skill claude`, or `--skill codex` to install this skill. Use `steward doctor --output json` to confirm the runtime checks pass and `config.ready` before attempting model work. A missing model configuration does not change the runtime exit code, and diagnostics never print API keys.

1. **Binary path**: Prefer `~/.local/bin/steward` (non-login subshells may omit `~/.local/bin` from `PATH`).
2. **Explicit workspace & structured output**: Always pass `--cwd <repo_dir>` and `--output json` when invoking from an outer agent.
3. **Verification gates (`--check`)**: Pass repeatable `--check "<exact_cmd>"` whenever deterministic checks exist. Steward records per-tree command receipts and blocks `COMPLETE` (or `race` winner publication) until every check passes on the final tree.
4. **Prompt quality**: State the goal, target files/invariants, and acceptance criteria in `"..."` (or `-p "..."`). Steward opens a fresh session unless `-c` is passed.
5. **Cluster shell & shared-NFS environment**: In `csh` / LSF / `module load` environments where `bash -lc` login profiles overwrite `PATH`, set `STEWARD_BASH_LOGIN=0` so Steward runs `bash -c` and preserves inherited toolchains. On network filesystems (NFS/Lustre/GPFS/CIFS), SQLite auto-falls back to `DELETE` journals (`STEWARD_SQLITE_JOURNAL=WAL|DELETE|TRUNCATE|MEMORY`), `STEWARD_BLOB_STORAGE=auto` uses self-contained `inline` capsules (`auto|pool|inline`), `STEWARD_STAT_CACHE=auto` disables cross-host `stat_cache` reuse on network workspaces (`auto|on|off`), and `live.json` records `host_id` to prevent cross-host reaping. Set **`STEWARD_STORE_DIR`** to node-local disk to move only hot SQLite/CAS/spill I/O onto local NVMe for full `WAL` concurrency while keeping `config.json` and `auth.json` shared across nodes. Read-only `status`/`diff`/`trace` safely inspect active cross-host sessions without mutating `live.json` or SQLite.
6. **Credentials safety**: Never read `~/.config/steward/config.json` or `auth.json` (`<state_dir>/auth.json`) directly. Use `~/.local/bin/steward config --show`, `~/.local/bin/steward mcp list --output json`, or `~/.local/bin/steward doctor --output json` (all redact API keys, OAuth tokens, and secret headers).

## Core Workflows

### 1. Context-Isolated Execution & Worldline Split-Fold (`run`)

```bash
~/.local/bin/steward run \
  --cwd /path/to/repo \
  --check "pytest -q tests/test_target.py" \
  --output json \
  -p "Refactor the exporter interface in core/model.py and update the JSON, CSV, and Markdown exporters."
```

- **Worldline Split-Fold (`--split` / `--max-worldlines <K>` / `--worldline-timeout <sec>`)**: Enabled adaptively by default (`--max-worldlines 4`) once broad multi-file scope is observed. Pass `--split` to offer worldline slicing from Step 1 on known multi-module tasks; pass `--max-worldlines 0` to enforce strictly serial single-branch execution. Stream idle/total timeouts and child worldline hard cutoffs scale automatically by active `--effort` (`<= medium`: `240s` idle / `900s` total & worldline; `high`: `360s` / `1500s`; `xhigh`/`max`/`ultra`: `600s` / `2400s`), with Soft Deadline closing turns before hard cutoff, independent cache keys for concurrent slices, probes and race candidates, and optional overrides via `--timeout`, `--idle-timeout`, and `--worldline-timeout` (or `config.json` / `STEWARD_*` env). `bash` defaults to `300_000ms` (max `1_800_000ms`).
- **Worldline orchestration pattern (`Spine -> Disjoint Slices -> Merge Check`)**: When delegating multi-package builds with `--split`, structure `-p` so Trunk defines any shared types/interfaces spine first, then fans out `2–4` non-overlapping package/file slices across parallel worldlines (preventing conflicting edits on shared headers), merges authored hunks via `merge_trees`, and runs integration `--check` gates on Trunk.
- **Blind review gate (`--review`)**: Appends an automatic zero-history blind review (plus one bounded repair pass on `NEEDS_FIX`) before returning.
- **Multimodal `read` & MCP vision**: `read` natively inspects static images (`PNG`/`JPEG`/`WebP`/`BMP`, plus `crop=[x,y,w,h]` 1:1 detail; `.svg` stays editable text), timestamped animated-GIF and `ffmpeg` video contact sheets (`start_sec`/`end_sec`/`frames`, `frames=1` for single frame), and native `WAV` / `ffmpeg` audio acoustics + waveform/STFT-spectrogram PNGs (plus `mcp_call` image pass-through), storing previews in CAS `blobs.db` pointers without bloating session SQLite logs.
- **Permission modes** are selected with `--permissions read-only|read-only-exec|workspace-write|full-access`.
  - `read-only`: no `bash`, `edit`, or `write`; reads the workspace snapshot and authorized `--read-dir` / `--pack` / `--write-dir` mounts (diskless `STEWARD_PROBE` remains available).
  - `read-only-exec` keeps the same file restrictions and requires a separate terminal or ACP approval for each `bash` command. Approved commands run with host privileges. Diskless probes stay shell-free.
  - `workspace-write` (default): file tools can write inside `--cwd` and, on the trunk only, inside explicitly authorized `--write-dir` roots (refusing symlinks); explicit `read`/`glob`/`grep` can inspect host files and mounts.
  - `full-access`: permits explicit external host `edit`/`write` inside an outer sandbox, while **still hard-denying writes to `--read-dir` / `--pack` mounts** (`race` and worldline slice children clamp writes to their isolated worktrees).
- **MCP Client isolation (`--mcp <name>` / `--no-mcp`) & Three-Tier Extension Boundary**: Static manuals and Unix `--check` validators belong in declarative Domain Packs (`steward.pack.v1`); cross-process/cross-language services use external `stdio` or Streamable HTTP MCP servers via `steward mcp add|remove|enable|disable|list|login|logout` (`steward.mcp.v1`; dynamic OAuth 2.1 tokens stay isolated in `<state_dir>/auth.json`, schema `steward.auth.v1`) exposing only two byte-constant meta-tools (`mcp_list` / `mcp_call`) without expanding remote schemas into Byte-0 `tools=[...]`; in-process Python `Tools` embedders use `RoutedTools` / `route_tools` + `Effect.exclusive` + `Tools.resolve_call` for hot/cold schema routing with Byte-0 stability, per-call parallel batching, and target-scoped ACP approval isolation. Pass `--mcp <name>` to attach specific server(s) or `--no-mcp` for a pure-kernel run without external MCP.
- **Model & pool selection**: Override per call only when requested via `--profile <name>`, `--model <id>` or cross-pool `--model <profile>/<model>`, and `--effort none|minimal|low|medium|high|xhigh|max|ultra|persistent` (automatically converged to the model's supported tier). Humans can curate multi-key pools interactively via `~/.local/bin/steward config --discover`.

### 2. Off-Bonsai Reference Manuals, Domain Packs & Passive `SKILL.md` Bundles (`--read-dir`, `--pack`, `--skill`, `--probe`)

```bash
# Mount a Domain Pack (pack.json: read-only manual + safe <pack>/bin PATH + default checks + diskless STEWARD_PROBE)
~/.local/bin/steward run \
  --cwd /path/to/chip-repo \
  --pack /opt/packs/sta-tcl \
  --output json \
  -p "Migrate constraints/top.tcl to the new timing spec and pass sta-lint."

# Or mount one or more bare reference directories (auto-detects root llms.txt / INDEX.md)
~/.local/bin/steward run \
  --cwd /path/to/repo \
  --read-dir /opt/vendor/sdk-docs \
  --read-dir /opt/vendor/include \
  --output json \
  -p "Implement the DMA ring buffer wrapper matching the vendor header contracts."
```

- Repeatable `--read-dir <dir>` and `--pack <dir>` work across `run`, `race`, and `acp` (and in `read-only` audits and diskless `review` / `recon` / `STEWARD_PROBE` branches) with strict S1 `O_NOFOLLOW` traversal and zero Bonsai snapshot bloat.
- Repeatable `--write-dir <dir>` (also `write_dirs` in config or ACP `writeDirs`) authorizes existing Off-Bonsai output directories. They cannot overlap the workspace, readable mounts or protected state. Only writable trunk file tools can change them; slices, probes and race candidates cannot. Inspect `external_files_changed` in CLI JSON or `externalFilesChanged` in ACP status; workspace undo does not revert these edits.
- **Passive `SKILL.md` bundles (`--skill <name_or_dir>` / `--no-skills`, `steward skill` CLI `steward.skills.v1`)**: Workspace skills (`.steward/skills/*`, `.agents/skills/*`) and enabled global/registered skills (`~/.config/steward/skills/*` or `config.json["skills"]`) advertise only a bounded 1-line frontmatter summary in a latest-value tail catalog (`Available skills (read SKILL.md on demand): ...`) and never modify `PATH` or `checks`. Pass `--skill <name_or_dir>` to select specific skills (even if globally disabled or discovered externally via `--discover-external` across `~/.claude/skills`, `~/.codex/skills`, `~/.gemini/config/skills`) or `--no-skills` to suppress all skills.
- Mounting any external `--read-dir`, `--pack`, or external `--skill` automatically unlocks **`STEWARD_PROBE:`** (`1 <= K <= max_worldlines` zero-disk read-only research branches that evaporate heavy manual reads into a bounded `<canon_path>#L<start>-L<end>` contract card). Pass `--probe` to enable diskless probes even without external mounts.
- Explicit CLI `--check` overrides `pack.json` default `checks`.

### 3. Speculative Multi-Candidate Race (`race`)

```bash
~/.local/bin/steward race \
  --cwd /path/to/repo \
  --recon \
  -n 3 \
  --check "cargo test -p core" \
  --output json \
  -p "Eliminate the intermittent deadlock when closing idle channels."
```

- Pass `--recon` (or `--recon-steps <N>`) on unfamiliar bugs to share diskless exploration results across isolated candidates. Each candidate derives its own `prompt_cache_key` from its `branch_id`. Local proxies can use `X-Steward-Parent-Branch` for parent affinity.
- Pass repeatable `--strategy "<hint>"` to steer candidates explicitly (if both `-n` and `--strategy` are provided, counts must match).
- `race` shares host `node_modules` / `.venv` read-only by default; pass **`--no-share-deps`** whenever candidates install, upgrade, or mutate dependencies.
- Delta-only publication writes only paths modified by the winning candidate back to `--cwd`, preserving unrelated live edits.

### 4. Continuation vs. New Independent Turn

- **Resume pending or interrupted work** (preserves history and any active verification lock):
  ```bash
  ~/.local/bin/steward run --cwd /path/to/repo -c --output json \
    -p "Finish the remaining failing edge case and re-run the check."
  ```
- **Start a new independent task in the same workspace session** (folds heavy prior-turn history at the turn boundary, resets task baseline, and clears prior verification locks):
  ```bash
  ~/.local/bin/steward run --cwd /path/to/repo -c --new-turn --output json \
    -p "Now update docs/cli.md to document the new option."
  ```

### 5. Blind Review, Forensics, Concurrent-Save-Safe Rollback & ACP Server

```bash
# Zero-history blind review against session baseline (exit 0 = APPROVED, 1 = NEEDS_FIX / NO_VERDICT / ERROR)
~/.local/bin/steward review --cwd /path/to/repo --output json

# Inspect active session state, list saved workspace sessions, or view token/cache telemetry stats
~/.local/bin/steward status --cwd /path/to/repo --output json
~/.local/bin/steward sessions --output json
~/.local/bin/steward stats --output json

# View unified snapshot diff against session baseline
~/.local/bin/steward diff --cwd /path/to/repo

# Invert authored turn/worldline deltas (M -> B) without deleting unrelated concurrent saves (or --to <node_id>).
# Refuses silently crossing irreversible external effects unless --workspace-only is passed (which adds a residual barrier).
~/.local/bin/steward undo --cwd /path/to/repo
~/.local/bin/steward undo --cwd /path/to/repo --workspace-only

# Hard-preempt a live runaway/wedged session (--force) or sweep dead-owner orphans, verifying fenced: true
~/.local/bin/steward reap --session <id> --force --undo --output json
~/.local/bin/steward reap --session <id> --output json
~/.local/bin/steward reap --all --output json
~/.local/bin/steward gc --dry-run --migrate --prune-older-than 30d --output json

# Export self-contained offline HTML flight recorder (branches, worldlines, folded nodes, diffs, telemetry)
~/.local/bin/steward trace --cwd /path/to/repo --html /tmp/steward-trace.html

# Passive skills (steward.skills.v1); external entries are inventory only
steward skill list --cwd /repo --discover-external --output json
steward skill add docs /opt/skills/docs --disabled
steward skill enable docs  # also: disable docs, remove docs
steward run --cwd /repo --skill docs "Check examples"  # or --no-skills

# Manage external MCP servers & OAuth 2.1 vault (never prints raw tokens or secret headers)
~/.local/bin/steward mcp add docs --url https://mcp.example.com/mcp
~/.local/bin/steward mcp login docs --no-browser
~/.local/bin/steward mcp list --output json
~/.local/bin/steward mcp logout docs

# Start zero-network ACP v1 stdio JSON-RPC server for IDE / bot hosts
~/.local/bin/steward acp --read-dir /opt/vendor/docs
```

ACP `_steward/reconfigure` applies at trunk boundaries (`steward_capabilities_update`) without changing Byte 0. Pass `writeDirs` to replace session writable grants and `foldTokens` to set the live fold window (e.g. `"512k"`, `"1m"`, or `0`/`null` to reset to the profile/CLI value). MCP declarations remain fixed even at zero servers unless `--no-mcp`. Desk must opt in at both initialization and session open for `ask_host` (reverse `_steward/ask_host`, sole call, Trunk only) and `steward_milestone` (`steward.milestone.v1`). Reply `retry` after queuing a capability during a host wait.

## Exit Codes & JSON Schemas

| Exit Code | Meaning |
| :--- | :--- |
| `0` | Task reached `COMPLETE` (without `--review` hitting `ERROR`), `review` verdict is `APPROVED`, or all targeted `reap` sessions achieved `fenced: true` (`--all` skips live owners). |
| `1` | Task ended `INCOMPLETE` / `FAILED`, `run --review` hit review `ERROR` (author branch remains `COMPLETE`; re-run `steward review`), no verified `race` winner, `review` returned non-`APPROVED`, or `reap` refused a live owner without `--force` / failed fencing. |
| `2` | CLI usage / argument / mount validation error (including `--all --force` or `--all --undo`). |
| `130` / `143` | Gracefully interrupted (`SIGINT` / `SIGTERM`); active branches saved as `INCOMPLETE` (resumable with `-c`). |

- **`run --output json` (`steward.result.v1`)**: `session_id`, `branch_id`, `head_id`, `tree_id`, `state`, `steps`, `files_changed`, `text`, `error`, `review`, `telemetry`, `elapsed_ms`.
- **`race --output json` (`steward.race.v1`)**: `session_id`, `branch_id`, `recon_branch`, `recon_steps`, `winner_branch`, `tree_id`, `state`, `verification` (`passed` | `failed` | `unverified` | `unknown`), `winner_verification`, `files_changed`, `candidates`, `text`, `error`.
- **`review --output json` (`steward.review.v1`)**: `verdict` (`APPROVED` | `NEEDS_FIX` | `NO_DIFF` | `NO_VERDICT` | `ERROR`), `reason`, `steps`, `state`, `error`, `skipped`.
- **`reap --output json|jsonl` (`steward.reap.v1`)**: `session_id`, `fenced`, `skipped_alive`, `boot_mismatch`, `killed_owner_pid`, `killed_pgids`, `skipped_reused_pgids`, `killed_escaped_pids`, `killed_bridge_pids`, `recovered_branches`, `undone`, `changed`, `undone_to_node_id`, `workspace_undone`, `uncommitted_workspace_changes`, `external_effects`, `pending_effects`, `fully_undone`. For an open ACP session, prefer `_steward/reap` so the server and store bridge stay alive; cancelling any model request immediately aborts its HTTP socket, and loopback proxies receive `X-Steward-Session` / `X-Steward-Branch` / `X-Steward-Parent-Branch` / `X-Steward-Role` headers (external endpoints require `STEWARD_CAUSAL_HEADERS=1`).
