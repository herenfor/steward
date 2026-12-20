# Steward

**English** | [简体中文](README_zh.md)

> **All Context You Need; All Attention You Need.**
> A minimal **Causal-Snapshot Coding Microkernel** for long-horizon software engineering and self-hosted evolution.
> `v2.9.0` · `Apache-2.0` · `Python >= 3.12 (0 PyPI runtime deps)` · `Rust Bonsai + SQLite` · `ACP v1`

Most coding agents push state management into sprawling prompts, human-style subagent polling loops, and mutable serial shells—causing quadratic token replay and severe attention dilution as sessions grow. **Steward** takes the opposite path: it exposes **permanently only 6 plain-text physical tools** (`read`, `edit`, `write`, `glob`, `grep`, `bash`) to the model, while a deterministic **Rust causal engine + zero-dependency Python stdlib scheduler** manages **Bonsai content-addressed snapshot trees, an SQLite causal DAG, Causal Worldline Split-Fold, dual-watermark working-set folding, zero-history diskless blind review, and speculative racing**.

The LLM focuses strictly on reading code, editing code, and running checks; snapshot isolation, Byte-0 KV-cache pinning, K-way line-level merging, verification locks, and causal rollback are handled entirely underwater by the microkernel.

---

## Personal developer installation

Use Python 3.12+ and Bash with a [prebuilt release](https://github.com/herenfor/steward/releases) for Linux x86_64/aarch64 or macOS arm64/x86_64. **Windows: install and run the Linux build inside WSL2.** Native Windows lacks the required POSIX file and process-group operations. No git checkout, Rust toolchain, or PyPI dependencies are required.

- **Archive:** Extract the matching `.tar.gz` and run `./install.sh`. It installs to `$HOME/.local` by default; add its `bin` directory to `PATH`. Use `--prefix DIR` to change the location, `--skill antigravity|claude|codex|all` to install the optional companion skill, or `--no-doctor` to skip the diagnostic.
- **Remote:** `curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh` selects and verifies the archive against `SHA256SUMS` before extracting it.
- **Wheel:** In an activated virtual environment, run `python -m pip install --no-index --no-deps ./steward-*.whl` from a directory containing the matching wheel.

`steward doctor --output json` checks Python, Bash, bridge compatibility and writable state offline, without printing API keys. Its `platform` section checks `dir_fd`, no-follow file access, locking and process groups. Missing requirements cause exit 1; Linux `/proc` escapee discovery is optional. In a shared checkout, point `STEWARD_KERNEL_BIN` at an executable bridge built for this OS and CPU. An unconfigured model is not a runtime failure; run `steward config` to set it up.

## Key Capabilities

- **Immutable 6-Tool Surface & Single-Turn Batching**
  `TOOL_NAMES` is locked at `read` / `edit` / `write` / `glob` / `grep` / `bash`—no `spawn_agent`, `poll_agent`, or bureaucratic state envelopes. Built-in `read(..., outline=True)` symbol skeletons, zero-PyPI-dependency multimodal `read` (static images with lossless `1:1` `crop`, timestamped animated-GIF/FFmpeg-video contact sheets & time-window drill-down, native WAV/FFmpeg audio acoustics + waveform/STFT-spectrogram PNGs, and `mcp_call` image pass-through backed by CAS `blobs.db` pointers), within-epoch read deduplication (`[Unchanged in context]`), multi-hunk `edits` / multi-file `*** Begin Patch` atomic mutations, and parallel read-only tool batching eliminate $O(N^2)$ single-tool shell round-trips.
- **Rust Bonsai Snapshots & Sub-30ms Diskless Branching**
  Every tool batch commits an immutable Bonsai tree (32-step keyframes + deltas, nanosecond Racy-Git `stat` cache, content-addressed Zlib blobs). `fork(carry_history=False, workspace=None)` spawns diskless read-only views in `O(1)`; Rust multi-core unique-blob decompression (`grep_candidates`) searches a **1,638-file repository in `25.5 ms` over 3 pipe RPCs**.
- **Causal Worldline Split-Fold (`depth <= 1`)**
  Breaks out of human-org-chart subagent mimicry: after laying down shared interfaces on Trunk, a trailing line-anchored `STEWARD_SPLIT: [...]` control directive forks $K$ parallel worldlines with the same initial prompt and tool definitions (adaptive awakening after ≥ 5 files or ≥ 8 steps, or `--split` from step 1). Sibling slices synchronize shared-file divergence via a debounce-free level-triggered WAR/RAW bus, and collapse via Rust `merge_trees` (**K-way Myers closed-footprint hunk merge + prefix-free path topology repair**) into **1 single trunk collapse node** with zero `<<<<<<<` markers on disk—evaporating `200K+` tokens of local trial-and-error while keeping `append_only_rate = 1.0`.
- **4-Section Causal Working-Set Folding (`180K / 250K` Hysteresis) & SHA-256 Claims**
  Folds only at natural phase boundaries inside `[180K, 250K)` tokens into a zero-overlap **Markov 4-section receipt** (`:handoff` semantic summary reusing cached prefix + Bonsai workspace delta/outline index + deduplicated command receipts + SHA-256 blob-anchored `CLAIM` invariants that auto-invalidate on external edits).
- **Zero-History Diskless Blind Review (`--review`), Speculative Race (`race --recon`), & Three-Tree Undo**
  - **Blind Review**: forks a diskless, zero-history read-only branch auditing `baseline -> head` `tree_diff`; auto-forks a repair pass on `NEEDS_FIX`.
  - **Speculative Race**: Optional diskless recon gives $N$ isolated candidates the same starting context. Each candidate uses a `prompt_cache_key` derived from its own `branch_id`. Proxies can use `X-Steward-Parent-Branch` for parent affinity. Steward publishes the first candidate that passes all `--check` gates.
  - **Three-Tree Separation (`B, M, P`), External Causal Axis `S = (T, E)`, & Honest Undo**: distinguishes split base `B`, authored merged tree `M`, and live published tree `P`; `steward undo` inverts `M -> B` only across both `worldline` splits and `race` publications, **never deleting unrelated concurrent saves in the user's editor**. When irreversible or unsettled external effects (`Write.EXTERNAL` via MCP, host bridges, or `full-access` off-workspace edits) occurred, write-ahead intents (`steward.effect.intent`) track pending state, advance the `(tree_id, effect_id)` causal barrier, and refuse silent partial rollback unless `--workspace-only` (ACP `workspaceOnly: true`) is explicitly passed—appending a residual barrier so pre-undo `PASS` receipts can never resurrect.
- **Off-Bonsai Read-Only Mounts, Diskless Probe-Fold & Domain Pack Contract v1 (`--read-dir` / `--pack` / `--probe`)**
  Attach multi-hundred-MB reference manuals, hardware SDKs, or static validators without adding a 7th tool or bloating `{sid}.db` snapshots: Layer 1 (`--read-dir`) exposes strict `O_NOFOLLOW` Off-Bonsai read roots across every mode, diskless branch, worldline, and race; Layer 2 (`STEWARD_PROBE: [...]`) spawns zero-disk (`workspace=None`) research branches with the same prompt prefix and independent cache keys. They return a bounded evidence card; Layer 3 & 4 (`pack.json`, `steward.pack.v1`) expand cleanly into read roots, interpreter-isolated `<pack>/bin` `PATH` injection, and `--check` diagnostics with `[DOC] <canon>#Lstart-Lend` pointers.
- **Scoped external writes (`--write-dir`)**: Grant an existing directory outside the workspace with repeatable `--write-dir`, `config.json` `write_dirs`, or ACP `writeDirs`. `read`/`glob`/`grep` can inspect it in all modes; `edit`/`write` can change it only on a writable trunk, never in worldline slices or race candidates. Changes stay out of snapshots and appear separately in `steward status --output json` as `external_files_changed`.
- **Peripheral MCP Client Bus, Capability-Scoped Approval & Open OAuth 2.1 Vault (`steward mcp`)**
  Connect standard `stdio` and Streamable HTTP MCP servers (via CLI `steward mcp` or ACP `mcpServers`) without polluting Byte-0 KV caches: remote tool catalogs are never expanded into top-level `tools=[...]`, exposing only two fixed meta-tools (`mcp_list`, `mcp_call`) with `spill_output` bounding, non-replayable HTTP dispatch for `tools/call`, and `reap` process fencing for `stdio` children. In ACP `accept-edits`, host approval caches strictly by `(authority, operation, scope)` (and omits `allow_always` for single-shot `scope: null` requests), while `STEWARD_SPLIT` and `race` views uniformly block `Write.EXTERNAL` across all tools. Dynamic OAuth 2.1 credentials (RFC 9728 / RFC 8414 / RFC 7591 DCR / PKCE `S256` / RFC 8707 `resource` / RFC 8628 Device Grant / single-flight refresh) live in a `0600` locked `<state_dir>/auth.json` vault (`steward.auth.v1`) isolated from `config.json` and protected from file tools and Bonsai snapshots.
- **Three extension tiers, three lifetimes**
  Use foreground `bash` for Domain Pack validators and session-owned `stdio` MCP for reusable helpers. Supervise persistent services independently; a Tier 3 Python `TaskSpec` can call them with `Write.EXTERNAL` for mutations. `RoutedTools(base, split_writes=True)` adds `<prefix>_write` for writes or approval requests alongside `<prefix>_help` and `<prefix>_call`. The factory fixes these declarations across branches; the target's permissions still apply.
- **Receipt-safe previews**
  `bash` and routed calls reserve room for `[exit code: N]` within 8 KiB. Use `read` or `grep` on the linked spill log for more. Python embedders can add advice via `Tools.bash_hint` as separate context without changing tool output, receipts or logs.
- **Native ACP v1 Server & Stdlib Arrow-Key TUI**
  `steward config --discover` launches a pure-stdlib alternate-screen TUI to probe `/models`, auto-detect `responses` transport, synthesize 3-layer per-model `reasoning_efforts`, and curate `<profile>/<model>` whitelists. `steward acp` starts with zero network calls, driving per-model thinking sliders (`_meta.reasoningEfforts`), mid-turn `_session/steering`, and 2-meta-tool host bridge isolation.

---

## Empirical Efficiency & System Footprint

See [Empirical Study (v2.8.0)](docs/empirical-study-v2.8.md) ([简体中文](docs/empirical-study-v2.8.zh.md)), [Engineering Notes: All Context You Need; All Attention You Need](docs/engineering-notes.md), [Benchmark Report](docs/benchmarks.md), and [Cross-Harness Controlled Evaluation](docs/benchmark-cross-harness-3051c4d.md) for full wire ledgers.

### 1. Controlled Self-Hosting Token Ledger (Same Model, Same Repository)

All runs below use the **same frontier Responses API model**; **Effective Billing Units** follow standard cache pricing weights (`1× uncached input + 0.1× cached input + 4× output` tokens):

| Harness & Real Engineering Task | Effort | Requests / Tool Calls | Total Input | Cache Hit | Uncached Input | Output | **Effective Billing Units** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Codex CLI**: Core unified refinement (no blind review) | `xhigh` | 76 / 74 | 9.41M | 95.3% | 444.9K | 51.3K | **1,547K** |
| **Codex CLI**: Commit-range independent review | `high` | 88 / 81 | 15.77M | 95.4% | 723.1K | 29.2K | **2,344K** |
| **Codex CLI**: `SeLis` (1,638 files) 3-commit blind audit | `xhigh` | 61 / 60 | 11.86M | 93.0% | 831.8K | 27.2K | **2,044K** |
| **Steward Self-Host 1**: 5+1 stress hardening (**+ blind review & repair**, 9 files) | `xhigh` | 37 / 117 | 2.31M | 79.3% | 478.9K | 24.1K | **759K** |
| **Steward Self-Host 2**: Dual-watermark fold & claims (**+ blind review & repair**, 4 files) | `xhigh` | 32 / 88 | 1.86M | 90.6% | 175.8K | 23.0K | **437K** |
| **Steward Self-Host 3**: Cross-Rust/Python diskless `grep` (**+ blind review**, 8 files) | `xhigh` | **24 / 83** | **0.94M** | 88.2% | **111.0K** | **13.1K** | **246K** |
| **Steward 3-Run Total** (3 implementations + 3 blind reviews + 2 repairs, 21 files) | `xhigh` | 93 / 288 | **5.12M** | 85.0% | 765.7K | 60.2K | **1,441K** |

### 2. Runtime Footprint & Micro-Latencies (Linux `smaps_rollup` / `SeLis` 1,638-File Repo)

| Metric | Measured Value |
| :--- | :--- |
| **Binary & Dependencies** | Stripped Rust `steward-kernel-bridge` **`3.25 MB`** (Linux release statically linked with `musl`, zero dynamic library dependencies) + Python stdlib **`~580 KB`** — **0 PyPI / NPM dependencies** |
| **Physical Memory (PSS)** | Idle `steward acp`: **`20.5 MB`**; 1 active session: **`24.8 MB`**; **10 concurrent sessions: `35.3 MB` total (`3.53 MB/session` amortized)** |
| **Kernel Latencies** | Cold `initialize` handshake: `80.6 ms`; `session/new` snapshot + DB init: `16.9 ms`; 1,638-file diskless `grep`: **`25.5 ms`**; 30 MB DB projection: `2.3 ms` |
| **Prefix Immutability** | **`append_only_rate = 1.0`** across both exposed CoT (DeepSeek Chat) and opaque reasoning items (Responses API) through worldline splits and folds |

### 3. Independent Community A/B Benchmarks (Contributed via [GitHub Issue #2](https://github.com/herenfor/steward/issues/2) by [`@Gu995`](https://github.com/Gu995))

| Controlled Same-Model Benchmark (`deepseek-flash` `high`) | Steward Result | Baseline Agent Result | Measured Delta |
| :--- | :--- | :--- | :--- |
| **Pure Kernel 3-Repo Blind Suite** (`steward run` fixed 6 tools vs `DSH`, 17 post-exit hidden adversarial tests) | **`3/3` (`17/17` hidden)** · `2,338` step-1 prompt · `54` steps / `76` calls · **`1.14M` total tokens** · `append_only_rate = 1.000` · **`1.27%–1.31%` Rust bridge + tool overhead** | `3/3` (`17/17` hidden) · `4,549` step-1 prompt · `56` steps / `88` calls · `1.45M` total tokens | **`-48.6%` static prefix · `-21.7%` total tokens** *(2.9× more unit/fuzz tests authored)* |
| **65nm CMOS Silicon Loop (6 Milestones, RHEL 7.9 + NFS + LSF)** (controlled `steward` MCP vs free-shell scripting; 53–86 step production runs hit **`95.7%–97.5%` KV cache**) | **`6/6` signoff (`450.3s`)** · `51` steps / `75` calls (`94.7%` 1st-try success) · **`4.40M` total tokens** | Hard timeout at `1,200.8s` (`rc=1`, 9 leaked background procs) · `197` steps / `211` calls · `31.24M` total tokens | **`>= 2.67×` faster · `-85.9%` (`7.10×` lower) token throughput** |
| **`v2.4.0` Pure-Core 1,064-Step Dogfooding** (CentOS 7.7 `glibc 2.17` static `musl` bridge, 16 `run` + `-c` resume sessions, 6 core tools only) | **`50` files refactored (`+17,078 / -809` LOC, `+273` tests, `794/794` pytest)** · `1,064` steps / `1,249` calls · `5,417.5s` (`5.09s/step`) · **`134.43M` prompt tokens (`131.00M` cached)** | *(Single-harness long-horizon field telemetry)* | **`97.45%` aggregate KV cache hit (`98.78%` peak, `~3.22K` uncached/step) · `0` crashes / lock errors / retries** · [Full breakdown](docs/benchmarks.md) |

---

## Three-Layer Architecture

```text
crates/
  steward-kernel/         Pure causal engine: event/branch model, ignore rules, Myers K-way diff/merge, SHA-256
  steward-kernel-sqlite/  Storage engine: Bonsai keyframe/delta trees, merge_trees topology repair, Zlib CAS blobs
  steward-kernel-bridge/  Long-lived JSONL pipe bridge with optional shared blob storage

steward/                  Zero-dependency Python >= 3.12 microkernel
  tools.py                6 plain-text tools (symbol outline, multi-hunk/multi-file edit, diskless batch grep)
  llm.py                  Chat Completions & Responses SSE client, per-branch cache keys, pinned tool prefixes
  loop.py / worldline.py  Segmented concurrency barrier, Worldline Split-Fold, Diskless Probe-Fold & WAR/RAW bus, CWSP fold
  packs.py / paths.py     Off-Bonsai ReadMount (S1 O_NOFOLLOW), ExecutionPolicy & steward.pack.v1 macro loader
  mcp.py / auth.py        Peripheral MCP Client bus (stdio + Streamable HTTP, fixed mcp_list/mcp_call) & OAuth 2.1 vault
  workflows.py            run_probe, blind_review, solve_with_review, speculative_race (--recon)
  cli.py / acp.py / trace.py  CLI, stdlib arrow-key TUI configurator, interactive REPL, ACP v1 server, HTML trace

agent_runtime/            Deterministic process-group supervisor
  process.py / batch.py   Process-group isolation, cancellation, SIGTERM -> SIGKILL cleanup & BatchRunner
```

---

## Quick Start

### 1. Configure Model Pools

After installing a release, use `steward` on your `PATH`. From a source checkout instead, run `cargo build --release -p steward-kernel-bridge` and use `./bin/steward` in the examples.

```bash
# Configure an API credential pool profile (supports Chat Completions & Responses APIs)
steward config --profile work \
  --base-url https://api.openai.com/v1 \
  --api-key "$STEWARD_API_KEY" \
  --set-default

# Launch the arrow-key TUI to discover /models, infer responses transport & efforts, and select whitelist
steward config --profile work --discover
steward config --show
```

### 2. Core Workflows & ACP Editor Integration

```bash
# Single-turn execution + hard verification receipt lock + zero-history diskless blind review
steward run --cwd /path/to/repo \
  --check "pytest -q" \
  --review \
  "Fix off-by-one pagination boundary bug and add regression test"

# Multi-module engineering: enable Causal Worldline Split-Fold from step 1 (adaptive by default)
steward run --cwd /path/to/repo \
  --split --max-worldlines 4 \
  --check "pytest -q" \
  "Extend core protocol schema and update CLI, ACP server, and test suites in parallel"

# Share diskless recon findings across three isolated candidates
steward race --cwd /path/to/repo \
  --recon -n 3 \
  --check "cargo test --workspace" \
  "Eliminate intermittent channel-close deadlock"

# Mount Off-Bonsai reference docs or a Domain Pack with diskless probes & static validator checks
steward run --cwd /path/to/repo \
  --pack /opt/packs/sta-tcl \
  "Update timing constraints and pass sta-lint"

# Inventory passive bundles (external discovery grants nothing); registrations never copy files
steward skill list --cwd /repo --discover-external --output json  # steward.skills.v1
steward skill add docs /opt/skills/docs --disabled
steward skill enable docs
steward run --cwd /repo --skill docs "Read SKILL.md and check the examples"  # or --no-skills
steward skill disable docs
steward skill remove docs

# Attach external MCP servers (stdio or Streamable HTTP + OAuth 2.1) and control per-run mounting
steward mcp add docs --url https://mcp.example.com/mcp
steward mcp login docs --no-browser
steward mcp list --output json
steward run --cwd /path/to/repo --mcp docs "Check remote schema and update client.py"

# Blind review / live status / diff / causal undo / out-of-band process reap / offline HTML trace
steward review --cwd /path/to/repo
steward status --cwd /path/to/repo
steward diff   --cwd /path/to/repo
steward undo   --cwd /path/to/repo
steward reap   --session <id> --output json
steward trace  --cwd /path/to/repo --html /tmp/steward-trace.html
```

Connect Steward to **Zed**, **`ds-bot`**, or any **Agent Client Protocol (ACP v1)** host over stdio:

```json
{
  "name": "Steward",
  "command": "steward",
  "args": ["acp"]
}
```

> **Remote / cross-platform ACP over SSH (`ssh -T`) & shared-NFS clusters**: Keep `stdout` strictly clean for JSON-RPC frames—disable TTY allocation (`-T`), silence remote login banners/shell rc output (`exec 3>&1; ... >&2; exec steward acp <&0 >&3`), and avoid interactive shell prompts on `stdin`. On network-mounted `$HOME` (NFS/Lustre/GPFS/CIFS), SQLite automatically falls back to `DELETE` journal mode, `STEWARD_BLOB_STORAGE=auto` selects self-contained `inline` session capsules, `STEWARD_STAT_CACHE=auto` disables cross-host `stat_cache` reuse on network workspaces, and `live.json` records `host_id` to prevent cross-host reaping. Set **`STEWARD_STORE_DIR`** to node-local storage (as guided by `steward doctor`) to move hot SQLite/CAS/spill I/O onto local NVMe for full `WAL` concurrency while keeping `config.json` and `auth.json` shared across nodes. Read-only inspection (`status`/`diff`/`trace`/`session/list`) opens `Store(..., read_only=True)` without mutating `live.json` or SQLite state, and `steward gc` delegates all SQLite inspection to the static Rust bridge (0 host Python `sqlite3` imports; RHEL 7 compatible).

### 3. Hard Preemption, Process Fencing & Loopback Causal Headers

- **Crash-surviving process-group reaper (`steward reap`)**: Every `bash` process group and bridge process is durably recorded before execution (`sessions/<root>.live.json`). After a `SIGKILL` or host crash, run `steward reap --session <id> --output json` (`steward.reap.v1`) to sweep orphaned process groups (plus Linux `setsid` escapees via inherited `AGENT_RUNTIME_TOKEN`), verify `fenced: true`, and only then recover `RUNNING` branches to `INCOMPLETE`. Use `--all` to sweep dead orphans while skipping live owners; `--force` and optional three-tree `--undo` require a single target.
- **In-band ACP preemption (`_steward/reap`) & `stdin`-EOF watchdog**: For a live ACP session, call `_steward/reap` to escalate cancellation (`SIGTERM` → `SIGKILL`), fence command children, and optionally roll back authored edits without killing the open store bridge. Closing `steward acp`'s `stdin` pipe triggers bounded shutdown backed by an independent 3.5-second `SIGKILL` watchdog, and cancelling any model request immediately shuts down its underlying HTTP socket.
- **Loopback causal headers**: Local proxy endpoints (`127.0.0.1`, `localhost`, `::1`) automatically receive non-empty `X-Steward-Session`, `X-Steward-Branch`, `X-Steward-Parent-Branch`, and `X-Steward-Role` headers for lease control and KV-cache affinity; external endpoints receive none unless `STEWARD_CAUSAL_HEADERS=1` is explicitly set.

### 4. Offline Test Suite

```bash
cargo test
.venv/bin/python -m pytest -W error -q
```

---

## Documentation

- [Agent / LLM Machine Contract (`llms.txt`)](llms.txt) — High-density zero-drift specification locked by introspection tests for external agents.
- [Interactive Operations Manual (`docs/manual.html`)](docs/manual.html) — 100% offline single-file HTML workbench (instant search, live command builder, concurrency selector, and architecture diagrams).
- [ACP v1 Protocol Contract (`docs/acp-contract.md`)](docs/acp-contract.md) and [integration examples](docs/acp-integration.md) — `_steward/reconfigure` updates mounts, skills, MCP servers and `foldTokens` at trunk safe points (`steward_capabilities_update`) without changing the system prompt or tool definitions. Desk clients can opt in at both initialization and session open to `ask_host` (reverse `_steward/ask_host`) and `steward_milestone` (`steward.milestone.v1`).
- [MCP Client & OAuth 2.1 Contract (`docs/mcp-and-auth-contract.md`)](docs/mcp-and-auth-contract.md) — `stdio` & Streamable HTTP transports, `reap` process fencing, fixed `mcp_list`/`mcp_call` Byte-0 invariance, open OAuth 2.1 vault (`<state_dir>/auth.json`), and model gateway OAuth slot.
- [Domain Pack Contract v1 (`docs/domain-pack-contract.md`)](docs/domain-pack-contract.md) — Four-layer progressive specification for Off-Bonsai read-only mounts, diskless `STEWARD_PROBE`, `llms.txt` routers, `[DOC]` validator pointers, and `pack.json`.
- [Engineering Notes](docs/engineering-notes.md) · [Benchmarks](docs/benchmarks.md) · [Rust Kernel Contract](docs/rust-kernel-contract.md) · [Process Runtime Semantics](docs/runtime.md).

## License

Copyright 2026 herenfor. Licensed under the [Apache License 2.0](LICENSE).
