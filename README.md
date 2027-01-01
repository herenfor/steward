# <img src="docs/assets/steward-mascot.svg" alt="" width="42" height="42" align="absmiddle" /> Steward

**English** | [简体中文](README_zh.md)

> **All Context You Need; All Attention You Need.**
> A minimal **Causal-Snapshot Coding Microkernel** for long-horizon software engineering.
> `v2.14.0` · `Apache-2.0` · `Python >= 3.12 (0 PyPI deps)` · `Rust Bonsai + SQLite` · `ACP v1`

**Steward** exposes **permanently only 6 plain-text tools** (`read`, `edit`, `write`, `glob`, `grep`, `bash`) to the model—no subagent spawning, polling loops, or sprawling orchestration schemas. Underwater, a deterministic **static Rust engine + zero-dependency Python stdlib scheduler** handles Bonsai content-addressed snapshots, Byte-0 KV-cache pinning, `8 KiB` lossless spill logs, Causal Worldline Split-Fold, hysteresis context folding, zero-history blind review, speculative racing, and three-tree causal undo.

---

## Core Design at a Glance

| Pillar | Microkernel Mechanism |
| :--- | :--- |
| **Fixed 6-Tool Surface & Batching** | `read` / `edit` / `write` / `glob` / `grep` / `bash` with parallel read-only batching (`~3` tools/step), `outline=True` symbol skeletons, read deduplication, multi-file atomic patches, and zero-dep multimodal `read`. |
| **Bonsai Snapshots & Safe `undo`** | Immutable Rust snapshot trees per tool batch (`25.5 ms` diskless `grep` across `1,638` files); three-tree `steward undo` (`B, M, P`) reverts only authored edits without touching concurrent editor saves, guarded by external write-ahead causal barriers `S = (T, E)`. |
| **`8 KiB` Lossless Spill Budgets** | `bash` and routed calls reserve `[exit code: N]` strictly inside `8 KiB` (`2K head + 6K tail`) and persist full logs to `spill/*.log` for parallel `grep`/`read`; `Tools.bash_hint` appends separate context advice without mutating receipts. |
| **Causal Concurrency (`Split-Fold` & `race`)** | `STEWARD_SPLIT` forks Byte-0-identical worldlines and collapses via Rust K-way Myers `merge_trees` (zero `<<<<<<<` markers); `steward race --recon -n 3` shares diskless recon before racing `--check`-gated candidates. |
| **Hysteresis Context Folding (`180K / 250K`)** | Folds at natural phase boundaries inside `[180K, 250K)` tokens into a 4-section Markov receipt (`:handoff`, Bonsai delta, deduplicated receipts, SHA-256 `CLAIM`s) while maintaining `append_only_rate = 1.0`. |
| **Zero-History Blind Review (`--review`)** | Forks a diskless, zero-history read-only branch to audit `tree_diff` and verification receipts, automatically spawning a repair pass on `NEEDS_FIX`. |
| **Off-Bonsai Mounts, Packs & Skills** | Read-only `--read-dir`, diskless `STEWARD_PROBE`, declarative Domain Packs (`--pack`), passive `SKILL.md` bundles (`steward skill`), and trunk-only `--write-dir`—zero extra model tools and zero snapshot bloat. |
| **Byte-0 Extensions (MCP / ACP)** | Standard `stdio` & Streamable HTTP MCP + OAuth 2.1 vault pinned to `mcp_list` / `mcp_call`; opt-in `RoutedTools(..., split_writes=True)` for fixed read/write meta-tool separation; zero-network-startup `steward acp` v1 server. |

---

## Install in 30 Seconds (Linux / macOS / WSL2)

Requires **Python 3.12+** and **Bash**—no git checkout, Rust toolchain, or PyPI packages needed ([prebuilt releases](https://github.com/herenfor/steward/releases) target Linux `x86_64`/`aarch64` and macOS `arm64`/`x86_64`; **on Windows, install and run the Linux build inside WSL2**):

```bash
# Option 1: Verified one-liner (checks SHA256SUMS and installs into ~/.local/bin by default)
curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh

# Option 2: Offline release tarball (supports --prefix DIR and --skill antigravity|claude|codex|all)
tar -xzf steward-*.tar.gz && ./steward-*/install.sh

# Option 3: Offline Python wheel (inside an activated venv)
python -m pip install --no-index --no-deps ./steward-*.whl

# Offline health & POSIX capability preflight (never prints API keys)
steward doctor --output json
```

*(From a source checkout instead, build once with `cargo build --release -p steward-kernel-bridge` and use `./bin/steward`; in shared multi-OS checkouts, point `STEWARD_KERNEL_BIN` at the matching bridge binary.)*

---

## Quick Start

### 1. Configure Model Pools & Wire Outer Harnesses

Natively speaks OpenAI `chat` / `responses`, Anthropic `messages` (`/v1/messages`), and Google `gemini` (`:streamGenerateContent`):

```bash
# Interactive wizard: auto-detect local gateways (e.g. Magpie) or official Sign in with ChatGPT, and wire Claude Code, Codex, DSH & Antigravity
steward connect

# Or configure explicitly via CLI (supports --api chat|responses|anthropic|gemini and host/path auto-detection)
steward config --profile work \
  --base-url https://api.openai.com/v1 \
  --api-key "$STEWARD_API_KEY" \
  --set-default

# Launch the stdlib arrow-key TUI to probe models, detect native [responses] / [anthropic] / [gemini] routes & efforts, and curate whitelist
steward config --profile work --discover
steward config --show
```

### 2. Common Workflows

```bash
# Single-task run + hard verification lock + zero-history diskless blind review
steward run --cwd /path/to/repo --check "pytest -q" --review "Fix pagination boundary bug and add regression test"

# Multi-module refactor: enable Causal Worldline Split-Fold from step 1
steward run --cwd /path/to/repo --split --max-worldlines 4 --check "pytest -q" "Extend core schema, CLI, and tests"

# Hard debugging: share diskless recon across 3 isolated racing candidates
steward race --cwd /path/to/repo --recon -n 3 --check "cargo test --workspace" "Eliminate channel-close deadlock"

# Mount a Domain Pack (--pack), passive skill bundle (steward skill), or external MCP server (steward mcp)
steward run --cwd /path/to/repo --pack /opt/packs/sta-tcl "Update timing constraints and pass sta-lint"
steward skill list --cwd /repo --discover-external --output json   # steward.skills.v1
steward skill add docs /opt/skills/docs && steward run --cwd /repo --skill docs "Check examples"  # or --no-skills
steward mcp add docs --url https://mcp.example.com/mcp && steward mcp login docs --no-browser
steward run --cwd /path/to/repo --mcp docs "Inspect remote schema and update client.py"

# Live status / snapshot diff / three-tree undo / crash-safe process reap / offline HTML trace
steward status --cwd /path/to/repo
steward diff   --cwd /path/to/repo
steward undo   --cwd /path/to/repo
steward reap   --session <id> --output json                        # steward.reap.v1
steward trace  --cwd /path/to/repo --html /tmp/steward-trace.html
```

### 3. Editor & Host Integration (`steward acp`)

Connect Steward to **Zed**, **Steward Desk**, **`ds-bot`**, or any **Agent Client Protocol (ACP v1)** client over stdio:

```json
{ "name": "Steward", "command": "steward", "args": ["acp"] }
```

- **Live hot-plug & Desk extensions**: `_steward/reconfigure` updates mounts, skills, MCP servers, and fold watermarks at trunk safe points (`steward_capabilities_update`) with zero Byte-0 drift; Desk hosts can negotiate `ask_host` (reverse `_steward/ask_host`) and `steward_milestone` (`steward.milestone.v1`).
- **Process fencing & preemption**: Sweep post-crash orphaned process groups out-of-band via `steward reap` (`steward.reap.v1`), or preempt a live ACP turn in-band via `_steward/reap` with optional rollback.
- **Remote `ssh -T`, shared NFS & causal headers**: Disable TTY allocation (`ssh -T`) and keep `stdout` clean for JSON-RPC; point `STEWARD_STORE_DIR` at node-local storage on NFS/Lustre clusters for full `WAL` concurrency; loopback proxies automatically receive `X-Steward-Session` affinity headers (opt in externally via `STEWARD_CAUSAL_HEADERS=1`).

### 4. As an Execution Kernel Inside Outer Harnesses (`steward connect` / `steward mcp-serve`)

Run `steward connect` once to wire Steward into **Antigravity (`agy`)**, **Claude Code (`cc`)**, **Codex (`codex`)**, and **DeepSeek Harness (`dsh`)** as a native Plugin / 40-minute stdio MCP bridge + slash commands. Keep your outer chat lean for planning and quick tweaks while offloading multi-module refactors (`steward_run` / `/steward`), speculative bug races (`steward_race` / `/steward-race`), and pre-commit zero-history blind reviews (`steward_review` / `/steward-review`) to Steward's isolated causal DAG. See the **[Multi-Harness Integration & Recommended Usage Guide](docs/harness-integration.md)**.

---

## Empirical Highlights

- **Minimal Runtime Footprint**: Stripped static `musl` Rust bridge **`3.25 MB`** + Python stdlib **`~580 KB`** (`0` third-party runtime deps) · **`20.5 MB`** idle `steward acp` PSS (**`35.3 MB`** across `10` concurrent sessions, `3.53 MB`/session amortized) · `16.9 ms` snapshot init · **`25.5 ms`** diskless `grep` across `1,638` files.

| Empirical Study (All Wins & Counterexamples Preserved) | Key Measured Result | Full Report |
| :--- | :--- | :--- |
| **Kernel `OverlayFS` & `O(1)` Streaming Large Logs (`v2.14.0`)** | **`38.4×`** faster `100k`-file `cat` (`0.62s` vs cited `LayerFS` `23.8s`) & **`5/5`** `MultiLib-C` `C1a`/`C8` ABI safety (vs `.lww` `0/5`); **`0.74 ms`** `60k`-`node_modules` `K=4` fork (**`1,654×`** vs copy); **`2,362×`** faster `120 MiB` deep-log paging (`4.7 ms`, `< 0.45 MB` heap); **`229 MB`** total PSS across `10` sessions (`40` branches). | [OverlayFS & Logstream Study](docs/overlayfs-and-logstream-study.md) |
| **Self-Hosting vs Single-Stream Shell Agent** | Same frontier Responses model: 3 self-hosted runs + 3 blind reviews + 2 repairs (`21` files, **`1,441K`** billing units) cost less than 1 unreviewed `Codex CLI` run (`1,547K`), batching `3.0+` tools/request. | [Benchmarks](docs/benchmarks.md) |
| **Pure-Core OSS Python PR A/B (Issue #5)** | `@Gu995` same-model blind A/B on `pallets/click` & `Textualize/rich` PRs: **`-30.5%`** wall time, **`-51.9%`** input tokens, **`-38.5%`** billing units; `rich` lazy-import targets **`9/9`** (vs baseline `600s` timeout at `2/9`). | [Tool-Output & Harness Study](docs/tool-output-and-harness-study.md) |
| **`8 KiB` + Spill vs `~50 KB` Wire Forensics** | Across `732` local spills, **`91.9%` never needed re-reading** and `20/20` (`100%`) mid-log failures closed via `read`/`grep`; Brotli wire dumps proved a `50 KB` inline budget saved **`0` steps** on `55.9 KB` buried-error logs while inflating localization context **`3.39×`** and peak prompt **`1.96×`**. | [Tool-Output & Harness Study](docs/tool-output-and-harness-study.md) |
| **65nm EDA Loop & 1,064-Step Refactor (Issue #2)** | `6/6` 65nm CMOS signoff in `450.3s` (**`-85.9%`** tokens vs `1,200.8s` free-shell timeout); `1,064`-step pure-core refactor across `50` files on CentOS 7.7 (**`97.45%`** KV cache hit, `0` crashes). | [Benchmarks](docs/benchmarks.md) |
| **`15.4B`-Token Field & v2.8 System Study** | **`41.1K`** prompt tokens/tool (vs `147K–257K` in single-tool harnesses); **`28/28`** audited positive blind-review precision; **`18.3×`** batched diff speedup. | [v2.8.0 Empirical Study](docs/empirical-study-v2.8.md) · [3051c4d Suite](docs/benchmark-cross-harness-3051c4d.md) |

---

## Repository Layout & Offline Tests

```text
crates/
  steward-kernel/         Pure causal engine: event/branch model, ignore rules, Myers K-way diff/merge, SHA-256
  steward-kernel-sqlite/  Storage engine: Bonsai keyframe/delta trees, merge_trees topology repair, Zlib CAS blobs
  steward-kernel-bridge/  Long-lived JSONL pipe bridge process
steward/                  Zero-dependency Python >= 3.12 microkernel (tools / llm / loop / worldline / packs / mcp / auth / workflows / cli / acp)
agent_runtime/            Deterministic process-group supervisor, SIGTERM -> SIGKILL cleanup & concurrency barrier
```

```bash
cargo test
.venv/bin/python -m pytest -W error -q
```

---

## Documentation

- **Quick Reference & Machine Spec**: [Multi-Harness Integration & Usage Guide (`docs/harness-integration.md`)](docs/harness-integration.md) · [Interactive Offline Manual (`docs/manual.html`)](docs/manual.html) · [Zero-Drift Agent Contract (`llms.txt`)](llms.txt) · [Documentation Index (`docs/README.md`)](docs/README.md)
- **Empirical Studies & Benchmarks**: [v2.14.0 Kernel OverlayFS, Streaming Logs & Cross-FS Study](docs/overlayfs-and-logstream-study.md) ([中文](docs/overlayfs-and-logstream-study.zh.md)) · [v2.9.0 Tool-Output Budgets, Spill Retrieval & Cross-Harness Study](docs/tool-output-and-harness-study.md) ([中文](docs/tool-output-and-harness-study.zh.md)) · [v2.8.0 System Empirical Study](docs/empirical-study-v2.8.md) ([中文](docs/empirical-study-v2.8.zh.md)) · [Benchmarks Summary](docs/benchmarks.md) · [9-Arm Cross-Harness Suite](docs/benchmark-cross-harness-3051c4d.md)
- **Architecture & Contracts**: [Engineering Notes](docs/engineering-notes.md) · [ACP v1 Contract](docs/acp-contract.md) ([Host Integration](docs/acp-integration.md)) · [MCP & OAuth 2.1 Contract](docs/mcp-and-auth-contract.md) · [Domain Pack Contract](docs/domain-pack-contract.md) · [Rust Kernel Contract](docs/rust-kernel-contract.md) · [Process Runtime Semantics](docs/runtime.md)

## License

Copyright 2026 herenfor. Licensed under the [Apache License 2.0](LICENSE).
