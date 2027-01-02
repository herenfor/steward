# <img src="docs/assets/steward-mascot.svg" alt="" width="40" height="40" align="absmiddle" /> Steward

**English** | [简体中文](README_zh.md)

> **All Context You Need; All Attention You Need.**
> A minimal **Causal-Snapshot Execution Microkernel** for long-horizon coding, large-log forensics, and multimodal iteration.
> `v2.16.0` · `Apache-2.0` · `Python >= 3.12 (0 PyPI deps)` · `Rust Bonsai + SQLite` · `ACP v1`

**Steward** permanently exposes **only 6 plain-text tools** (`read`, `edit`, `write`, `glob`, `grep`, `bash`) to the model. Underwater, a deterministic **static Rust engine + zero-dependency Python stdlib runtime** handles Bonsai snapshots, Byte-0 KV-cache pinning, lossless spill logs, multimodal vision hysteresis, worldline merging, blind review, and concurrent-save-safe rollback.

---

## 1. Install & Quick Start

Targets **Linux `x86_64`/`aarch64`**, **macOS `arm64`/`x86_64`**, and **WSL2** (requires only Python 3.12+ and Bash; zero PyPI dependencies):

```bash
# Verified one-liner (checks SHA256SUMS into ~/.local/bin; tarballs & wheels on GitHub Releases)
curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh
steward doctor --output json
```

*(From a source checkout, run `cargo build --release -p steward-kernel-bridge` once and invoke `./bin/steward`.)*

### Option A: Mount Inside Existing Agent CLIs (Recommended)

Wire Steward into **Claude Code**, **Codex**, **DSH**, and **Antigravity** as a context-isolated execution kernel in one command (see [Multi-Harness Guide](docs/harness-integration.md)):

```bash
steward connect
```

### Option B: Standalone CLI

Natively speaks OpenAI `chat`/`responses`, Anthropic `messages`, and Google `gemini`:

```bash
# 1. Configure model endpoint (or run `steward config --profile work --discover` to pick interactively)
steward config --profile work --base-url https://api.openai.com/v1 --api-key "$STEWARD_API_KEY" --set-default

# 2. Verified run + zero-history diskless blind review
steward run --cwd /path/to/repo --check "pytest -q" --review "Fix pagination boundary bug and add test"

# 3. Heavy multi-module refactor (on-demand worldlines) or speculative bug racing
steward run  --cwd /path/to/repo --split --check "cargo test" "Refactor protocol and storage modules"
steward race --cwd /path/to/repo --recon -n 3 --check "cargo test" "Eliminate channel-close deadlock"

# 4. Inspect snapshot diff or revert authored edits without clobbering concurrent editor saves
steward diff --cwd /path/to/repo
steward undo --cwd /path/to/repo
```

### Option C: Editor ACP v1 Server

Point any Agent Client Protocol v1 host (such as Zed) at `{ "command": "steward", "args": ["acp"] }` (details in [ACP v1 Contract](docs/acp-contract.md)).

---

## 2. Core Architecture

- **Clean Context & Byte-0 Cache Stability**: Permanent 6-tool surface (`mcp_list`/`mcp_call` fold external integrations with zero Byte-0 drift); outputs above `8 KiB` spill losslessly to `spill/*.log`; native `read(..., crop=...)` and `8 -> 4` batch image hysteresis bound multimodal prompts; `180K / 250K` causal folding strips dead-end branches.
- **Kernel `OverlayFS` & Concurrent-Save-Safe `undo`**: Content-addressed Rust Bonsai trees (`25.5 ms` diskless `grep` across `1,638` files); three-tree `steward undo` reverts only authored edits without touching concurrent editor saves.
- **On-Demand Causal Concurrency & Blind Review**: Heavy multi-subsystem or slow-build tasks can enable `--split` worldlines (collapsed via Rust K-way Myers `merge_trees`) or `steward race`; `--review` forks a zero-history read-only branch to audit diffs before completion.
- **Off-Bonsai Domain Packs & Deliverables**: `--read-dir`, `--pack`, and `steward skill` mount external references and tools read-only; `STEWARD_ARTIFACT_DIR` isolates binary deliverables (`.glb`, `.png`, `.gif`) outside git and snapshot storage.

---

## 3. Benchmarks Summary (Full Archive in [`docs/benchmarks/`](docs/benchmarks/README.md))

Stripped static `musl` bridge **`3.25 MB`** · **`20.5 MB` PSS** idle `steward acp` (`35.3 MB` across `10` sessions) · `0` third-party runtime dependencies.

| Benchmark Study (Newest First, Wins & Counterexamples Included) | Headline Result | Report |
| :--- | :--- | :--- |
| **`v2.16` · 800K Multimodal 3D Modeling & 33MB Sim-Log** | Same `deepseek-flash` vs headless `DSH`: matched 100-pt dual-blind quality (`97.4` vs `97.6`), **`2.7×` smaller** Round-3 visual context (`129K` vs `348K`), **`3.3×` lower** peak RAM (**`132 MiB`** vs `440 MiB` PSS), and `0` workspace binary pollution. | [3D & Sim-Log Study](docs/benchmarks/multimodal-3d-and-simlog-study.md) |
| **`v2.14` · Kernel `OverlayFS` & `120 MiB` Streaming Logs** | **`38.4×`** faster `100k`-file reads (`0.62s` vs `LayerFS` `23.8s`); **`0.74 ms`** `60k`-`node_modules` 4-way fork; **`4.7 ms`** `120 MiB` deep-log paging (`< 0.45 MB` heap delta). | [OverlayFS & Logstream](docs/benchmarks/overlayfs-and-logstream-study.md) |
| **`v2.9` · OSS Python PR A/B & `8 KiB` Spill Forensics** | `click` / `rich` blind same-model A/B: **`-30.5%`** wall time, **`-38.5%`** billing; **`91.9%`** of `732` spills needed no re-read while `50 KB` inline budgets inflated context **`3.39×`**. | [Tool-Output & Harness](docs/benchmarks/tool-output-and-harness-study.md) |
| **`v2.8` · `15.4B`-Token Field Telemetry & Blind Review** | **`41.1K`** prompt tokens/tool (vs `147K–257K` in single-tool loops); **`28/28`** audited positive blind-review precision. | [v2.8 Empirical Study](docs/benchmarks/empirical-study-v2.8.md) |
| **65nm Industrial EDA Signoff & 1,064-Step Refactor** | `6/6` 65nm CMOS signoff (**`-85.9%`** tokens vs free-shell timeout); `1,064`-step refactor across `50` files on CentOS 7.7 (**`97.45%`** KV-cache hit, `0` crashes). | [Benchmarks Overview](docs/benchmarks/benchmarks.md) |

---

## 4. Documentation & Repository Layout

- **Guides & Protocol Specs ([`docs/`](docs/README.md))**: [Multi-Harness Guide](docs/harness-integration.md) · [Interactive Offline Manual](docs/manual.html) · [Engineering Notes](docs/engineering-notes.md) · [Domain Pack Contract](docs/domain-pack-contract.md) · [ACP v1 Contract](docs/acp-contract.md) · [MCP & Auth Contract](docs/mcp-and-auth-contract.md) · [Rust Kernel Contract](docs/rust-kernel-contract.md) · [Runtime Semantics](docs/runtime.md) · [Agent Contract (`llms.txt`)](llms.txt)
- **Empirical Studies & Benchmarks ([`docs/benchmarks/`](docs/benchmarks/README.md))**: All cross-harness benchmarks, filesystem/memory studies, and raw transcripts live under [`docs/benchmarks/`](docs/benchmarks/README.md).

```text
crates/         Static Rust kernel (causal DAG, Myers K-way merge, Bonsai trees, SQLite ledger & JSONL bridge)
steward/        Zero-dependency Python >= 3.12 scheduler (tools / loop / context / worldline / packs / mcp / acp / cli)
agent_runtime/  Deterministic process-group supervisor, reaper fencing & concurrency barrier
```

## License

Copyright 2026 herenfor. Licensed under the [Apache License 2.0](LICENSE).
