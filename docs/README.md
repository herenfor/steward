# Steward Documentation Index

Active normative contracts and manuals live at the top level of `docs/` (and are packaged into offline release archives alongside `llms.txt` and `skills/steward/SKILL.md`). Historical benchmark transcripts and early v1/v2 evolution records are categorized into `docs/benchmarks/` and `docs/archive/`.

## 1. Active Manuals & Normative Contracts (`docs/`)

- **[`manual.html`](manual.html)** — 100% offline single-file interactive operations workbench (instant search, CLI command builder, concurrency paradigm selector, and architecture diagrams).
- **[`harness-integration.md`](harness-integration.md)** ([简体中文](harness-integration.zh.md)) — One-command multi-harness onboarding (`steward connect` & `steward mcp-serve`) for Claude Code, OpenAI Codex, DeepSeek Harness, and Google Antigravity, compliant subscription/gateway setup, and recommended outer-agent + Steward division-of-labor patterns.
- **[`acp-contract.md`](acp-contract.md)** — Agent Client Protocol (ACP v1) over stdio, `_steward/reconfigure` Trunk safe-point capability hot-plug (`steward_capabilities_update`), fixed Byte-0 MCP declarations, and negotiated Desk v1 bidirectional extensions (`ask_host` / `_steward/ask_host` + `steward_milestone`).
- **[`acp-integration.md`](acp-integration.md)** — Host integration guide for scoped Off-Bonsai writable roots (`writeDirs`), `externalFilesChanged` reporting, and zero-Byte-0-drift live `foldTokens` window reconfiguration.
- **[`mcp-and-auth-contract.md`](mcp-and-auth-contract.md)** — `stdio` & Streamable HTTP MCP Client transports, `reap` process fencing, Byte-0 `mcp_list` / `mcp_call` meta-tool isolation, and open OAuth 2.1 credential vault (`<state_dir>/auth.json`, `steward.auth.v1`).
- **[`domain-pack-contract.md`](domain-pack-contract.md)** — Off-Bonsai read-only reference mounts (`--read-dir`), declarative Domain Packs (`--pack`, `steward.pack.v1`), passive `SKILL.md` bundles (`steward skill`, `steward.skills.v1`), and diskless `STEWARD_PROBE` branches.
- **[`rust-kernel-contract.md`](rust-kernel-contract.md)** — Rust `steward-kernel-bridge` ABI: content-addressed Bonsai tree snapshots, K-way Myers `merge_trees`, diskless `grep` / `read_bytes`, and zero-PyPI-dependency multimodal perception & CAS blob GC.
- **[`runtime.md`](runtime.md)** — Subprocess execution, session process-group fencing (`steward.reap.v1`), and signal/cancellation semantics.
- **[`engineering-notes.md`](engineering-notes.md)** — Microkernel design philosophy, Byte-0 KV-cache invariants, 4-section CWSP hysteresis folding, and worldline split-fold trade-offs.
- **[`benchmarks.md`](benchmarks.md)** & **[`benchmark-cross-harness-3051c4d.md`](benchmark-cross-harness-3051c4d.md)** — Cross-harness & real-world industrial field benchmarks.
- **[`empirical-study-v2.8.md`](empirical-study-v2.8.md)** ([简体中文](empirical-study-v2.8.zh.md)) — Full v2.8.0 empirical study (15.4B field telemetry, 215 production runs, 32 audited blind reviews, Rust scaling microbenchmarks, and `Serial` vs `--split` A/B).
- **[`tool-output-and-harness-study.md`](tool-output-and-harness-study.md)** ([简体中文](tool-output-and-harness-study.zh.md)) — `v2.9.0` special study on cross-harness tool-output tail distributions (`107,678` tool results across 4 harnesses), RL `| head` / `| tail` conditioning, `201`-session spill-retrieval trajectories, and Issue #5 same-model A/B + Brotli wire-level `8 KiB` vs `~50 KB` log forensics.
- **[`overlayfs-and-logstream-study.md`](overlayfs-and-logstream-study.md)** ([简体中文](overlayfs-and-logstream-study.zh.md)) — `v2.14.0` kernel `OverlayFS` + `O(delta log N)` Bonsai snapshot capture and `O(1)` streaming large-log benchmark study (`tools/bench_overlay.py` & `tools/bench_large_logs.py`), comparing against `Steward Copy` and cited `LayerFS` / `AgentFS` workloads across `100k` files, `MultiLib-C` `C1a`/`C8` ABI safety, warm Cargo builds, `60k`-file `node_modules`, `120 MiB` EDA logs, and multi-session OS PSS memory.

## 2. Historical Subdirectories

- **[`benchmarks/`](benchmarks/)** — Detailed early v1/v2 raw benchmark transcripts (`ER-0252`, `selis#23`, and `v2-verify-results.md`).
- **[`archive/`](archive/README.md)** — Historical Stage 1–6.3 design & implementation notes preserved for engineering provenance.
