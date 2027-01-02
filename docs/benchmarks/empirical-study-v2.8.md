# Steward: Design and Empirical Study of a Causal-Snapshot Coding Microkernel

**English** | [简体中文](empirical-study-v2.8.zh.md) · Web edition: [herenfor.dev/en/notes/steward-empirical-study](https://herenfor.dev/en/notes/steward-empirical-study/)

Two earlier notes (in Chinese) introduced [why I built a coding microkernel](https://herenfor.dev/notes/steward-why-kernel/) and an early [cross-model, cross-harness controlled experiment](https://herenfor.dev/notes/steward-all-context-you-need/). This third note documents the system architecture and empirical telemetry of the open-source repository [herenfor/steward](https://github.com/herenfor/steward) (Apache-2.0; evaluation baseline `v2.8.0` + `phase25`, commit `660d14d`; all historical comparisons explicitly record their corresponding versions) as of `2026-12-18`.

> **Public Scope Note:** This report covers only the open-source **Steward** microkernel and public repositories/samples. Private project identifiers, gateway hostnames, account IDs, and local user paths are omitted or anonymized.

> **Abstract:** Long-horizon coding agents often hit practical ceilings not solely because of raw model reasoning limits, but because harnesses crowd state management, sub-agent polling, compaction summaries, and large tool catalogs into the prompt—inflating per-step token replay, disturbing prompt caches, and blurring rollback boundaries around irreversible actions. **Steward** follows a minimalist layering principle: it fixes its core `TOOL_NAMES` surface at **6 plain-text tools** (`read`, `edit`, `write`, `glob`, `grep`, `bash`; external MCP servers and optional in-process hot tools attach through controlled boundaries), treats **Byte-0 prefix immutability** as a microkernel invariant, and pushes content-addressed snapshot trees (Bonsai), three-tree concurrent-save-safe rollback (`B, M, P`), write-ahead external-effect barriers (`S = (T, E)`), causal worldline `Split-Fold`, snapshot-only probes (`STEWARD_PROBE`), speculative racing (`race --recon`), and zero-author-history blind review (`blind_review`) into a deterministic layer beneath the tools.
>
> We evaluate design gains, system overhead, and boundaries across five clearly separated sources of evidence: (1) uncontrolled field telemetry totaling `~15.4B` input tokens across four harnesses; (2) `215` Steward production runs and `193` session databases (plus a separate-window gateway channel sensitivity observation); (3) commit-verified audits of `32` blind-review branches on public repositories; (4) offline Rust bridge scaling microbenchmarks; and (5) version-tagged historical controlled A/B runs, independent community replications, and a new single-pair (`n=1`) `Serial` vs `--split` comparison on `v2.8.0`. Incomplete runs, losses, and cost-inversion cases are reported alongside wins to define where the design helps and where it does not.

---

## 1. Motivation: What "98% Prompt Cache Hit Rate" Leaves Out

Under modern LLM pricing, prompt caching sharply reduces the marginal cost of long sessions. Focusing on the cache hit percentage alone, however, misses two other variables: **how many tokens are replayed on every request** and **how much tool work each model round-trip actually completes**.

### Terminology and Measurement Definitions

| Term | Definition in this report |
| :--- | :--- |
| `prompt` / input | Total input tokens submitted in a single model request (cached + uncached) |
| `step` | One iteration of the agent execution loop; a single step may batch multiple tool calls |
| `call / request` | One API request sent to a model endpoint (including retries or closing turns; not identical to `step`) |
| `tool_calls` | Total tool invocations executed; `tools/step = tool_calls / steps`, `tools/req = tool_calls / requests` |
| Cache read hit rate | Token-weighted ratio: `cached_tokens / prompt_tokens`; `pp` denotes percentage-point difference |
| `append_only_rate` | Fraction of checks where the request prefix remained strictly append-only (no history rewrite) |
| `MB` / `MiB` | Decimal (`10^6 B`) vs binary (`2^20 B`); archived figures without raw recomputation keep their original units |

To examine how these dynamics behave in daily engineering work, we aggregated long-running uncontrolled field logs from one developer's machine across **four coding agent harnesses** totaling **`~15.40B` input tokens**. Long conversations were split at each harness's compaction boundaries into **compaction-free segments**, globally deduplicated, and bucketed by segment length. For instance, local log parsing showed `7,003` Claude Code `message.id` records replayed across compaction boundaries (`36,490` per-file unique calls vs `22,476` true globally unique calls).

> **Methodology Note:** The table below is **uncontrolled observational field telemetry**. Task mixes, model families, run dates, and session lengths differ across harnesses; it **cannot** support controlled A/B head-to-head claims (see Section 6 for controlled comparisons). Its purpose is to characterize real-world context growth and tool-call density.

![Median prompt size and cache hit rate by compaction-free segment length](../assets/empirical-study-v2.8/chart-1-harness-stratified.svg)

| Segment Length | Harness | Segments | Total Calls / Mean | Median Prompt | p95 Prompt | Cache Read Hit | Cache Write | `(Uncached + Write) / Call` |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`1–30` calls** | Claude Code | `9` | `134` / `14.9` | `70.9K` | `188.2K` | `94.74%` | `5.26%` | `4,669` |
| | DeepSeek Harness | `50` | `459` / `9.2` | `20.0K` | `128.9K` | `93.51%` | `0%` | `2,383` |
| | Steward *(main)* | `83` | `1,180` / `14.2` | `67.2K` | `170.7K` | `80.87%` | `0%` | `14,165` |
| **`31–120` calls** | Claude Code | `42` | `3,479` / `82.8` | `141.4K` | `253.4K` | `97.43%` | `2.56%` | `3,784` |
| | DeepSeek Harness | `61` | `4,507` / `73.9` | `105.2K` | `304.2K` | `98.34%` | `0%` | `2,037` |
| | Codex CLI | `1` | `51` / `51.0` | `108.7K` | `140.0K` | `97.95%` | `0%` | `2,074` |
| | Steward *(main)* | `68` | `3,523` / `51.8` | `123.5K` | `238.6K` | `91.72%` | `0%` | `10,610` |
| **`121–300` calls** | Claude Code | `62` | `12,657` / `204.1` | `230.8K` | `471.4K` | `98.74%` | `1.25%` | `3,066` |
| | DeepSeek Harness | `77` | `15,321` / `199.0` | `195.1K` | `424.1K` | `98.67%` | `0%` | `2,723` |
| | Codex CLI | `2` | `323` / `161.5` | `156.0K` | `235.9K` | `96.84%` | `0%` | `4,887` |
| | Steward *(main)* | `5` | `833` / `166.6` | **`147.2K`** | **`248.6K`** | **`97.04%`** | `0%` | `4,259` |
| **`301+` calls** | Claude Code | `18` | `6,206` / `344.8` | `322.6K` | `606.8K` | `99.33%` | `0.67%` | `2,220` |
| | DeepSeek Harness | `32` | `18,007` / `562.7` | `263.9K` | `628.2K` | `99.46%` | `0%` | `1,538` |

*(Full-period totals: Claude Code `26` logs, `5.66B` input, `270` compactions, `0.98` tools/call, `66.23M` explicit cache writes; DeepSeek Harness `181` sessions, `8.88B` input, `42` compactions; Codex CLI `1` long rollout, `54.8M` input, `0.99` tools/call; Steward `215` runs, `799.33M` input, `2.93` tools/step [`2.94` tools/req across `6,621` requests; `3.14` median tools/step on `steps >= 5`].)*

Three practical patterns emerge from these field logs:
1. **Single-tool loops multiply context replay:** In this sample, Claude Code and Codex CLI averaged `0.98–0.99` tools per API call, replaying `145K–323K` tokens of context for nearly every individual action. Measured as full-period `input tokens / tool calls`, Claude Code reached `257.2K` and Codex CLI reached `147.4K`, whereas Steward's read-only batching lowered the ratio to `41.1K`.
2. **Short-segment cold starts and explicit cache-write taxes matter:** In `1–30` call segments, Claude Code's explicit `cache_write` share reached `5.26%` (`1.17%` / `66.23M` overall). Under pricing tiers with explicit cache-write surcharges, unstable prefixes pay both cache misses and write overhead.
3. **Counter-observation — Steward has higher `(uncached + write) / call` in shorter segments:** In `1–30` and `31–120` call segments, Steward averaged `14,165` and `10,610`, higher than Claude Code and DSH. Plausible confounders include roughly `3` batched tool outputs entering context per request, different model mixes, and upstream cache volatility on part of `gpt-6.3-astra` traffic during the window (Section 4.2). Because this dataset is uncontrolled and unfactored, we do not attribute the difference to a single cause. In the matched `121–300` call bucket, Steward (`n=5` segments) reached **`97.04%`** cache read hit with a median prompt **`36%`** below Claude Code and **`25%`** below DSH.

---

## 2. Architecture: Moving State, Snapshots, and Prefix Invariants Below the Tool Boundary

Many coding agent frameworks keep expanding top-level `tools=[...]` with orchestration verbs (sub-agent dispatch, polling, status checks, or dozens of dynamic MCP schemas). Steward separates the system into three layers instead:

![Steward three-layer microkernel architecture](../assets/empirical-study-v2.8/chart-0-architecture.svg)

### 1. Fixed Core Tool ABI and Byte-0 Prefix Invariance
- **Fixed core `TOOL_NAMES`:** `read`, `edit`, `write`, `glob`, `grep`, `bash`. The runtime supports single-turn concurrent batching of read-only tools (`steps >= 5` subset: median `3.14` tools/step, mean `3.50`, p90 `5.71`), symbol outlines via `read(outline=True)`, duplicate-read deduplication (`[Unchanged in context]`), cross-file atomic patches, and zero-PyPI-dependency multimodal `read`.
- **Controlled extension boundary:** What stays fixed is core `TOOL_NAMES`, not the entire exposed tool table in every mode. External MCP servers (`stdio` and Streamable HTTP + OAuth 2.1 vault) fold behind two byte-constant meta-tools (`mcp_list` / `mcp_call`); in-process Python embedders can expose configured `hot` domain tools plus `<prefix>_help` / `<prefix>_call` via `RoutedTools`; static reference manuals and Unix validators live in declarative `Domain Pack (steward.pack.v1)` bundles.
- **Byte-0 immutable framing:** System prompts and pinned tool definitions stay fixed across steps, folds, `:handoff` side-calls (reusing pinned tool definitions with `tool_choice: "none"` when toolless), and blind-review closing turns to keep prefixes cache-friendly.

### 2. Bonsai Causal Snapshot Trees and Off-Bonsai Isolation
- **Incremental content-addressed snapshots:** Every tool batch records an immutable snapshot tree (`32`-step keyframes + incremental trees, nanosecond Racy-Git `stat` cache, and a **`2 MiB`** inline Zlib content-addressed blob pool).
- **Scan-time budget rejection:** During directory scanning, `capture()` invokes `budget.include(...)` per entry and aborts if non-ignored files exceed `50,000`, inline bytes exceed `1 GiB`, or total bytes exceed `16 GiB`. Ignore rules skip untracked heavy build directories while preserving config files already tracked by the baseline tree (such as `.cargo/config.toml`).
- **Single-pass bounded `diff_batch`:** Generates byte-bounded multi-file patches (`entries`) in a single tree load to cut RPC overhead during status polling and host integration.
- **Snapshot-only views without physical worktrees:** `fork(carry_history=False, workspace=None)` avoids materializing a separate physical workspace while still sharing session DB, evidence bundle, and spill paths. On the Rust side, `grep_candidates` decompresses unique blobs in parallel and pre-filters by required literals.

### 3. Three-Tree Separation (`B, M, P`) and External Causal Axis `S = (T, E)`
- **Three-tree `undo`:** Steward tracks the split baseline tree `B`, deterministic merged tree `M`, and live physical workspace `P`. Across both `worldline` collapses and `race` winner publications, `steward undo` inverts only authored deltas `M -> B`, designed to avoid overwriting unrelated concurrent edits saved in the user's editor.
- **Write-ahead intents and `receipt_floor`:** Before irreversible external effects (MCP calls or `full-access` out-of-workspace writes), the kernel persists a `steward.effect.intent` record and advances the `(tree_id, effect_id)` causal barrier. By default `undo` refuses silent partial rollbacks; only an explicit `--workspace-only` restores workspace files while recording a residual barrier so pre-undo `PASS` receipts cannot resurrect.

### 4. Four Built-in Concurrency and Cognitive Primitives
1. **Dual-watermark hysteretic folding (default `180K / 250K`):** Under default settings, folding is disabled below `180K`, allowed only at natural phase boundaries in `[180K, 250K)`, and triggered deterministically at `250K`. When `fold_tokens` is explicitly set, `steward/llm.py:1553-1566` first subtracts an output reserve `max(max_tokens, 24,000)` and applies `4/5` and `18/25` ratios. Folding emits a four-section causal receipt: `:handoff` semantic handoff, Bonsai workspace delta/outline index, deduplicated command receipts, and Blob SHA-256 anchored `CLAIM` records.
2. **Causal worldline split and collapse (`STEWARD_SPLIT`, `depth <= 1`):** For multi-module work, Trunk lands shared contracts first, then forks `2..K` parallel worldlines sharing a Byte-0 prefix with independent `prompt_cache_key` values. A debounced two-slot WAR/RAW bus notifies siblings of shared-file divergence; on collapse, Rust `merge_trees` runs K-way Myers closed-interval connected-component line merging and prefix-free topological repair without writing `<<<<<<<` markers to disk. Incomplete slices default to `WITHHELD` rather than polluting Trunk.
3. **Snapshot-only reference probing (`STEWARD_PROBE`):** Forks read-only branches on `workspace=None` to inspect large external manuals (`--read-dir` / `--pack`), collapsing only bounded contract cards (`<= 3 KB` per slice, `<= 12 KB` total, with `canon#Lstart-Lend` line citations) back to Trunk.
4. **Speculative racing (`race --recon`) and zero-author-history blind review (`blind_review`):** `race` supports a default `6`-step shared snapshot recon before racing isolated candidates and publishing only the first candidate passing all `--check` gates. `blind_review` runs with `workspace=None` and `carry_history=False` over a canonical evidence bundle (workspace snapshot, mounts, diff, verification receipts, and external-effect summary), automatically forking a bounded repair pass on `NEEDS_FIX`.

---

## 3. Systems Footprint and Offline Scaling Microbenchmarks

### 1. Static Footprint and Baseline Latency (Archived Measurements)
The figures below come from archived measurements in the public repository `README_zh.md` (Linux `smaps_rollup` on `SeLis`, `1,638` files; raw sampling scripts were not re-run during this audit):
- **Binary size and dependencies:** Stripped static `musl` Rust `steward-kernel-bridge` is **`3.25 MB`**; stdlib Python layer is **`~580 KB`**, with zero PyPI or NPM runtime dependencies.
- **Physical memory (PSS):** Idle `steward acp` uses **`20.5 MB`**; a single active session uses **`24.8 MB`**; **`10` concurrent sessions total `35.3 MB`** (`3.53 MB/session` amortized).
- **Core latencies:** ACP cold-start handshake **`80.6 ms`**; `session/new` snapshot setup **`16.9 ms`**; snapshot `grep` across `1,638` files **`25.5 ms`** (`3` JSONL RPCs instead of `1,639` per-file RPCs).

### 2. Rust Kernel Bridge Scaling Curve (Offline Benchmark)
Measured directly against the production static bridge on synthetic multi-package repositories (`50` files/package, `1.6–2.0 KB`/file; `session DB` divided by `1024^2`, in **`MiB`**):

![Rust Bonsai kernel bridge scaling microbenchmarks](../assets/empirical-study-v2.8/chart-3-rust-scaling.svg)

| Repo Size | Cold `capture` (ms) | Warm No-Op `capture` (ms) | Warm 20-File `capture` (ms) | 3-Slice `merge_trees` (ms) | **`diff_batch` 20f (ms)** | Sequential `file_diff` ×20 (ms) | **Speedup** | Snapshot `grep` (ms / RPCs) | Session DB (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `100` | `4.41` | `2.49` | `2.25` | `0.81` | **`0.75`** | `7.54` | **`10.05×`** | `1.93` / `2` | `< 0.01` |
| `1,000` | `16.60` | `14.74` | `15.33` | `5.82` | **`3.48`** | `47.25` | **`13.60×`** | `5.92` / `2` | `2.63` |
| `5,000` | `81.43` | `73.89` | `74.84` | `28.91` | **`12.66`** | `230.02` | **`18.17×`** | `55.59` / `6` | `12.33` |
| `10,000` | `169.03` | `155.47` | `157.79` | `61.15` | **`25.67`** | `469.79` | **`18.30×`** | `181.70` / `11` | `24.50` |
| **`50,001`** | **Rejected during scan: `48.27 ms`†** | — | — | — | — | — | — | — | — |

> **Benchmark Erratum and Integrity Verification:** The initial benchmark script checked keys `patches`/`diffs` on `diff_batch` output (recording `0`), whereas `steward-kernel-bridge` returns `entries`. A follow-up verification querying `entries` confirmed **`entries = 20` and `truncated = false`** across all four scales (`0.59 / 2.94 / 12.36 / 25.62 ms` vs `9.60 / 47.47 / 225.95 / 452.49 ms`; **`16.12×–18.28×`** speedup). †The original `50,001`-file rejection run did not measure DB writes; a re-test rejected while scanning `d000/f0.txt` in **`49.55 ms`** with **`0` row diffs across all SQLite tables** (only a `4 KiB` empty DB header page initialized on connection open).

### 3. Production Bonsai Deduplication and Compression
Across `193` real session databases (`324.5 MB` total, `314` branches, `8,215` nodes, `2,062` snapshot trees, `4,276` command receipts), deduplication across all `2,062` trees stored only **`11,874` unique blobs**: **`448.5 MiB`** raw compressed via Zlib to **`267.8 MiB`** (**`0.597`** ratio; `8,353` blobs compressed).

---

## 4. Prefix Cache Performance, Upstream Channel Sensitivity, and Fold Dynamics (`215` Runs)

### 1. Overall Telemetry and Complete Model Breakdown (`2026-12-03` – `12-18`)
Across the frozen snapshot of `215` real project runs (`COMPLETE` `174`, `FAILED` `26`, `INCOMPLETE` `15`; `6,635` steps, `19,472` tool calls, `799.33M` input tokens, `6.78M` output tokens), token-weighted cache read hit rate was **`90.62%`**. Across the `190` runs with valid append-only check records, `append_only_rate` averaged **`0.9898`** with a median of **`1.0000`**, and **`152 / 190` (`80.0%`) achieved an exact `1.0`**. Logged errors (`29` total) were dominated by transient network/gateway failures (`HTTP 503`: `12`, stream stall/interrupt: `5`, `TLS EOF`: `4`), with only `1` `kernel bridge closed` event.

| Model (routing prefix stripped, native API calls) | Runs / Complete | Steps | Total Input | Weighted Cache Hit | Mean `append_only` |
| :--- | :---: | ---: | ---: | ---: | ---: |
| `gpt-6.3-astra` *(auto routed)* | `83` / `70` | `3,250` | `366.85M` | `86.63%` | `0.9866` |
| `gpt-6.3-astra` *(codex direct)* | `1` / `1` | `27` | `2.34M` | `95.36%` | `1.0000` |
| `gpt-6.2-astra` | `67` / `58` | `1,219` | `131.40M` | `91.93%` | `0.9982` |
| `gpt-6.2-sol` | `40` / `30` | `1,185` | `166.19M` | `92.84%` | `0.9917` |
| `deepseek-flash` *(1017)* | `15` / `8` | `843` | `129.56M` | **`97.68%`** | `0.9691` |
| `deepseek-flash` *(auto gateway short tests)* | `7` / `7` | `111` | `2.97M` | `89.37%` | `0.9930` |
| `deepseek-max` *(failed before step 1)* | `2` / `0` | `0` | `0` | — | — |
| **Total** | **`215` / `174`** | **`6,635`** | **`799.33M`** | **`90.62%`** | **`0.9898`** *(n=190)* |

### 2. Upstream Channel Sensitivity Observation (Separate Gateway Window)
To separate client-side prefix stability from upstream caching infrastructure, we inspected an anonymized local gateway routing ledger (`2026-12-12` – `12-19` UTC+8; `3,515` `gpt-6.3-astra` requests, `386.96M` input tokens).

> **Window-Alignment Limitation:** This gateway ledger extends through `12-19` (`386.96M` input), whereas the frozen `runs.jsonl` snapshot stops on `12-18` (`83` `auto/gpt-6.3-astra` runs, `366.85M` input). Because individual requests have not been joined 1:1 across both logs, the table below is reported as a **separate-window upstream sensitivity observation** rather than an exact causal decomposition of the `86.63%` figure above.

![Paired same-branch fold curves and upstream channel cache attribution](../assets/empirical-study-v2.8/chart-2-folds-and-channels.svg)

| Upstream Channel (anonymized) | Requests (`ok`) | `502` Rate | Total Input | Overall Hit | Same-Channel Cont. Hit *(≥10K non-fold)* | Median Hit | Zero-Cache Drops | Median TTFT |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **Channel A** (healthy primary) | `1,479` (`1,448`) | **`0.27%`** | `150.19M` | **`95.21%`** | **`96.08%`** (`n=1,350`) | **`97.84%`** | **`0.22%`** (`3`) | **`7.9 s`** |
| **Channel B** (healthy secondary) | `675` (`614`) | `5.33%` | `75.98M` | `86.27%` | `89.34%` (`n=558`) | **`96.23%`** | `8.24%` (`46`) | `12.7 s` |
| **Channel C** (degraded) | `1,361` (`1,283`) | `4.70%` | `160.79M` | **`78.54%`** | **`80.20%`** (`n=1,161`) | **`81.99%`** | `4.39%` (`51`) | `11.8 s` |
| **Reconciled A + B Sum†** | `2,154` (`2,062`) | — | `226.17M` | **`92.21%`** | **`93.86%`** (`n=1,908`) | — | — | — |

*(†The A+B row sums the reported A and B rows directly: `ok = 1,448 + 614 = 2,062`, `input = 150.19M + 75.98M = 226.17M`, `cached = 143.00M + 65.55M = 208.55M`, weighted hit `208.55 / 226.17 = 92.21%`. An archived summary JSON recorded `all_ok_n = 2,063` and `226.30M`—a `1`-request / `0.13M` discrepancy pending raw request-level re-join.)*

Within this gateway ledger:
- Degraded Channel C handled `41.5%` of input volume (`160.79 / 386.96`) while generating **`66.2%`** of all uncached tokens (`34.50 / 52.12M`).
- Across **`40` non-fold cross-channel switches (`≥10K` prompt)** inside active sessions, cache read hit plunged to **`13.04%`** (`33/40` hit zero), underscoring how strongly sticky session routing affects prompt-cache economics.
- Combined across healthy channels A+B, weighted hit was **`92.21%`** (`93.86%` on same-channel continuations); on Channel A alone it reached **`95.21%`** (`96.08%` continuations, `97.84%` median), close to `deepseek-flash` (1017) at **`97.68%`**.

### 3. Same-Branch Paired Fold Dynamics (`18` Aligned Folds)
Matching `folds` events strictly to per-request `usage/*.jsonl` on the exact same `branch_id` (reducing selection bias where longer sessions naturally carry higher cache rates):
- **Immediate context compression:** Last pre-fold step `204K–388K` (`pre-5` mean median `236.4K`) dropped to `3.9K–51.7K` on `post+1` (median `16.2K`), a **median reduction of `94.40%` (range `86.0%–98.3%`)**.
- **Cold-start recovery trajectory:** Median cache hit moved from **`96.72%`** (`pre-5`) → **`8.53%`** (`post+1`) → **`71.77%`** (`post+1..5` median) → **`82.07%`** (`post+2..6` warm median, peaking at `93.23%`), with median new uncached input of `10.1K`/step (close to `9.1K`/step pre-fold).
- **SHA-256 `CLAIM` staleness checks:** Out of `34` SHA-256 anchored claims, **`15` (`44.1%`)** fired stale warnings after subsequent external file edits.

---

## 5. Quality Assurance and Worldline Admission Evidence

### 1. Commit-Verified Audit of `32` Public Blind-Review Branches
`REVIEW_SYSTEM_PROMPT` explicitly instructs: *"Default to APPROVED. Reserve NEEDS_FIX for confirmed functional bugs... Do not block on nitpicks."* Walking only `nodes.parent` on blind-review branches across `193` session DBs (excluding private repos and filtering code-literal noise, `NoiseHits = 0`) yielded **`32` public branches** (`SeLis` + `Steward`): **`28` `NEEDS_FIX` / `4` `APPROVED`** (an **`87.5%`** `NEEDS_FIX` flag rate).

Auditing all `28` flagged branches against actual git commits and source code in `herenfor/selis` and `herenfor/steward`:
- **Audited positive precision: `28 / 28`** confirmed genuine bugs, regressions, security issues, or contract mismatches (`[FP] = 0`, `[STYLE] = 0`).
- **`27 / 28` (`96.4%`)** are directly corroborated by landed commits or current source; the single remaining item (`#24`) reflects a contract nuance where `steward/acp.py:598-599` clears `targets = ()` when `noSkills: true` and `skills` is omitted instead of returning `-32602`.

| Intercepted Defect Category | Verified Public Examples (with Commit / Code Anchors) |
| :--- | :--- |
| **Concurrency / lifecycle races** | `SeLis` `directory_import_scan` registers jobs after page close leaking `busy` guard (`b0046b9`); CRDT collision recovery depended on merge order (`4e02cc6`); `Steward` diagnostic receipt bound to initial snapshot (`d2978a5`) |
| **Security / symlink TOCTOU** | `SeLis` second `canonicalize` unchecked against approved root (`94bb462`); SVG `<a xlink:href>` bypassed click handler (`cd8aa8c`); Android key rotation rejected legacy `signatures` (`b9573c6`); `Steward` `_steward/reconfigure` re-resolved symlinks when `writeDirs` omitted (`bound_write_roots`) |
| **Data loss / rollback safety** | `SeLis` `cache_repair.rs` skipped checks and deleted backups when `PRAGMA user_version` failed; `move_book` moved files before SQLite commit without a recovery journal (`source_files.rs`) |
| **UI / accessibility / contracts** | `SeLis` IME and button keystrokes bled into page-turner (`c81a46c`); 360px 150% zoom clipped search bar (`1e80c2d`); `Steward` single-open violation (`config.py:133-134`); snapshot recapture dropped tracked `.cargo/config.toml` (`660d14d`) |

> **Scope Caveat:** `28/28` measures manual audit precision on **selected positive (`NEEDS_FIX`) branches only**; it **cannot** estimate recall. Static snapshot-only review cannot run dynamic tests and never replaces `--check` verification gates (see the `ER-0252` failure in Section 6).

### 2. Causal Worldline Split (`Split-Fold`) Admission Distribution
Across `193` session DBs, we observed **`10` split launches (`K=2`×6, `K=3`×3, `K=4`×1; `25` slices)** and **`7` snapshot-only `Probe` headers**. Across the `9` recorded `Worldline collapse.` events (`23` slices):
- **`Admitted` (merged cleanly):** **`8 / 23` (`34.8%`)** — all `3` cross-layer decoupled splits (Rust+TS ×2, protocol+state+UI ×1) reached `100%` slice admission (`2/2`, `2/2`, `3/3`);
- **`COMPLETE (no changes)`:** **`2 / 23` (`8.7%`)** (off-snapshot `/tmp` work dispatched as workspace write slices);
- **`WITHHELD (INCOMPLETE)`:** **`12 / 23` (`52.2%`)** (mostly oversized greenfield slices hitting time or step limits);
- **`WITHHELD (FAILED)`:** **`1 / 23` (`4.3%`)**.

All `13` incomplete or failed slices were quarantined with **zero corrupt partial merges**. At the same time, a `52.2%` incomplete-withheld rate exposes slice sizing and time budgets as a primary engineering constraint—directly motivating Soft Deadline closing turns and tiered timeouts (`900 / 1500 / 2400 s`).

---

## 6. Controlled A/B Benchmarks, Failure Postmortems, and Community Replication

### 1. Archived Controlled Comparisons (Version-Tagged)

| Archived Run (Steward Version) | Baseline | Model | Outcomes and Lessons |
| :--- | :--- | :--- | :--- |
| **`ER-0252` (v1 Stage 6.2)** | `mini-swe-agent` | `deepseek-flash` *(1017)* | **Baseline won** (hidden oracle `3/3` vs `2/3`; `30` calls / `134.4s` vs `45` / `254.2s`). Steward held `96.36%` steady cache (`append_only=1.0`), but its **risk gate wrongly skipped blind review** on a clean single-file pass, missing an undefined symbol. |
| **`selis#23` (v1 → v2)** | Official `pi` `0.73.1` | `deepseek-flash` *(1017)* | **`v1` failed:** `50` bash-only exploration steps, `0` edits (`pi` produced a 4-file patch, cargo `+5` passing). **After `v2` ignore-rule and closing-turn fixes:** `50+8` steps produced a 5-file patch, `APPROVED`, L1 `new_failures=0`, `94.33%` cache hit. |
| **`3051c4d` 2×2 Suite (v0.1.0)** | `codex exec` / `dsh headless` | `gpt-6.2-sol` / `deepseek-flash` *(1017)* | Stage 1: `D-Steward` scored highest (`29/30`, `-18.7%` time, `-4.9%` cost). Stage 2: `D-Steward` `-34.2%` time, `206/212`, **halving files touched (`5` vs `10`), cutting added lines `-48.6%` (`+549/-118` vs `+1069/-75`), and total line churn `-41.7%` (`667` vs `1,144`)**. `D-Steward-Race` (`--recon -n 3`) was **fastest within Stage 2 (`844.2s`; Stage 1 had a `584.6s` run)**, with **`99.6%` first-step KV reuse between Candidates 0 and 2** *(Candidate 1: `46.6%`)*. Also exposed a `messages[0]` dynamic note breaking `:handoff` cache (`+18.4%–20.9%` cost, later fixed). |
| **Self-bootstrap vs `Codex CLI`** | `Codex CLI` | `gpt-6.2-astra` | Three bootstrap runs (incl. blind review + 2 repairs, 21 files) totaled **`1,441K`** equivalent units vs **`1,547K`** for one `Codex CLI` core run (no blind review), averaging `3.46` tools/step. |

### 2. Independent Community Replication ([GitHub Issue #2](https://github.com/herenfor/steward/issues/2), credit [`@Gu995`](https://github.com/herenfor/steward/issues/2))
Reported externally by a community contributor (not re-run during this local audit):
- **3-task multi-file blind A/B** (`deepseek-flash` `high`, `17` post-exit hidden adversarial tests vs `DSH`): both passed `3/3` (`17/17` hidden); Steward reduced initial static prefix **`-48.6%`** (`2,338` vs `4,549` tok) and total tokens **`-21.7%`** (`1.14M` vs `1.45M`), with `append_only_rate = 1.000` and `1.27%–1.31%` Rust-bridge + tool overhead.
- **65nm CMOS analog IC 6-milestone flow** (RHEL 7.9 + NFS + LSF, gated `steward` MCP vs free shell): **`6/6` sign-off in `450.3s`** vs `1,200.8s` timeout kill (`9` orphaned processes); `-74.1%` steps, `-91.1%` real errors, **`-85.9%` total tokens (`7.10×`)**.
- **`v2.4.0` 1,000-step refactor** (CentOS 7.7 `glibc 2.17` static `musl` bridge, `16` `-c` turns): refactored `50` files (`+17,078 / -809` lines, `+273` unit tests, `794/794` green), `1,064` steps / `1,249` calls, `134.43M` input, **`97.45%` weighted cache hit** (peak `98.78%`), `0` crashes / `0` lock errors / `0` retries.

### 3. New `v2.8.0` Single-Pair Controlled A/B (`n=1`): `Serial` vs `--split` (`SeLis` Issue #42 Item #2)

- **Setup:** Clean `.git`-free snapshot unpacked from `4311fdb^` (reference commit: `22` files, `+1,492/-99`). Isolated via `bwrap --unshare-net --tmpfs <sandbox-home>` plus `SandboxedTools` path checks (`12/12 PASS` pre-run self-test; during execution it caught and blocked `1` Serial and `2` Split `cd <original-repo-path>` probes, zero leaks). Model: `deepseek-flash` (`1214` via gateway), `effort=high`, `fold_tokens = 475,000` (with `max_tokens` unset, `steward/llm.py:1553-1566` reserves `24K` output → `451.0K` hard cap, `259.8K / 360.8K` hysteresis band; **neither arm reached soft fold**). Shared `--max-steps 120`, no `--review`, executed sequentially reusing one isolated `CARGO_TARGET_DIR` to avoid double-Rust-compile OOM.

![Single-pair controlled A/B comparison of Serial vs --split](../assets/empirical-study-v2.8/chart-4-ab-split.svg)

| Metric | **Arm A (Serial, `--max-worldlines 0`)** | **Arm B (Split, `--split --max-worldlines 3` → `K=2`)** | Delta / Notes |
| :--- | :---: | :---: | :---: |
| **Terminal state** | `INCOMPLETE` (hit 120-step cap) | `INCOMPLETE` (hit 120-step cap) | Both incomplete |
| **Wall time to step cap** | `916.5 s` (`15.28 min`) | `868.4 s` (`14.47 min`) | `-5.2%` *(not completion speedup)* |
| **Steps / Requests / Tool calls** | `120` / `124` / `145` | `120` / `124` *(`Trunk 46 + W1 39 + W2 39`)* / `148` | Equal requests |
| **Total input prompt** | `25.82M` (peak **`307.7K`**) | **`16.89M`** (Trunk peak **`178.6K`**, W1 `238.9K`, W2 `200.2K`) | **`-34.6%`** (Trunk peak **`-42.0%`**) |
| **Cached read / hit rate** | `25.51M` / **`98.78%`** | `16.47M` / `97.55%` *(Trunk `94.09%` / slices **`98.30%`**)* | `-1.23 pp` |
| **Uncached / Output tokens** | `315.2K` / `111.2K` | `413.7K` / `168.8K` | `+31.3%` / `+51.9%` |
| **`append_only` / Prefix ratio** | `0.9512` / `0.9996` | **`0.9835` / `0.9998`** | Higher |
| **Equiv. billing units** *(1:0.1:4)* | `3,310,590` | **`2,736,412`** | **`-17.3%`** |
| **Est. RMB** *(1017 50:1 tariff)* | **`¥0.635`** | `¥0.709` *(+51.9% output outweighs cached drop)* | `+11.7%` |
| **Symmetric verification (all pass)** | `tsc` `rc=0` · new `vitest` **`33/33`** · `cargo --lib` **`561/561`** *(new Rust **`8`**)* | `tsc` `rc=0` · new `vitest` `14/14` · `cargo --lib` **`580/580`** *(new Rust **`27`**)* | **`3.4×`** Rust tests |
| **Admission & delivery scope** | `24` files (`+2,580/-15`), **UI + backend wired end-to-end** | **W1 (Rust) `Admitted`** · **W2 (UI) `WITHHELD`**; `16` files (`+2,748/-30`), **UI entry unwired** | Different delivery states |

*(Note: Because both arms terminated `INCOMPLETE` with different delivery scope at `n=1`, wall time to the 120-step cap describes observed run behavior rather than a task-completion speedup. Cumulative model request duration was `701.8 s` for Serial vs `955.7 s` summed across Split's parallel branches, overlapping into `868.4 s` wall clock.)*

**Three concrete engineering trade-offs stand out:**
1. **Substantial context de-bloating:** Across the exact same `124` requests, Split lowered Trunk peak context from `307.7K` to `178.6K` (**`-42.0%`**), total input replay by **`-34.6%`**, and `1:0.1:4` equivalent billing units by **`-17.3%`**, while sibling slices held **`98.30%`** cache hit and wrote **`27`** new Rust tests vs `8`.
2. **Output-dominated cost inversion at `50:1` cache discounts:** When cached input is `50×` cheaper than uncached input, `+51.9%` parallel output increased estimated RMB from `¥0.635` to `¥0.709` (`+11.7%`). Parallel splitting trades money for cleaner Trunk context and deeper parallel test coverage—it does not automatically cut bills on ultra-cheap-cache tariffs.
3. **Shared step caps starve frontend slices:** Subtracting Trunk's contract work from `max_steps=120` left roughly `39` steps per slice. Backend `W1` completed the `.epubsettings` ZIP archive and `27` unit tests (`Admitted`), whereas frontend `W2` hit its slice cap before UI wiring and was safely `WITHHELD`. Per-module slice budgets and resuming `WITHHELD` slices are clear next steps.

---

## 7. Limitations, Related Work, and Reproducibility

### 1. Limitations and Bias Disclosures
1. **Sample and selection bias:** Both field logs (Section 1) and the `215` runs (Section 4) come from one developer and a small set of repositories while models, upstream channels, and Steward itself evolved; uncontrolled telemetry cannot establish causality.
2. **No large-scale standardized benchmark suite or multi-run variance:** Controlled experiments target real open-source codebases (`SeLis`, `Steward`) and community scenarios at `n=1` per cell (including Section 6.3); multi-task `n >= 3` ablations and benchmarks like `SWE-bench Verified` remain future work.
3. **Blind-review audit covers flagged positives only:** `28/28` reflects audited precision on `NEEDS_FIX` branches, not recall or miss rate.
4. **External and archived verification boundaries:** Community Issue #2, archived `smaps_rollup` readings, and external `SeLis` commits were not re-executed inside the offline audit mount; the gateway channel ledger and `runs.jsonl` still require a per-request time-window join (Section 4.2).
5. **Formal verification boundary:** Three-tree `B/M/P` rollback, `S = (T, E)` external barriers, and K-way Myers prefix-free topological repair are currently tested via Rust/Python unit and integration tests rather than machine-checked TLA+ or Lean proofs.

### 2. Related Work (Brief)
- **Diffing and snapshot storage:** Line-level merging builds on Myers' difference algorithm [1], and snapshot storage borrows Git's content-addressed model while isolating high-frequency agent checkpoints inside SQLite/Bonsai so host `.git` history stays untouched.
- **Single-loop vs multi-agent coding harnesses:** Compared to single-stream loops (`mini-swe-agent`, `Codex CLI`, `Claude Code`, `pi`), Steward moves concurrent exploration and context folding beneath a fixed core tool boundary rather than adding orchestration tools; compared to unconstrained multi-shell agents, it emphasizes explicit `--check` verification receipts and rollback boundaries.
- **Prompt-cache engineering:** Steward aligns around modern LLM prompt caching [2] through Byte-0 framing invariance, dual-watermark hysteretic folding, and pinned tool definitions across `:handoff` calls.

### 3. Reproducibility and Next Steps
- Open-source microkernel and benchmark archive: `https://github.com/herenfor/steward` (`docs/benchmarks.md`, `docs/benchmark-cross-harness-3051c4d.md`, `docs/benchmarks/`).
- Next steps: (1) multi-task `n >= 3` controlled ablations (tool batching, Byte-0 pinning, blind-review toggle, per-slice step budgets); (2) exact request-level join between gateway routing logs and `runs.jsonl`; (3) evaluating resumption for `WITHHELD` slices beyond `v2.8.0`.

## References
1. Myers, E. W. (1986). *An O(ND) Difference Algorithm and Its Variations*. Algorithmica, 1(1–4), 251–266.
2. Steward open-source repository and benchmark archive: [herenfor/steward](https://github.com/herenfor/steward) (`README_zh.md`, `llms.txt`, `docs/benchmarks.md`, `docs/benchmark-cross-harness-3051c4d.md`).
3. Independent community replication and 1,000-step refactor telemetry: [GitHub Issue #2 (`@Gu995`)](https://github.com/herenfor/steward/issues/2).
4. Public target repository `SeLis`: [herenfor/selis](https://github.com/herenfor/selis) (Issue #42 and referenced commits).

## Acknowledgments
Thanks to community contributor [`@Gu995`](https://github.com/herenfor/steward/issues/2) for sharing independent blind A/B runs, 65nm EDA flow measurements, and 1,000-step refactor telemetry in RHEL 7.9 / CentOS 7.7 environments.
