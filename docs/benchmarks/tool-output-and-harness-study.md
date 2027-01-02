# Tool-Output Budgets, Lossless Spill Retrieval, and Cross-Harness Empirical Study (`v2.9.0`)

**English** | [简体中文](tool-output-and-harness-study.zh.md) · Companion system study: [Steward v2.8.0 Empirical Study](empirical-study-v2.8.md)

In long-horizon software engineering agents, context windows and per-step token replay bills are rarely blown up by natural-language dialogue. The primary culprit is **heavy-tailed `ToolCall Result` payloads**—verbose test suites, multi-target compiler diagnostics, and broad search outputs. Across today's coding harnesses, three distinct architectural strategies compete:

1. **Wide Inline Budgets (`30 KB – 64 KiB` injected straight into context)**: letting individual shell outputs append tens of kilobytes directly to the prompt history (with some CLIs visually clipping terminal `--json` displays at `8,192` chars while silently sending `~50 KB` on the wire);
2. **External Lossy Post-Processors (auxiliary LLM / extractor compression)**: running a secondary model or heuristic filter over long tool outputs—trading off extra latency, black-box omission of weak root-cause clues, and catastrophic KV-cache invalidation if past tool messages are rewritten in place;
3. **Steward's Microkernel Paging-Pointer Model (`2 KiB head + 6 KiB tail` + lossless `spill/*.log` + model-driven `read`/`grep`)**: deterministically bounding `bash` observations at ingress (`<= 8 KiB` with zero inference latency), persisting the exact byte stream to session-isolated `spill` files, and letting the primary model pull mid-log details on demand via parallel read-only `grep` / `read(offset, limit)`—preserving **`100%` Append-Only prefix immutability**.

This study synthesizes three mutually reinforcing empirical datasets and documents the resulting `v2.9.0` microkernel refinements and architectural redlines:
- **Observational telemetry across `107,678` tool outputs and `63,319` shell executions on 4 local coding harnesses** (`Steward`, `Claude Code`, `DeepSeek Harness`, and `Codex CLI`; `263.01 MiB` total inline tool payload);
- **Full-trajectory spill-retrieval audit across `201` production Steward sessions** (`26,654` tool results, `4,964` `bash` calls, `732` lossless spill events);
- **Independent third-party same-model A/B benchmarks and wire-level Brotli request-body forensics** ([GitHub Issue #5](https://github.com/herenfor/steward/issues/5) and [`#issuecomment-7890298522`](https://github.com/herenfor/steward/issues/5#issuecomment-7890298522), contributed by [`@Gu995`](https://github.com/Gu995) on real `pallets/click` and `Textualize/rich` PRs plus `55.9 KB / 263 KB` buried-error stress tests).

> **Sanitization & Scope Notice**: All private repository names, gateway domains, account identifiers, and local machine paths have been anonymized. Uncontrolled field telemetry (Section 1) and controlled same-model A/B experiments (Section 3) are strictly separated in methodology and claims.

---

## 1. Cross-Harness Tool-Output & Shell-Pipeline Telemetry (`107,678` Tool Results)

Using the same local developer corpus analyzed for prompt-replay dynamics in [`empirical-study-v2.8.md`](empirical-study-v2.8.md) (`15.40B` total input tokens), we audited every persisted tool call and tool observation across four harnesses:

- **Steward**: `205` SQLite session capsules (`27,155` `tool_result` events; frozen pre-`v2.9.0` baseline: `201` sessions, `26,654` results);
- **Claude Code**: `26` project JSONL logs (`22,017` `tool_result` blocks deduplicated globally by `tool_use_id`);
- **DeepSeek Harness (DSH)**: `215` `.zstd` session archives (`193` tool-bearing sessions, `53,579` deduplicated `tool/result` records);
- **Codex CLI**: local `thread_history` SQLite store (`46` threads, `44` context compactions, `4,927` recorded tool executions).

> **Methodological Boundary**: The table below reports **uncontrolled observational field telemetry** across different models, tasks, and dates. It characterizes **tool-surface composition, inline payload tail distributions, and learned shell-piping habits**, not same-task win rates (see Section 3 for controlled A/B).

![Cross-Harness Tool-Output Structure and Shell Truncation Conditioning](../assets/tool-output-study/chart-1-cross-harness-outputs.svg)

### 1.1 Inline Payload Distributions and Heavy-Tail Concentration

| Harness (Deduplicated Corpus) | Tool Results | Total Inline Payload | Shell Share of Tools | All Tools `p50 / p95 / max` | Shell `p95 / p99 / max` | `> 8 KiB` Result Share | **Inline Bytes from `> 8 KiB`** | Full-Corpus `Prompt Tokens / Tool`† |
| :--- | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |
| **Steward** *(`205` sessions)* | `27,155` | `91.22 MiB` | **`18.5%`** *(`5,013`)* | `2,070` / `11,549` / `50,121 B` | **`8,337` / `8,377` / `8,762 B`**‡ | `11.66%` | `43.02%` *(bounded `read`/`grep`)* | **`41.1K`** *(`2.93` tools/step)* |
| **Claude Code** *(`26` logs)* | `22,017` | `31.40 MiB` | **`84.9%`** *(`18,702`)* | `461` / `6,217` / `69,030 B` | `6,384` / `12,514` / `29,753 B` | `2.87%` | `27.20%` | `257.2K` *(`0.98` tools/call)* |
| **DeepSeek Harness** *(`193` sessions)* | `53,579` | `111.11 MiB` | **`78.6%`** *(`42,130`)* | `605` / `9,808` / `82,010 B` | `9,849` / `17,124` / **`64,153 B`** | `6.42%` | **`43.85%`** | — |
| **Codex CLI** *(`46` threads)* | `4,927` | `24.37 MiB` | **`98.5%`** *(`4,852`)* | `2,558` / `18,868` / `65,566 B` | `18,669` / `35,858` / **`65,536 B`** | **`19.69%`** | **`64.74%`** | `147.4K` *(`0.99` tools/call)* |

*(†Full-corpus `Prompt Tokens / Tool` from the companion `15.40B`-token ledger: `Steward` `799.33M / 19,472 = 41.1K`; `Codex CLI` single long session `54.83M / 372 = 147.4K`; `Claude Code` `5.66B / 22,017 = 257.2K`. ‡Pre-`v2.9.0` `_bash_preview` sliced `8,192 B` of body text before appending the spill marker and `[exit code: N]`, yielding observed `max = 8,762 B` and `0` calls `> 16 KiB`; `v2.9.0` budgets status notes and exit-code trailers strictly inside `8,192 B`.)*

Two structural findings stand out across the four harnesses:

1. **Parallel structured read-only tools cut shell reliance from `78.6%–98.5%` down to `18.5%`**: In shell-centric harnesses, code reading, regex search, and directory listing routinely tunnel through serial shell invocations (`sed`, `nl`, `rg`, `find`), replaying the entire prompt on every single command (`0.98–0.99` tools/call). Steward's `read` (`13,620` calls, `50.2%`, with `outline=True` skeletons and `[Unchanged in context]` deduplication), diskless Bonsai `grep` (`5,618` calls, `20.7%`), and `glob` (`691` calls, `2.5%`) batch in parallel within a single turn, restricting `bash` to builds, tests, and stateful checks.
2. **In wide-budget shell harnesses, a small tail of `> 8 KiB` outputs dominates total context injection**: `Codex CLI` caps `commandExecution` at `64 KiB` (`65,536 B`), where the `19.69%` of outputs exceeding `8 KiB` account for **`64.74%`** of all inline tool bytes (`p95 = 18.7 KB`, `p99 = 35.9 KB`). In `DeepSeek Harness`, `6.42%` of outputs (`> 8 KiB`) contribute **`43.85%`** of inline bytes (`bash` `max = 64,153 B`, background `job_output` `p99 = 49,963 B`). In Steward, **`0 / 4,964`** pre-`v2.9.0` `bash` outputs ever exceeded `16 KiB`; multi-ten-KB inline budgets are reserved solely for intentional bounded source reads (`read <= 50 KB`, `grep <= 32 KiB`).

### 1.2 Tracing the RL Origin of `| head` / `| tail` Truncation Pipes

In Section 3's `L1` benchmark ([Issue #5](https://github.com/herenfor/steward/issues/5#issuecomment-7890298522)), `@Gu995` observed models reflexively appending `| tail -120` or `| head -200` to `pytest`. Auditing all `63,319` shell commands across our four local harnesses—and isolating **test/build/lint invocations** (`pytest`, `cargo test/check/build/clippy`, `vitest`, `tsc`, `pnpm/npm/yarn test|build|check|lint`, `go test`, `make`)—exposes why models do this:

| Harness | All Shell Commands | With `\| head` / `\| tail` | Overall Pipe Rate | **Test / Build Commands** | **Piped to `\| head` / `\| tail`** | **Test / Build Pipe Rate** |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Claude Code** | `18,702` | `10,238` | **`54.74%`** | `1,081` | `791` | **`73.17%`** |
| **DeepSeek Harness** | `42,130` | `20,691` | **`49.11%`** | `3,301` | `2,363` | **`71.58%`** |
| **Codex CLI** | `4,852` | `1,421` | `29.29%` | `274` | `14` | `5.11%` |
| **Steward** *(`201` pre-`v2.9.0` sessions)* | `4,964` | `1,135` | `22.86%` | `1,327` | `169` | **`12.74%`** |

This is a textbook **post-training / harness mismatch**:
- In general shell harnesses without lossless spill pointers, post-training heavily rewards models for defensively appending `| head` or `| tail` to over **`71%–73%`** of test and build commands (`Claude Code` `73.17%`, `DSH` `71.58%`) to avoid blowing up their own context.
- Carried into Steward (`12.74%` residual rate before `v2.9.0`), `pytest ... | tail` causes **two compounding failures**: (1) standard POSIX `bash` without `pipefail` reports downstream `tail`'s `exit 0`, silently masking a failed `exit 1` test suite in command receipts; and (2) the pipe discards the middle of the log *before* Steward can write it to `spill/*.log`, forcing repeated narrowed test reruns. Section 4 details how `v2.9.0` closes both failure modes without breaking POSIX shell compatibility.

---

## 2. Steward `201`-Session Spill & Targeted Retrieval Trajectory Audit

A natural architectural question follows: **Without an external LLM summarizer—showing only a `2 KiB head + 6 KiB tail` preview plus `full output at <spill.log>`—can models reliably recover root causes buried deep inside multi-thousand-line logs, and would an auxiliary post-tool compressor pay off?**

We audited every event across all **`201` pre-`v2.9.0` production Steward session databases** (`26,654` tool observations and `4,964` `bash` executions spanning `gpt-6.2-sol`, `gpt-6.2-astra`, `gpt-6.3-astra`, and `deepseek-flash`):

![Steward 201-Session Spill Funnel and Issue #5 L2 Wire Comparison](../assets/tool-output-study/chart-2-spill-and-l2-wire.svg)

### 2.1 Spill Frequency and On-Demand Retrieval Funnel

| Spilled Output Category | Spill Events | Spills Retrieved by Model | **Untouched Rate** | Subsequent Code Edit & `exit 0` Convergence |
| :--- | ---: | ---: | ---: | :---: |
| **All spilled `bash` outputs** (`14.7%` of `bash`) | **`732`** | **`59` (`8.1%`)** across `75` calls | **`91.9%`** | — |
| └ `exit_code == 0` (command succeeded) | `631` | **`38` (`6.0%`)** | **`94.0%`** | — |
| └ `exit_code != 0` (command failed) | `89` | **`20` (`22.5%`)** | **`77.5%`** | Retrieved: **`20 / 20` (`100%`)**; Unretrieved: **`68 / 69` (`98.6%`)** |
| └ Other / no exit trailer | `12` | `1` (`8.3%`) | `91.7%` | — |

Across the `75` targeted follow-up calls referencing `<spill.log>`:
- **`read(offset, limit)`**: **`50` calls (`66.7%`)**;
- **`grep(pattern, context)`**: **`24` calls (`32.0%`)**;
- **`bash("grep ...")`**: **`1` call (`1.3%`)** (forcing an exclusive serial turn, which motivated `v2.9.0`'s inline cue pointing models to parallel `grep`).

Three empirical conclusions emerge directly from this funnel:
1. **An always-on auxiliary LLM compressor wastes latency and compute on `91.9%` of oversized tool outputs**: `94.0%` of `exit == 0` spills are never opened, and even among `exit != 0` failures, **`77.5%` (`69 / 89`)** are diagnosed immediately from the `2 KiB + 6 KiB` head/tail window (`68 / 69` reaching `exit 0` without touching `<spill.log>`).
2. **All `20 / 20` (`100%`) mid-log failure retrievals converged to a verified fix**: Post-trained coding models already know the exact output grammar of the command they just ran, eliminating fragile kernel regexes (such as hardcoding `"error"`).
3. **Intent-aware retrieval by the primary model outperforms context-blind extractors**:
   - *Zero-`"error"` syntax-aware regex* (`steward`, `284`-line `pytest` spill, `gpt-6.2-astra`): seeing only `FAILED tests/test_worldline.py::...` in the tail, the model immediately issued `grep(path="<spill.log>", pattern="^E +|^>")`—extracting `pytest` assertion deltas and source pointers despite zero occurrences of the word `"error"`—batched alongside 4 parallel source `read`s in the exact same turn;
   - *Two-step coordinate drill-down* (`SeLis`, `2,277`-line `pnpm run test:all` spill, `gpt-6.2-sol`): `grep("<spill.log>", "^ FAIL|^TypeError:|^AssertionError:")` followed by `read("<spill.log>", offset=2081, limit=80)` and a clean multi-file patch;
   - *Edit-intent filtering on `exit == 0`* (`SeLis`, `251`-line repository-wide lint output, `gpt-6.3-astra`): the model filtered `<spill.log>` using **only the filenames it had modified in the current task** (`grep("<spill.log>", "useReaderNavigation.ts|ImageSpreadReaderView.tsx|...")`), something no external context-free summarizer could infer.

---

## 3. Independent Third-Party Same-Model A/B & Wire Forensics ([GitHub Issue #5](https://github.com/herenfor/steward/issues/5))

Community contributor [`@Gu995`](https://github.com/Gu995) conducted two independent same-model evaluations using `deepseek-flash` (`reasoning_effort=high`) behind a local transparent HTTP proxy: (1) an end-to-end blind benchmark comparing pure 6-tool Steward (`v2.4.0` baseline) against a general multi-skill harness (`pstack` skill bundle) on real open-source Python PRs; and (2) Brotli request-body wire forensics testing `8 KiB` vs `~50 KB` inline log budgets on `55.9 KB` and `263 KB` failure logs.

### 3.1 Pure 6-Tool Microkernel vs Multi-Skill Harness on Real OSS PRs (`pallets/click` & `Textualize/rich`)

Workspaces were exported from parent commits via `.git`-free `git archive` (`600 s` hard timeout, alternating run order, unified Python 3.14 hidden test & cold-start oracle):

| Metric | **`click` PR `7996a89`**<br>Baseline (`pstack`) | **`click` PR `7996a89`**<br>**Steward Pure Core** | **`rich` PR `b17c616`**<br>Baseline (`pstack`) | **`rich` PR `b17c616`**<br>**Steward Pure Core** |
| :--- | ---: | ---: | ---: | ---: |
| **Outcome / Hidden Oracle** | `rc=0` · `215/215` (`2,475` suite) | **`rc=0` · `215/215` (`2,475` suite)** | `rc=1` (**`600.4s` timeout**) | **`rc=0` (converged)** |
| **Wall-Clock Time** | `177.48 s` | **`122.86 s` (`-30.8%` / `1.44×`)** | `600.41 s` | **`417.73 s` (`-30.4%+`)** |
| **LLM Requests / Tool Calls** | `24` / `38` (`1` error) | **`14` / `17` (`0` errors)** | `35` / `81` (`43` shell) | **`30` / `59` (`0` errors, `1.97`/req)** |
| **Step-1 Static Prefix** | `6,255` | **`2,118` (`-66.1%`)** | `6,242` | **`2,106` (`-66.3%`)** |
| **Peak Single-Turn Prompt** | `52,478` | **`28,845` (`-45.0%`)** | `138,715` | **`82,294` (`-40.7%`)** |
| **Cumulative Input Tokens** | `890,985` | **`273,389` (`-69.3%` / `3.26×`)** | `2,740,446` | **`1,474,223` (`-46.2%`)** |
| **Uncached Input / Output** | `111,785` / `13,552` | **`34,093` (`-69.5%`)** / **`7,872` (`-41.9%`)** | `257,628` / `44,872` | **`199,183` (`-22.7%`)** / **`38,934` (`-13.2%`)** |
| **KV Hit Rate / `append_only`** | `87.45%` / — | **`87.53%` / `100%` (`13/13`)** | `90.60%` / — | **`86.49%` / `100%` (`29/29`)** |
| **Billing Units** *(`1:0.1:4`)* | `243,913` | **`89,511` (`-63.3%` / `2.72×`)** | `685,398` | **`482,423` (`-29.6%`)** |
| **Task Quality / Speedup** | Left `.mypy_cache`/`.ruff_cache` | **Zero cache residue** | Lazy-import targets **`2 / 9`** (`1.17× / 1.06×`) | **Targets `9 / 9`** (beats PR's `8/9`; **`1.87× / 1.52×`**) |

*(Combined across both PRs: wall time `-30.5%` [`777.9s -> 540.6s`], cumulative input **`-51.9%` [`3.63M -> 1.75M`]**, `1:0.1:4` billing units **`-38.5%`**, and `1:0.02:4` deep-discount billing **`-32.6%`**. Disclosed confounders: `n=1` alternating run order; due to native Windows `execvpe` limits, Steward ran on Linux POSIX bash while baseline ran on Windows `pwsh`, with API wait comprising `88%–92%` of wall time.)*

### 3.2 Wire-Level Autopsy: `8 KiB` vs `~50 KB` Long-Log Stress A/B (`L1` 263 KB & `L2` 55.9 KB)

Auditing `4` Steward sessions (`T1 + T2 + L1 + L2`, `103` `bash` calls, `9` spills), `@Gu995` independently observed **`0 / 8` (`0%`) spill lookups on `exit == 0` and `1 / 1` (`100%`) 2-step closure on `exit != 0` (`0` redundant CI reruns)**—replicating Section 2's production funnel. Decompressing the baseline harness's Brotli HTTP payloads further uncovered:
- **Terminal display truncation ≠ wire context injection**: While the baseline `--json` CLI clipped tool outputs at `8,192` chars, the wire payload actually injected **`~50 KB` (`49,932–55,105 B`, `+12.6K` to `+17.9K` prompt tokens in a single step)**, and `172.5 KB` logs hit a two-stage `64 KB` child ring-buffer truncation that dropped the first `1,572` lines before spilling.
- **`L2` Turn 1–4 Mid-Log Fault Localization** (`Textualize/rich` `55.9 KB / 681-line` 11-stage CI runner with 3 regressions buried at lines `286–386` / `25.4–31.1 KB`—inside the middle cut zone of *both* `8 KB` and `50 KB` budgets):

| `L2` Localization Metric (Turns 1–4) & Full-Run Totals | **Steward (`8 KiB` + `spill`)** | **Baseline (`~50 KB` + `spill`)** | Ratio / Takeaway |
| :--- | ---: | ---: | :--- |
| Main CI script bytes injected into context | **`8,377 B`** | `49,932 B` | Baseline **`5.96×`** |
| Turn `1 -> 2` single-step prompt jump | **`+3,736 tokens`** | `+17,938 tokens` | Baseline **`4.80×`** |
| Spill lookup steps to locate all 3 mid-log bugs | **`2` steps** (`grep` + `read(280, 110)`) | **`2` steps** (`grep` + `read`) | **`0` steps saved (identical)** |
| Cumulative log bytes / Turn-4 prompt at fault lock | **`15,679 B` / `7,853 tokens`** | `57,960 B` / `26,589 tokens` | Baseline **`3.70×` / `3.39×`** |
| **Full-Run Peak Prompt (`L1` / `L2`)** | **`29,715` / `29,462` tokens** | `48,493` / `57,756` tokens | Baseline **`1.63×` / `1.96×`** |
| **Full-Run Cumulative Input (`L1` / `L2`)** | **`226,799` / `622,624` tokens** | `394,476` (`+74%`) / `642,568` (`+3.2%`) | `L1` baseline **`+26.7%`** costlier |
| **Raw Cache-Hit Percentage (`L1` / `L2`)** | `64.93%` / `81.43%` | `75.36%` / `85.39%` | **Denominator-inflation illusion**† |

*(†**Cache-Hit Denominator Illusion**: The baseline achieved higher raw `cache_hit_pct` on `L1`/`L2` precisely because stuffing `~50 KB` of raw logs into Turn 1 created an oversized static prefix re-billed on every subsequent turn. Two `L2` confounders are also transparently recorded: (1) Steward spawned `3` parallel `STEWARD_SPLIT` slices on `L2`, finishing slightly faster [`306.84s` vs `319.00s`] but expanding output tokens [`17,119` vs `8,349`] and `1:0.1:4` units [`234.8K` vs `182.2K`]; (2) lacking workspace root isolation, the Windows baseline traversed outside the repo into host Python's `pip/_vendor/rich` reference files, whereas Steward's strict path sandboxing derived all 3 fixes from scratch.)*

---

## 4. Philosophical Alignment: `v2.9.0` Microkernel Refinements and Frozen Redlines

Guided by Steward's core principles—**fixed 6-tool microkernel surface, Byte-0 KV-cache prefix immutability, Causal Honesty (`S = (T, E)`), and zero PyPI runtime dependencies**—we evaluated every telemetry finding and Issue #5 proposal and shipped six aligned primitives in [`v2.9.0`](https://github.com/herenfor/steward/releases/tag/v2.9.0):

### 4.1 Six Microkernel Refinements Shipped in `v2.9.0`

1. **Three-Layer Defense Against `| head` / `| tail` Truncation Pipes (Without Breaking POSIX `bash`)**:
   - *Why global `set -o pipefail` and `PIPESTATUS` wrapper injection were rejected*: Enabling `pipefail` globally turns legitimate `git log | head -20` commands (> `64 KiB` pipe buffer triggering `SIGPIPE 141`) and zero-match `grep absent file | wc -l` (`PIPESTATUS=(1 0)`) into false failures, and alters control flow in user `set -e` / `&&` scripts. Wrapper-level `PIPESTATUS` interception breaks `exec "$BASH_BIN" "$2"` process-group leader PID topology and conflicts with user `trap EXIT` handlers.
   - *Orthogonal `v2.9.0` solution*: (a) `DEFAULT_SYSTEM_PROMPT` explicitly instructs `"Never pipe tests, builds or checks to head or tail."`; (b) quote- and comment-aware `context.truncating_pipeline` emits a dedicated `role="context"` nudge when an unconfigured `rc == 0` command ends with a stdin-filtering `| head` or `| tail`; and (c) CWSP Section 3 fold receipts and zero-history `blind_review` bundles annotate such receipts with `[head/tail may mask upstream failure]` while leaving physical `store.receipts` exit codes untouched.
2. **Receipt-Aware `<= 8,192 B` Output Budgeting and Parallel `grep` Cue**:
   - `_bash_preview` and `RoutedTools` reserve exact UTF-8 byte overhead for status notes and trailing `[exit code: N]` before slicing body text, guaranteeing observations fit strictly within `8,192` bytes. `Tools.spill_output` bounds its opening slice to `min(budget // 2, 4 KiB)` so `full output at <path>` always survives strict `8 KiB` downstream host clippers, and appends `To search, use the parallel grep tool, not bash.` to eliminate exclusive `bash("grep ...")` turns.
3. **Evidence-Safe `Tools.bash_hint` Extension Seam**:
   - Embedders can override the default no-op `Tools.bash_hint(command, output, exit_code) -> str | None` to inject concise domain advice (`<= 240` chars, max `3` per step, skipped on `read_only_probe`) as separate `role="context"` messages—never mutating `role="tool"` observations or SQLite receipts. `v2.9.0` also fixes penultimate-step `ONE_STEP_HINT` ordering so nonzero exit codes are observed before appending step-budget notices.
4. **Byte-0-Stable `RoutedTools(..., split_writes=True)` and Three-Tier Service Lifetimes**:
   - Setting `split_writes=True` pins fixed `<prefix>_help`, `<prefix>_call`, and `<prefix>_write` declarations across all modes and worldline branches while blocking any write or approval-gated effect routed through `<prefix>_call` (with `copy.deepcopy` payload binding against mutable-dict TOCTOU), letting external hosts pair `"Always Allow *_call"` with `"Ask Every Time *_write"`. Contract docs explicitly separate foreground validators (`bash`), session-owned helpers (`stdio` MCP), and externally supervised persistent daemons (Tier 3 `Write.EXTERNAL`).
5. **Honest POSIX Capability Preflight (`steward/_platform.py` & `steward doctor`)**:
   - Steward's S1 symlink defense (`dir_fd` + `O_NOFOLLOW`), `fcntl.flock`, and process-group reaping (`getpgrp`/`killpg`) require real POSIX primitives. Rather than shipping partial native Windows shims that violate Causal Honesty, `v2.9.0` runs an upfront capability preflight so `steward doctor --output json` works cleanly on unsupported platforms, reports missing `platform` capabilities with exit `1`, and directs Windows users to **WSL2**.
6. **Small-Fix Trunk Batching Guidance (`SPLIT_CONTEXT_NOTE`)**:
   - Addressing `L2`'s output-token expansion when splitting 3 single-line fixes across 3 worldlines, `SPLIT_CONTEXT_NOTE` now prepends `"Do not split small localized fixes; batch them in one edit patch on trunk."` while preserving the `5 files / 8 steps` adaptive awakening thresholds for genuine cross-module work.

### 4.2 Three Empirically Locked Architectural Redlines ("What Not to Change")

1. **Do NOT widen `bash`'s `8 KiB` (`2 KiB head + 6 KiB tail`) inline budget**: Wire-level A/B testing proved a `6×` wider (`~50 KB`) inline budget saves **`0` lookup steps** on mid-log failures while inflating fault-localization context **`3.39×`** and full-run peak prompt **`1.96×`**.
2. **Do NOT add an auxiliary lossy LLM compressor to the default `ToolCall Result` path**: Across `201` local sessions and third-party wire audits, **`91.9%`** of spilled outputs (`94%–100%` when `exit == 0`) are never re-read, and **`100%`** of mid-log failures close losslessly in `1–2` parallel `grep`/`read` steps with zero auxiliary latency or omission risk.
3. **Do NOT compromise the 6-tool default surface or `append_only_rate = 1.0` Byte-0 prefix stability**: Every extension (`mcp_list`/`mcp_call`, 2- or 3-tool `RoutedTools`, and `role="context"` `bash_hint` notes) preserves fixed tool declarations and immutable historical messages.

---

## References & Acknowledgements

- Community same-model A/B benchmarks, Brotli wire forensics, and extension feedback: [GitHub Issue #5](https://github.com/herenfor/steward/issues/5) and [`#issuecomment-7890298522`](https://github.com/herenfor/steward/issues/5#issuecomment-7890298522) (special thanks to [`@Gu995`](https://github.com/Gu995)).
- `v2.9.0` release & architectural notes: [Steward `v2.9.0` Release](https://github.com/herenfor/steward/releases/tag/v2.9.0) · [Issue #5 Architectural Response](https://github.com/herenfor/steward/issues/5#issuecomment-7891104309).
- Companion documents: [Steward v2.8.0 Empirical Study](empirical-study-v2.8.md) · [Benchmarks Summary](benchmarks.md) · [Cross-Harness Controlled Evaluation (`3051c4d`)](benchmark-cross-harness-3051c4d.md) · [Domain Pack Contract](domain-pack-contract.md) · [Process Runtime Semantics](runtime.md).
