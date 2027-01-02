# Steward Benchmarks & Empirical Studies (`docs/benchmarks/`)

All cross-harness evaluations, kernel filesystem/memory microbenchmarks, and field telemetry studies live in this directory, separated from normative contracts in [`docs/`](../README.md). Every study preserves both wins and counterexamples (such as eager `--split` prefix overhead on small scripts).

## Active Studies (Newest First)

| Version & Scope | Workload & Calibration | Chinese | English |
| :--- | :--- | :---: | :---: |
| **`v2.16.0` · 800K Multimodal 3D Modeling, Animation & 33.2 MiB Sim-Log** | Same `deepseek-flash (high)` + `800K` context vs native headless `DSH 0.4.0-rc.1`: 70-pt `CAD-Bench + 3DCodeBench` + 30-pt blind `Gemini Neon (XHigh)` & `GPT-6.3 Astra` visual review + official DeepSeek RMB billing. | **[简体中文](multimodal-3d-and-simlog-study.zh.md)** | **[English](multimodal-3d-and-simlog-study.md)** |
| **`v2.14.0` · Kernel `OverlayFS` & `O(1)` Streaming Large Logs** | `100k`-file `OverlayFS` vs cited `LayerFS` (`38.4×`), `MultiLib-C` `C1a`/`C8` ABI safety, `60k`-`node_modules` `0.74 ms` fork, `120 MiB` EDA log deep paging (`4.7 ms`), and 10-session / 40-branch OS `PSS` scaling. | **[简体中文](overlayfs-and-logstream-study.zh.md)** | **[English](overlayfs-and-logstream-study.md)** |
| **`v2.9.0` · Tool-Output Tail Distributions, `8 KiB` Spill & OSS Python PR A/B** | `107,678` tool outputs across 4 harnesses, `pallets/click` & `Textualize/rich` blind same-model A/B (`-30.5%` wall time, `-38.5%` billing), and Brotli wire forensics (`8 KiB` + spill vs `50 KB` inline). | **[简体中文](tool-output-and-harness-study.zh.md)** | **[English](tool-output-and-harness-study.md)** |
| **`v2.8.0` · `15.4B`-Token Field Telemetry & Blind Review Precision** | `215` production runs, `15.4B` prompt tokens across coding harnesses (`41.1K` tokens/tool), `28/28` positive blind-review precision, Rust Bonsai scaling, and `Serial` vs `--split` A/B. | **[简体中文](empirical-study-v2.8.zh.md)** | **[English](empirical-study-v2.8.md)** |
| **Industrial EDA Signoff, 1,064-Step Refactor & 9-Arm Controlled Suite** | 65nm CMOS signoff (`-85.9%` tokens), CentOS 7.7 `1,064`-step refactor (`97.45%` cache hit), self-hosting vs single-stream CLI billing, and 9-arm controlled matrix. | **[综合基准](benchmarks.md)** | **[3051c4d Matrix](benchmark-cross-harness-3051c4d.md)** |

## Historical Raw Transcripts

- [`archive/`](archive/) — Early `v1`/`v2` raw task transcripts (`ER-0252`, `selis#23`, and `v2-verify-results.md`) retained for provenance.
