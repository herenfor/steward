# 800K Multimodal 3D Modeling, Animation & 33.2 MiB Simulation-Log Study (`v2.16.0`)

**English** | [简体中文](multimodal-3d-and-simlog-study.zh.md) | [Back to Benchmarks Index](README.md)

## 1. Methodology: Matched Model, Matched 800K Window & 100-Point Dual-Blind Scoring

To evaluate how Steward handles **multimodal visual loops (`Image-to-3D`), multi-module kinematic assemblies, Off-Bonsai binary deliverables (`STEWARD_ARTIFACT_DIR`), and massive physics-solver simulation logs**, we benchmarked **Steward `v2.16.0`** head-to-head against native headless **DeepSeek Harness (`DSH 0.4.0-rc.1`)** under identical constraints:

- **Identical Model & Reasoning Tier**: `deepseek-flash` (`DeepSeek-V4.1-Flash-1214`, `effort: high`, native multimodal vision enabled).
- **Identical `800,000`-Token Hard Context Ceiling**: `--fold-tokens 800000 --soft-fold-tokens 250000` on Steward; `contextWindow: 800000` on DSH with `steward-mcp` explicitly disabled so DSH runs purely natively.
- **Identical 3D Verification Suite (`visual-3d-lab`)**: Both harnesses use the same deterministic `inspect-3d` 4-view software Z-buffer rasterizer (`FRONT +Z`, `RIGHT +X`, `TOP +Y`, `ISO-3D`), `.glb` exporter, and watertight/normals/grounding/OBB-collision auditor.
- **Continuous 100-Point Product Scoring**:
  - **70-Point Deterministic Geometry & Kinematics (`CAD-Bench 40` + `3DCodeBench 30`)**: glTF `.glb` validity (`10`), manifold topology & outward normals (`10`), floor grounding & assembly connectivity (`10`), 9-timestamp collision-free motion (`10`), plus `t=0.0` & `t=0.5` `48³` Voxel IoU (`12`), 2,000-point surface Chamfer distance (`10`), and 4-view silhouette/RGB similarity (`8`).
  - **30-Point Dual-Judge Blind Visual Review**: All renders re-rendered with neutral chrome and randomized per task as `cand_A` / `cand_B`, then scored independently by **`Gemini Neon (XHigh)`** and **`GPT-6.3 Astra (High)`** on structural fidelity (`10`), part/material seating (`10`), and animated pose accuracy (`10`).
- **Process-Tree PSS & Official DeepSeek API Pricing**: Linux `/proc/<pid>/smaps_rollup` sampled every `0.25s` across the entire process tree; costs computed directly from DeepSeek's official RMB API rate card (Off-Peak/Holiday: `¥0.02` cache hit, `¥1.00` cache miss, `¥4.00` output per 1M tokens; Weekday Peak: `2×` Off-Peak).

---

## 2. 100-Point Scoreboard, Context Trajectory & Physical Memory

| Task & Harness | Auto 3D (70) | Neon Blind (30) | GPT-6.3 Blind (30) | **Final Score (100)** | Rounds / Calls | Wall (s) | Uncached In | Cache Read (Hit%) | Last-Round Avg Ctx | **Peak Tree PSS** | Official Cost (Off-Peak / Peak) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **T1 Blueprint Image-to-3D** · Steward | 67.33 | 22.20 | **27.70** | **92.28** | 3 / 99 | **804.5** | **376.6K** | **8.51M** (95.8%) | **129.3K** | **125.1 MiB** | **¥1.17** / ¥2.34 |
| **T1 Blueprint Image-to-3D** · DSH | **67.73** | **23.50** | 27.00 | **92.98** | 3 / 64 | 1020.3 (T/O) | 380.2K | 10.39M (96.5%) | 347.7K | 439.5 MiB | ¥1.20 / ¥2.41 |
| **T2 4-Module Portal Gantry** · Steward (`--split`) | **69.99** | **30.00** | **30.00** | **99.99** | 1 / 20 | 130.0 | 121.0K | 518.7K (81.1%) | **32.0K** | **121.3 MiB** | ¥0.21 / ¥0.42 |
| **T2 4-Module Portal Gantry** · DSH | **69.99** | **30.00** | **30.00** | **99.99** | 1 / 13 | **63.3** | **42.2K** | 378.5K (90.0%) | 32.4K | 259.7 MiB | **¥0.09** / **¥0.18** |
| **T3 33.2MB Sim-Log Repair** · Steward | **69.92** | **30.00** | **30.00** | **99.92** | 1 / 11 | 51.5 | 25.4K | 141.6K (84.8%) | 15.2K | **131.9 MiB** | ¥0.04 / ¥0.08 |
| **T3 33.2MB Sim-Log Repair** · DSH | **69.92** | **30.00** | **30.00** | **99.92** | 1 / 10 | **34.7** | **21.6K** | 129.1K (85.6%) | **15.1K** | 310.4 MiB | **¥0.04** / **¥0.07** |
| **Mean / Total · Steward `v2.16.0`** | **69.08** | 27.40 | **29.23** | **97.40** (292.19) | 5 / 130 | **986.1** | 522.9K | **9.17M** (94.6%) | **58.8K** | **Max 131.9 MiB** | **¥1.42** / **¥2.84** |
| **Mean / Total · DSH `0.4.0-rc.1`** | **69.21** | **27.83** | 29.00 | **97.63** (292.89) | 5 / 87 | 1118.3 | **444.0K** | 10.90M (96.1%) | 131.7K | Max 439.5 MiB | **¥1.33** / **¥2.67** |

---

## 3. Side-by-Side 4-View Renders (Ground Truth vs Steward vs DSH)

![T1 Pure-Vision Blueprint Reconstruction: 14-Part Dual-Gear Parabolic Laser Turret (Top: t=0.00, Bottom: t=0.50)](../assets/bench-3d-v2.16/T1-turret-compare.png)

![T2 4-Module Portal Gantry & Rotary Indexing Workcell (Top: t=0.00, Bottom: t=0.50)](../assets/bench-3d-v2.16/T2-gantry-compare.png)

![T3 33.2 MiB Physics Sim-Log Repair: 24-Part Chronos-VII Clockwork Orrery (Top: t=0.00, Bottom: t=0.50)](../assets/bench-3d-v2.16/T3-orrery-compare.png)

---

## 4. Key Engineering Findings & Honest Counterexamples

1. **Zero Capability Overhead + `2.1× – 3.5×` Lower Physical Memory**:
   - Across tasks that stay below the `800K` ceiling, Steward and DSH achieve virtually identical product quality (`97.40` vs `97.63`), confirming that Steward's fixed 6-tool surface and multimodal bridge impose zero capability loss.
   - Simultaneously, Steward caps whole-tree physical memory at **`121.3 – 131.9 MiB` PSS** (mean `126.1 MiB`) versus DSH's **`259.7 – 439.5 MiB` PSS** (mean `336.5 MiB`, **`3.51×` higher** on `T1`), enabling ~`3×` higher sandbox concurrency density per host.
2. **Multimodal Context-Growth Inflection (`129.3K` vs `347.7K`, `2.69×`) & Graceful Budget Handoffs**:
   - On iterative visual reconstruction (`T1`), retaining every historical image caused DSH's Round-3 average prompt size to balloon to **`347.7K` tokens/call** (timing out in all 3 rounds at `1,020.3s`). Steward's native `read(..., crop=[x,y,w,h])` and **`8 -> 4` batch vision hysteresis** held Round-3 context at **`129.3K` tokens/call** with a `95.8%` KV-cache hit rate, while `budget_reached` closing turns preserved structured millimeter measurements across continuations—finishing **`21.1%` faster** (`804.5s`). On 40–60-part scenes or 80+-step visual tuning loops, this `2.69×` slope difference determines whether the run survives an `800K–1M` hard window.
   - Both blind judges independently identified complementary geometric details on `T1`: DSH inverted its parabolic dish normals into a convex dome, whereas Steward preserved true concave dish curvature with a slightly thinner barrel protruding into the dish hub (`92.28` vs `92.98`).
3. **Zero-Pollution Off-Bonsai Deliverables (`STEWARD_ARTIFACT_DIR`)**:
   - On `T3` (`295,000`-line / `33.21 MiB` simulation log repair), Steward routed all generated `.glb`, `.png`, `.gif`, and JSON artifacts Off-Bonsai into `artifacts/<session_id>/` and returned typed `deliverables[]` without creating binary directories inside the source workspace.
4. **Counterexample & Guidance: Do Not Force `--split` on Small, Fast-Check Scripts**:
   - On `T2` (four ~100-line Python modules with a `1s` check), forcing `--split` from step 1 scored `99.99 / 100` at half the RAM (`121.3 MiB` vs `259.7 MiB`) but duplicated system prefixes across 4 workers (`121.0K` uncached / `¥0.21` vs serial `42.2K` / `¥0.09`).
   - **Rule of Thumb**: Frontier reasoning models self-trigger `STEWARD_SPLIT` organically; when driving `flash`-tier models, upper-layer routers should keep small fast-check tasks on the single-line Trunk (like `T3` at `¥0.04`) and reserve `--split` or `race` for large multi-subsystem refactors or slow compile/render loops.
