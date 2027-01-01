# Kernel OverlayFS Workspaces, Streaming Large-Log Engine, and Cross-FS Benchmark Study (`v2.14.0`)

**English** | [简体中文](overlayfs-and-logstream-study.zh.md) · Companion studies: [v2.8.0 Empirical Study](empirical-study-v2.8.md) · [v2.9.0 Tool-Output & Spill Study](tool-output-and-harness-study.md)

Parallel coding agents (`--split`, `race`) and EDA / compiler diagnostic loops stress two physical bottlenecks simultaneously: **workspace branching over tens of thousands of source and dependency files** (`node_modules/`, `.venv/`, `target/`) and **inspecting `50–200+ MiB` build or timing logs** without blowing up either the LLM context window or process RAM.

While standalone "Agent File Systems" such as [`LayerFS`](https://github.com/Ephemeral-AI-Lab/layerfs) and [`AgentFS`](https://github.com/tursodatabase/agentfs) intercept every POSIX syscall in user space via FUSE/NFS backed by SQLite or PostgreSQL, Steward `v2.14.0` adopts an **Agent OS Microkernel** division of labor:

1. **Delegate raw POSIX I/O to the Linux kernel (`CLONE_NEWUSER | CLONE_NEWNS` + Kernel `OverlayFS`)**: parallel branches share the host workspace and warm compiler/dependency caches zero-copy at native VFS speed, while `--sandbox-exec --logical-cwd` preserves canonical path fingerprints;
2. **Capture and merge only causal Bonsai source trees (`O(delta log N)` upper-layer scan)**: commit time walks only `OverlayFS` `upperdir` (handling `char 0:0` whiteouts, `opaque`/`redirect` xattrs, and `.gitignore`/`.stewardignore`), discarding scratch `.o`/`target/` build garbage rather than heuristically merging binary artifacts;
3. **Enforce a strict three-tier local storage hierarchy with `O(1)` streaming log pagination**:
   - **Tier 1 (Pure-RAM Ephemeral)**: `OverlaySpec` base-tree maps (freed on `unregister_overlays`) and a `<= 256 KiB` process-wide LRU sparse line-offset index (`16` files × `2,048` `uint64` checkpoints with automatic `stride *= 2` compaction; zero `.idx` disk sidecars);
   - **Tier 2 (Session Evidence / Scratch Disk)**: `race/` OverlayFS `upperdir` scratch (unmounted and deleted on branch exit) and `spill/s-<id>/logs/*.log` raw outputs (pruned via `steward gc`);
   - **Tier 3 (Persistent Causal SQLite)**: `sessions/*.db`, Zlib CAS `blobs/`, verification receipts, and token usage ledgers.

---

## 1. Measurement Methodology, Hardware, and Cited Baselines

All Steward benchmarks in this report are deterministic, zero-dependency Python stdlib scripts shipped in [`tools/bench_overlay.py`](../tools/bench_overlay.py) and [`tools/bench_large_logs.py`](../tools/bench_large_logs.py).

### 1.1 Steward Testbed & Instrumentation Rules

- **Host Environment**: `x86_64` Linux `6.18.58.1-microsoft-standard-WSL2` (`24` logical CPUs, local ext4 VHDX, Python `3.14.4`, stripped static `musl` `steward-kernel-bridge v2.14.0`).
- **Four-Phase Workspace Timing (`tools/bench_overlay.py`)**: Matches `Ephemeral-AI-Lab/layerfs-benchmark` (`shared/src/runner.py`) using `time.perf_counter()` across four phases per isolated run:
  1. **`Mount` (`Fork`)**: `snapshots.materialize_scratch` (`userns` `OverlayFS` mount + `O(1)` dummy-unlink directory whiteouts for `.git`, `protected`, `.steward-tmp*`; vs physical tree materialization under `STEWARD_OVERLAY=off`);
  2. **`Exec`**: subprocess command or filesystem traversal inside the mounted workspace;
  3. **`Commit`**: `snapshots.capture(..., base_tree_id=base)` producing a content-addressed SHA-256 Bonsai `tree_id` (`O(delta log N)` `upperdir` scan under `OverlayFS` vs full-tree walk under `Copy`);
  4. **`Unmount` (`Cleanup`)**: `snapshots.cleanup_scratch_root` (`umount2` + `upperdir` removal + `unregister_overlays`).
  - *Sample aggregation*: Median of `3` repetitions for `1k` and `10k` suites; `N=1` single pass for `100k` (`STEWARD_MAX_WORKSPACE_FILES=150000`), matching upstream `tiny-files` diagnostic protocol (warm OS page cache).
- **Latency vs. Heap Separation (`tools/bench_large_logs.py`)**: Because `tracemalloc` hooks distort wall-clock throughput, `_measure_wall_and_peak` measures undistorted wall-clock time (`time.perf_counter()`) first, bumps file `mtime` (`+1 ms`) to invalidate any warm index entry when measuring cold paths, and then runs an isolated `gc.collect()` + `tracemalloc.start(1)` pass to record `peak_kb` and post-GC `retained_kb`.
- **Multi-Process OS Memory Accounting**: Measured directly from Linux `/proc/<pid>/smaps_rollup` **`Pss` (Proportional Set Size)** summed across each Python process and its child `steward-kernel-bridge` process, avoiding RSS double-counting of shared pages.

### 1.2 Cited External Agent-FS Baselines (Cross-Reference Notice)

External numbers for `LayerFS` and workload definitions for `AgentFS` are cited directly from their upstream repositories rather than re-tuned third-party FUSE daemons:

1. **`LayerFS` (`Linux-SQLite`, `tiny-files`)**: Cited from [`Ephemeral-AI-Lab/layerfs-benchmark`](https://github.com/Ephemeral-AI-Lab/layerfs-benchmark) (`2026-12-02`, commit `c85cef55`, `x86_64` WSL2 Linux, `24` CPUs / `19 GiB` RAM, SQLite `normal` journal, container FUSE mount; deterministic `random.Random(1)` generator with `100` files/dir and `(i * 37) % 4097` bytes/file).
2. **`LayerFS v2.0.2` (`everyday 10k`)**: Cited from [`Ephemeral-AI-Lab/layerfs`](https://github.com/Ephemeral-AI-Lab/layerfs) release `v2.0.2` performance report (`2027-01-01`, commit `5de12de3`, bare-metal `x86_64` Debian 13, `30` cores, native `--host` FUSE mount, SQLite backend; `10,000 × 1.5 KB` files across `200` directories).
3. **`LayerFS` (`warm-merge` `MultiLib-C` & `Rust/Cargo`)**: Cited from `layerfs-benchmark` `baseline/warm-merge` (`Paper E3`, commit `a52b4063cf`, `N=5` trials against a clean-rebuild oracle) and issue analysis `layerfs-project#383` / `layerfs#1137`.
4. **`AgentFS` (`60,000`-file `node_modules` workload)**: [`tursodatabase/agentfs`](https://github.com/tursodatabase/agentfs) ships FUSE/SQLite overlay benchmark harnesses (`cli/perf/simulate-npm-workload.sh`, `sdk/rust/benches/overlayfs.rs`) without fixed hardware reference tables; Suite 4 models its target JavaScript monorepo scale (`600` packages × `100` files = `60,000` dependency files, `K=4` concurrent branches) comparing Steward `OverlayFS` against Steward `Copy`.

---

## 2. Suite 1: `tiny-files` Metadata & Bulk Read/Delete Scaling (`1k`, `10k`, `100k`)

Format: `Mount / Exec / Commit / Unmount` (**Total**) in milliseconds (`ms`). `Steward Copy` (`STEWARD_OVERLAY=off`) and `Steward OverlayFS` (`STEWARD_OVERLAY=auto`) are measured back-to-back on the same `24`-CPU WSL2 host; `LayerFS` column cites `Linux-SQLite` (`c85cef55`, `24`-CPU WSL2):

| Workload | Scale | Cited `LayerFS` (`FUSE+SQLite`) | `Steward Copy` (`off`) | `Steward OverlayFS` (`auto`) | Speedup (`OverlayFS` vs `LayerFS` / `Copy`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`T1` (`stat` all)** | `1k` | `47.2 / 93.2 / 3.0 / 3.9` (`147.3`) | `16.2 / 4.8 / 16.4 / 2.0` (`39.4`) | **`1.9 / 6.2 / 0.7 / 1.0` (`9.7`)** | **`15.1×` / `4.1×`** |
| **`T1` (`stat` all)** | `10k` | `38.9 / 813.7 / 3.0 / 8.5` (`864.1`) | `168.8 / 18.0 / 170.5 / 20.8` (`378.1`) | **`14.5 / 28.4 / 0.7 / 5.9` (`49.4`)** | **`17.5×` / `7.7×`** |
| **`T1` (`stat` all)** | `100k` | `34.6 / 7636.7 / 2.7 / 67.9` (`7741.9`) | — | **`164.6 / 282.8 / 0.7 / 61.6` (`509.6`)** | **`15.2×` (`27.0×` Exec)** |
| **`T2` (`cat` all)** | `10k` | `52.2 / 2287.3 / 2.9 / 11.5` (`2353.9`) | `170.2 / 30.0 / 178.8 / 20.6` (`399.6`) | **`14.6 / 42.0 / 0.7 / 5.8` (`63.1`)** | **`37.3×` (`54.5×` Exec) / `6.3×`** |
| **`T2` (`cat` all)** | `100k` | `37.4 / 23694.4 / 3.1 / 97.7` (`23832.6`) | — | **`156.3 / 397.4 / 0.7 / 65.9` (`620.2`)** | **`38.4×` (`59.6×` Exec)** |
| **`T3` (`du + find`)** | `10k` | `52.0 / 667.7 / 2.9 / 8.5` (`731.1`) | `168.0 / 13.9 / 181.8 / 20.6` (`384.2`) | **`14.7 / 24.0 / 0.7 / 5.9` (`45.3`)** | **`16.1×` / `8.5×`** |
| **`T3` (`du + find`)** | `100k` | `40.1 / 7575.9 / 3.1 / 69.1` (`7688.2`) | — | **`156.0 / 190.3 / 0.8 / 57.7` (`404.8`)** | **`19.0×` (`39.8×` Exec)** |
| **`T4` (append `10` files)** | `10k` | `30.6 / 13.6 / 15.0 / 5.8` (`65.0`) | `168.6 / 2.6 / 182.2 / 20.0` (`373.4`) | **`14.7 / 2.7 / 6.1 / 1.1` (`24.5`)** | **`2.7×` / `15.2×`** |
| **`T4` (append `10` files)** | `100k` | `26.3 / 19.3 / 21.1 / 3.8` (`70.5`) | `2005.5 / 6.6 / 1788.1 / 268.0` (`4068.1`) | **`157.2 / 2.7 / 90.0 / 7.5` (`257.4`)** | **`15.8×` vs `Copy`** *(see note)* |
| **`N1` (`mv` directory)** | `10k` | `33.8 / 10.5 / 9.6 / 6.7` (`60.6`) | `167.8 / 1.5 / 182.6 / 20.3` (`372.3`) | **`14.9 / 2.8 / 7.7 / 1.6` (`27.0`)** | **`2.2×` / `13.8×`** |
| **`N2` (`rm -rf` `1,000` files)** | `10k` | `34.1 / 2364.9 / 492.5 / 6.6` (`2898.1`) | `169.4 / 3.2 / 169.5 / 18.5` (`360.6`) | **`14.8 / 5.3 / 7.2 / 1.1` (`28.5`)** | **`101.8×` / `12.7×`** |

- **Why `Exec` differs by `27×–101×`**: Every `stat`, `cat`, or `unlink` in a user-space FUSE filesystem crosses `App -> VFS -> FUSE -> Daemon -> SQLite -> VFS`. Under kernel `OverlayFS`, lookups and page-cache reads stay 100% inside the Linux kernel (`0.39s` vs `23.69s` on `100k` `cat`), while `rm -rf` writes lightweight kernel `char 0:0` whiteouts (`5.3 ms`) instead of `1,000` synchronous SQLite metadata transactions (`2,364.9 ms`).
- **Honest Trade-Off at `100k` `T4`**: On `100k` files with only `10` tiny edits and zero reads, `LayerFS` (`70.5 ms`) completes faster than Steward (`257.4 ms`) because Steward materializes an in-memory `100k`-entry `Arc<BTreeMap>` from its SQLite Bonsai tree during `register_overlays_batch` (`~156 ms`, shared across `K` parallel branches and freed immediately on exit). Once an agent actually reads or searches the repository (`T1`–`T3`), kernel VFS saves `7.2s–23.2s` per pass.

---

## 3. Suite 2: `everyday` (`10k × 1.5 KB`) & `concurrent-commits` (`K = 2, 4, 8`)

| Lifecycle Stage (`10,000 × 1.5 KB` in `200` dirs) | Cited `LayerFS v2.0.2` (`30`-core Debian FUSE) | `Steward Copy` (`off`) | `Steward OverlayFS` (`auto`) | Speedup (`OverlayFS` vs `LayerFS` / `Copy`) |
| :--- | :---: | :---: | :---: | :---: |
| **Initial Import / Snapshot Capture** | `617.7 ms` | `126.0 ms` | **`126.0 ms`** | **`4.9×` vs `LayerFS`** |
| **Fork / Mount (`K = 1`)** | `144.9 ms` | `80.5 ms` | **`15.1 ms`** | **`9.6×` / `5.3×`** |
| **Cold `os.walk + lstat` (`10,000` files)** | `778.0 ms` | `10.2 ms` | **`21.9 ms`** | **`35.6×` vs `LayerFS`** |
| **Warm `os.walk + lstat` (`10,000` files)** | `75.9 ms` | `9.7 ms` | **`12.5 ms`** | **`6.1×` vs `LayerFS`** |
| **Read `2,000` sampled files (`3.0 MB`)** | `286.9 ms` | `8.3 ms` | **`9.5 ms`** | **`30.2×` vs `LayerFS`** |
| **Commit `1` edited file (`O(delta log N)`)** | `18.8 ms` | `142.4 ms` | **`9.8 ms`** | **`1.9×` / `14.5×`** |
| **Unmount / Scratch Cleanup** | `71.3 ms` | `19.4 ms` | **`5.5 ms`** | **`13.0×` / `3.5×`** |
| **Scratch Disk Usage Before First Write** | `0.0 KB` | `14,687.5 KB` | **`0.0 KB`** | **`100%` scratch copy eliminated** |

**Parallel Branch Fork + Disjoint Edit + Concurrent Capture + Rust 3-Way Bonsai `merge_trees` (`10,000` files)**:

| Parallel Worldlines (`K`) | `Steward Copy` Fork / Commit Wall | `Steward OverlayFS` Fork / Commit Wall *(Fastest–Slowest)* | Fork / Commit Speedup |
| :---: | :---: | :---: | :---: |
| **`K = 2`** | `145.5 ms` / `292.5 ms` | **`15.5 ms` / `19.5 ms`** *(`10.1–19.3 ms`)* | **`9.4×` / `15.0×`** |
| **`K = 4`** | `292.1 ms` / `590.7 ms` | **`15.2 ms` / `29.8 ms`** *(`7.1–28.7 ms`)* | **`19.2×` / `19.8×`** |
| **`K = 8`** | `570.7 ms` / `1,193.5 ms` | **`14.9 ms` / `60.3 ms`** *(`8.7–57.8 ms`)* | **`38.3×` / `19.8×`** |

*(Because `register_overlays_batch` shares a single `Arc<BTreeMap>` across all `K` branches in one RPC, spawning `K = 8` isolated `10k`-file OverlayFS worldlines takes the same **`~15 ms`** as spawning `K = 1`.)*

---

## 4. Suite 3 & 4: Build-Cache ABI Safety (`warm-merge`) and `60,000`-File Dependency Sharing

### 4.1 `MultiLib-C` (`make` + `gcc` Stale `.o` ABI Safety, `N = 5` Trials)

In `layerfs-benchmark`'s `MultiLib-C` suite, Branch A changes a struct layout in `include/common.h` and rebuilds, while Branch B edits `src/mod_b.c` and compiles `build/mod_b.o` against the **old** header ABI slightly later (`mtime(B.mod_b.o) > mtime(A.common.h)`). After merging A and B, incremental `make` runs and executes `build/app` against the clean-rebuild oracle (`218`):

| Scenario (`5` Trials Each) | Cited `LayerFS` (`a52b4063cf`) | `Steward OverlayFS + Bonsai Merge` | Architectural Root Cause |
| :--- | :---: | :---: | :--- |
| **`C0` (Negative Stale `.o` Control)** | Trapped | Trapped (`127 != 218`) | Confirms `make` skips recompiling `mod_b.o` when its `mtime` exceeds `common.h` |
| **`C1a` (`A <- B`: Header ABI + Newer Old-ABI `.o`)** | **`0 / 5` FAIL** | **`5 / 5` PASS (`100%`)** | Pure FS `.lww` merged B's stale `.o` *(later tracked in `layerfs#1137`)*; Steward discards scratch `upperdir` `.o` and 3-way merges only Bonsai source |
| **`C1b` (`B <- A`: Reverse Merge Order)** | `5 / 5` PASS | **`5 / 5` PASS (`100%`)** | Guaranteed by Steward's order-independent 3-way `merge_trees` |
| **`C8` (`+3.0s` Future Clock-Skew `.o`)** | **`0 / 5` FAIL** | **`5 / 5` PASS (`100%`)** | Future-dated `.o` inside a branch's ephemeral `upperdir` never enters Bonsai snapshots or host `build/` |

### 4.2 `Rust/Cargo` Warm `target/` Reuse via `--sandbox-exec --logical-cwd`

Compilers such as `rustc`/`cargo` hash absolute workspace paths (`CARGO_MANIFEST_DIR`, `.d` dependency files) into `target/debug/.fingerprint/`. Mounting a branch at a different visible path invalidates fingerprints and triggers a full rebuild (`24–25` crates / `8,847 ms` documented in `layerfs-project#383` when mount paths differ). Steward's `linux-userns-bind` sandbox bind-mounts each candidate's `OverlayFS` root back onto the host's exact canonical `--logical-cwd` (`cold host cargo check = 351.8 ms`):

| `Rust/Cargo` Multi-Crate Scenario | OverlayFS Fork | `cargo check` Wall | Crates Rebuilt | CoW `upperdir` Written | Host `target/` Unmutated |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`0`-edit warm verification** | **`0.56 ms`** | **`7.84 ms`** | **`0` crates** | **`0.00 KB`** | `True` (`100%`) |
| **Leaf crate (`app`) edit** | **`0.54 ms`** | **`20.74 ms`** | **`1` crate** | `36.37 KB` | `True` (`100%`) |
| **Shared root crate (`common_defs`) edit** | **`0.52 ms`** | **`38.64 ms`** | **`3` crates** | `94.17 KB` | `True` (`100%`) |

### 4.3 `AgentFS`-Class `60,000`-File `node_modules` Monorepo (`K = 4` Parallel Branches)

| Metric (`600` packages × `100` files = `60,000` files, `K = 4`) | `Steward Copy` (`STEWARD_OVERLAY=off`) | `Steward OverlayFS` (`STEWARD_OVERLAY=auto`) | Improvement |
| :--- | :---: | :---: | :--- |
| **Fork all `K = 4` isolated workspaces** | `1,224.24 ms` | **`0.74 ms`** | **`1,654×` faster fork** |
| **All `60,000` `node_modules` files visible in scratch** | **`False`** *(hits `50,000` copy safety cap)* | **`True` (`100%` CoW shared)** | Full monorepo deps without disk cloning |
| **Commit `1` edited source file (`src/index.js`)** | `~140.0 ms` | **`0.65 ms`** | **`215×` faster commit** |
| **Scratch disk consumed before writes** | `> 100 MB` *(if uncapped)* | **`0.00 KB`** | Zero physical duplication |

---

## 5. Suite 5: `O(1)` Bounded-Memory Streaming Large-Log Engine (`tools/bench_large_logs.py`)

Pre-`v2.14.0` log tools loaded whole `spill` buffers on preview/grep, rescanned lines from byte `0` on every deep `read(offset, limit)`, and skipped physical/mounted files `> 2 MiB` during `grep`. `steward/logstream.py` replaces all three paths with `64 KiB` chunked streaming, cross-chunk ANSI SGR + UTF-8 + Delayed-CR (`old\rnew\r\r\n -> new`) decoding, and a pure-RAM adaptive sparse line-offset LRU (`<= 256 KiB` global cap, pre-warmed in 1 pass during `_bash_preview`):

### 5.1 Workload A (`120.16 MiB` / `1,500,000`-Line ANSI SGR EDA Timing Log, `5` Sparse Violation Blocks)

| Operation (`120.16 MiB` log) | Pre-`v2.14.0` (`v2.13.1`) Wall / Peak Heap | `v2.14.0` (`logstream`) Wall / Peak Heap | Outcome & Gain |
| :--- | :---: | :---: | :--- |
| **`_bash_preview` (`8 KiB` head+tail + index warm)** | `~1,150 ms` / `> 120 MB` | **`859.8 ms` / `421.5 KB (0.41 MB)`** | **`> 290×` lower heap** + warms sparse index |
| **`read` (`spill`, cold `offset = 1,200,000`)** | `~555 ms` / `~0.3 MB` | **`0.4 ms` / `290.4 KB (0.28 MB)`** | Instant `O(1)` seek from pre-warmed index |
| **`read` (`spill`, `20×` random deep offsets)** | `11,102.6 ms` *(med `555 ms`)* | **`4.7 ms` total** *(med **`0.2 ms`**) / `382.1 KB`* | **`2,362×` faster** multi-turn paging |
| **`read` (`workspace`, cold `offset = 1.2M` -> `20×` warm)** | `~555 ms` -> `~11,100 ms` | **`69.0 ms` cold -> `3.5 ms` (`20×` total)** / `394.1 KB` | **`3,170×` faster** warm workspace paging |
| **`grep` (`spill` `120 MiB`)** | `~980 ms` / `> 120 MB` (`5/5`) | **`479.1 ms` / `446.9 KB (0.44 MB)`** (`5/5`) | **`> 270×` lower heap**, `2.0×` faster |
| **`grep` (`workspace` explicit & `--include "*.log"`)** | **`(no matches)` (`0 / 5` skipped `> 2 MiB`)** | **`298.2–299.0 ms` / `286.5–287.3 KB`** (**`5 / 5`**) | Eliminates `> 2 MiB` workspace `grep` blind spot |
| **`grep` (`--read-dir` mount explicit & directory)** | **`(no matches)` (`0 / 5` skipped `> 2 MiB`)** | **`297.3–305.6 ms` / `293.6–294.6 KB`** (**`5 / 5`**) | Full `512 MiB` streaming `--read-dir` `grep` |

### 5.2 Workload B (`64.85 MiB` `500k`-Frame `\r` Progress Stream + `63.97 MiB` Single-Line Minified JSON) & Workload C (`2,000`-File Churn)

| Pathological Stream / Churn Workload | Pre-`v2.14.0` Peak Heap | `v2.14.0` Wall Time | `v2.14.0` Peak Heap (`tracemalloc`) | Post-GC Retained Heap |
| :--- | :---: | :---: | :---: | :---: |
| **`64.85 MiB` `\r` bar (`500,000` frames) `_bash_preview` / `read` / `grep`** | `194.68 MB` | **`15.5 / 6.2 / 7.1 ms`** | **`273.9 / 261.0 / 200.6 KB` (`0.20–0.27 MB`)** | `< 8 KB` (**`728×–994×` reduction**) |
| **`63.97 MiB` single-line minified JSON `_bash_preview` / `read` / `grep`** | `128.13 MB` | **`22.4 / 19.7 / 29.7 ms`** | **`355.2 / 343.4 / 337.2 KB` (`0.33–0.35 MB`)** | `< 8 KB` (**`370×–389×` reduction**) |
| **`2,000` files (`134 KB`/file, `261.7 MiB` total) `read + grep` churn** | Unbounded | **`1,383.5 ms`** (`391.6 + 991.9`) | **`307.9 KB` (`0.30 MB`)** | **`6.2 KB` (`0.006 MB`)** *(16-file LRU cap)* |

---

## 6. Multi-Instance OS Memory (`smaps_rollup` PSS) & Reproduction

Measured via Linux `/proc/<pid>/smaps_rollup` `Pss` across concurrent live Steward sessions mounting `OverlayFS` branches over `10,000`-file repositories:

- **Single active Steward session (`Python` + `steward-kernel-bridge`)**: **`22.9 MB` PSS** (`20.7 MB` Python + `2.2 MB` static Rust bridge).
- **Single session running `K = 8` parallel `OverlayFS` branches (`10,000` files)**: **`~39.0 MB` PSS** total (freed back to `~23 MB` on fold/unmount).
- **`10` independent concurrent Steward sessions (`40` active `OverlayFS` branches simultaneously mounted)**: **`229.0 MB` total physical PSS** (`22.9 MB`/session)—less than half the physical RAM of a single Node.js/worktree CLI subagent (`200–500 MB` RSS per subagent), while keeping `append_only_rate = 1.0` and warm `--logical-cwd` compiler caches.

*(End-to-end live verification on `deepseek-flash --effort low` with `STEWARD_OVERLAY=require`, a `15 MB` / `180k`-line `--read-dir` STA timing report, and a `5,000`-file `node_modules` tree completed both `steward run --split --review` (`COMPLETE`, `APPROVED`, `5` steps, `0` retries, `append_only_rate = 1.0`, `27,331` tokens) and `steward race -n 3 --recon` (`COMPLETE`, `84.61%` KV cache hit, `0` leftover scratch directories).)*

### Reproduce Offline on Any Linux / WSL2 Host

```bash
cargo build --release -p steward-kernel-bridge
python3 tools/bench_overlay.py --json /tmp/steward-overlay-bench.json
python3 tools/bench_large_logs.py --json /tmp/steward-large-logs-bench.json
```
