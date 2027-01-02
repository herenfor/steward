# 内核级 OverlayFS 工作区、流式大日志引擎与跨文件系统基准专题（`v2.14.0`）

[English](overlayfs-and-logstream-study.md) | **简体中文** · 关联专题：[v2.8.0 系统实证研究](empirical-study-v2.8.zh.md) · [v2.9.0 工具输出与 Spill 检索专题](tool-output-and-harness-study.zh.md)

在多分支并发编码（`--split`、`race`）与工业级 EDA / 大型编译排障循环中，Agent 同时面临两道底层物理瓶颈：**数万级源码与重型依赖目录（`node_modules/`、`.venv/`、`target/`）的分支隔离与合并开销**，以及 **`50–200+ MiB` 仿真/构建大日志在检索与分页读取时的内存峰值与上下文污染**。

不同于 [`LayerFS`](https://github.com/Ephemeral-AI-Lab/layerfs)、[`AgentFS`](https://github.com/tursodatabase/agentfs) 等通过用户态 FUSE/NFS + SQLite 拦截全部 POSIX 系统调用的“纯 Agent 文件系统”，Steward `v2.14.0` 采取了 **Agent OS 微内核**的分层取舍：

1. **运行期字节 I/O 原样交还 Linux 内核（`CLONE_NEWUSER | CLONE_NEWNS` + Kernel `OverlayFS`）**：并发分支以原生内核 VFS 速度零拷贝共享宿主工作区与温热编译/依赖缓存，并配合 `--sandbox-exec --logical-cwd` 保持规范路径指纹不变；
2. **提交期仅捕获并三路合并 Bonsai 源码树（`O(delta log N)` 上层扫描）**：快照捕获仅扫描 `OverlayFS` 的 `upperdir`（完整解析 `char 0:0` whiteout、`opaque`/`redirect` 扩展属性与 `.gitignore`/`.stewardignore`），直接丢弃分支内的临时 `.o` / `target/` 编译垃圾，从根源避免二进制产物启发式合并污染；
3. **严格执行本地三级存储边界与 `O(1)` 内存流式大日志分页**：
   - **L1 纯内存瞬态加速层**：`OverlaySpec` 基线树映射（`unregister_overlays` 即刻释放）与进程全局硬上限 `<= 256 KiB` 的 LRU 稀疏行偏移索引（最多 `16` 个文件 × `2,048` 个 `uint64` 检查点，超长文件自动原位 `stride *= 2` 倍增抽稀，零 `.idx` 磁盘旁路文件）；
   - **L2 会话运行证据与临时层**：`race/` 下的 `OverlayFS upperdir`（分支结束即卸载清理）与 `spill/s-<id>/logs/*.log` 原始命令输出（仅由 `steward gc` 离线回收）；
   - **L3 持久因果 SQLite 层**：`sessions/*.db`、Zlib 内容寻址 `blobs/`、验证回执与 Token 账本。

---

## 一、计量口径、测试环境与外部引用基准说明

本报告所有 Steward 实测数据均由仓库内置的零第三方依赖标准库脚本 [`tools/bench_overlay.py`](../tools/bench_overlay.py) 与 [`tools/bench_large_logs.py`](../tools/bench_large_logs.py) 生成，可一键离线复现。

### 1.1 本机测试环境与计量口径

- **测试平台**：`x86_64` Linux `6.18.58.1-microsoft-standard-WSL2`（`24` 逻辑核，本地 ext4 VHDX，Python `3.14.4`，strip 后静态 `musl` 版 `steward-kernel-bridge v2.14.0`）。
- **工作区四阶段计时模型（`tools/bench_overlay.py`）**：严格对齐 `Ephemeral-AI-Lab/layerfs-benchmark`（`shared/src/runner.py`），使用 `time.perf_counter()` 对单次独立运行拆分计时：
  1. **`Mount`（`Fork`）**：`snapshots.materialize_scratch`（`userns` 内核 `OverlayFS` 挂载 + `O(1)` 虚拟解链生成 `.git`、`protected`、`.steward-tmp*` 目录隐藏 whiteout；对照组 `STEWARD_OVERLAY=off` 为物理文件树物化）；
  2. **`Exec`**：挂载目录内执行目标 Shell 负载或目录遍历；
  3. **`Commit`**：`snapshots.capture(..., base_tree_id=base)` 生成 SHA-256 逐位一致的 Bonsai `tree_id`（`OverlayFS` 下为 `O(delta log N)` `upperdir` 增量扫描；`Copy` 下为全树扫描）；
  4. **`Unmount`（`Cleanup`）**：`snapshots.cleanup_scratch_root`（`umount2` 卸载 + `upperdir` 清理 + `unregister_overlays` 释放内存引用）。
  - *样本聚合口径*：`1k` 与 `10k` 规模取 `3` 次独立运行中位数；`100k` 规模（`STEWARD_MAX_WORKSPACE_FILES=150000`）按上游 `tiny-files` 诊断规程跑单轮（`N=1`，温热 OS Page Cache）。
- **墙钟耗时与 Python 堆峰值分离计量（`tools/bench_large_logs.py`）**：由于开启 `tracemalloc` 会显著拖慢解释器耗时，`_measure_wall_and_peak` 先在关闭内存追踪下测量真实墙钟毫秒数，随后通过拨动文件 `mtime`（`+1 ms`）使热索引失效，并在 `gc.collect()` + `tracemalloc.start(1)` 下独立复跑一次，记录峰值分配 `peak_kb` 与 GC 后常驻 `retained_kb`。
- **多进程 OS 物理内存口径**：直接读取 Linux 内核 `/proc/<pid>/smaps_rollup` 的 **`Pss`（Proportional Set Size，比例集大小）**，合并统计每个会话的 Python 主进程与子进程 `steward-kernel-bridge`（按比例分摊共享代码页，避免 RSS 重复计入）。

### 1.2 外部 Agent 文件系统引用基准说明（跨机公开数据引用）

为保证公平透明，外部文件系统数据全部直接引用其官方仓库公开发布的测试报告与原版负载定义，不做私自降配改写：

1. **`LayerFS`（`Linux-SQLite`，`tiny-files` 套件）**：引自 [`Ephemeral-AI-Lab/layerfs-benchmark`](https://github.com/Ephemeral-AI-Lab/layerfs-benchmark)（`2026-12-02`，commit `c85cef55`，`x86_64` WSL2 Linux，`24` 核 / `19 GiB` 内存，SQLite `normal` 日志模式，容器内 FUSE 挂载；采用完全相同的 `random.Random(1)` 生成器，每目录 `100` 文件、单文件 `(i * 37) % 4097` 字节）。
2. **`LayerFS v2.0.2`（`everyday 10k` 套件）**：引自 [`Ephemeral-AI-Lab/layerfs`](https://github.com/Ephemeral-AI-Lab/layerfs) `v2.0.2` 发版性能报告（`2027-01-01`，commit `5de12de3`，`x86_64` Debian 13 物理机，`30` 核，原生 `--host` FUSE 挂载，SQLite 后端；`200` 个目录共 `10,000 × 1.5 KB` 源码文件）。
3. **`LayerFS`（`warm-merge` 编译产物合并套件）**：引自 `layerfs-benchmark` `baseline/warm-merge`（`Paper E3`，commit `a52b4063cf`，`N=5` 次重复并对照 `make clean` 净室真值）及其官方问题追踪 `layerfs-project#383` / `layerfs#1137`。
4. **`AgentFS`（`60,000` 文件 `node_modules` 负载模板）**：[`tursodatabase/agentfs`](https://github.com/tursodatabase/agentfs) 官方仓库提供了 npm 依赖树与 SQLite Overlay 压测脚本（`cli/perf/simulate-npm-workload.sh`、`sdk/rust/benches/overlayfs.rs`），未发布固定机器跑分表；第四节按其目标前端 Monorepo 规模（`600` 包 × `100` 文件 = `60,000` 依赖文件，`K=4` 并发分支）实测对比 Steward `OverlayFS` 与物理拷贝基线。

---

## 二、套件 1：`tiny-files` 海量小文件元数据、吞吐与批量删除（`1k`、`10k`、`100k`）

计时格式为 `Mount / Exec / Commit / Unmount`（括号内为**四阶段总耗时**，单位 `ms`）。`Steward Copy`（`STEWARD_OVERLAY=off`）与 `Steward OverlayFS`（`STEWARD_OVERLAY=auto`）在同一台 `24` 核 WSL2 机器上同场实测；`LayerFS` 列直接引用其官方 `Linux-SQLite`（`c85cef55`，`24` 核 WSL2）公开数据：

| 测试负载 | 文件规模 | 引用 `LayerFS`（`FUSE+SQLite`） | `Steward Copy`（`off`） | `Steward OverlayFS`（`auto`） | 加速比（对比 `LayerFS` / `Copy`） |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`T1`（全量 `stat`）** | `1k` | `47.2 / 93.2 / 3.0 / 3.9` (`147.3`) | `16.2 / 4.8 / 16.4 / 2.0` (`39.4`) | **`1.9 / 6.2 / 0.7 / 1.0` (`9.7`)** | **`15.1×` / `4.1×`** |
| **`T1`（全量 `stat`）** | `10k` | `38.9 / 813.7 / 3.0 / 8.5` (`864.1`) | `168.8 / 18.0 / 170.5 / 20.8` (`378.1`) | **`14.5 / 28.4 / 0.7 / 5.9` (`49.4`)** | **`17.5×` / `7.7×`** |
| **`T1`（全量 `stat`）** | `100k` | `34.6 / 7636.7 / 2.7 / 67.9` (`7741.9`) | — | **`164.6 / 282.8 / 0.7 / 61.6` (`509.6`)** | **`15.2×`（纯执行 `27.0×`）** |
| **`T2`（全量 `cat`）** | `10k` | `52.2 / 2287.3 / 2.9 / 11.5` (`2353.9`) | `170.2 / 30.0 / 178.8 / 20.6` (`399.6`) | **`14.6 / 42.0 / 0.7 / 5.8` (`63.1`)** | **`37.3×`（纯执行 `54.5×`）/ `6.3×`** |
| **`T2`（全量 `cat`）** | `100k` | `37.4 / 23694.4 / 3.1 / 97.7` (`23832.6`) | — | **`156.3 / 397.4 / 0.7 / 65.9` (`620.2`)** | **`38.4×`（纯执行 `59.6×`）** |
| **`T3`（`du + find`）** | `10k` | `52.0 / 667.7 / 2.9 / 8.5` (`731.1`) | `168.0 / 13.9 / 181.8 / 20.6` (`384.2`) | **`14.7 / 24.0 / 0.7 / 5.9` (`45.3`)** | **`16.1×` / `8.5×`** |
| **`T3`（`du + find`）** | `100k` | `40.1 / 7575.9 / 3.1 / 69.1` (`7688.2`) | — | **`156.0 / 190.3 / 0.8 / 57.7` (`404.8`)** | **`19.0×`（纯执行 `39.8×`）** |
| **`T4`（追加修改 `10` 文件）** | `10k` | `30.6 / 13.6 / 15.0 / 5.8` (`65.0`) | `168.6 / 2.6 / 182.2 / 20.0` (`373.4`) | **`14.7 / 2.7 / 6.1 / 1.1` (`24.5`)** | **`2.7×` / `15.2×`** |
| **`T4`（追加修改 `10` 文件）** | `100k` | `26.3 / 19.3 / 21.1 / 3.8` (`70.5`) | `2005.5 / 6.6 / 1788.1 / 268.0` (`4068.1`) | **`157.2 / 2.7 / 90.0 / 7.5` (`257.4`)** | **较 `Copy` 快 `15.8×`** *(见注)* |
| **`N1`（目录重命名 `mv`）** | `10k` | `33.8 / 10.5 / 9.6 / 6.7` (`60.6`) | `167.8 / 1.5 / 182.6 / 20.3` (`372.3`) | **`14.9 / 2.8 / 7.7 / 1.6` (`27.0`)** | **`2.2×` / `13.8×`** |
| **`N2`（`rm -rf` 删 `1,000` 文件）** | `10k` | `34.1 / 2364.9 / 492.5 / 6.6` (`2898.1`) | `169.4 / 3.2 / 169.5 / 18.5` (`360.6`) | **`14.8 / 5.3 / 7.2 / 1.1` (`28.5`)** | **`101.8×` / `12.7×`** |

- **`Exec` 阶段相差 `27×–101×` 的底层原因**：用户态 FUSE 文件系统中每次 `stat`、`cat` 或 `unlink` 都必须跨越 `应用 -> 内核 VFS -> FUSE -> 守护进程 -> SQLite -> 内核`；而在内核 `OverlayFS` 下，目录查找与 Page Cache 读取 100% 留在 Linux 内核态（`100k` 全量 `cat` 仅 `0.39s` vs `23.69s`），`rm -rf` 仅在 `upperdir` 生成轻量级内核 `char 0:0` whiteout（`5.3 ms`），无需执行上千次 SQLite 元数据写事务（`2,364.9 ms`）。
- **`100k` `T4` 反例与诚实边界**：在“拥有 `100,000` 个受管源码文件、但全程零读取仅盲改 `10` 个字节”的极端微基准中，`LayerFS`（`70.5 ms`）快于 Steward（`257.4 ms`），因为 Steward 在 `register_overlays_batch` 时需将 SQLite Bonsai 基线树加载为内存 `Arc<BTreeMap>`（耗时约 `156 ms`，跨 `K` 条并发分支共享，退出即释放）。而在真实 Agent 任务一旦涉及仓库搜索、编译或读取（`T1`–`T3`）时，内核 VFS 单轮即可省下 `7.2s–23.2s`。

---

## 三、套件 2：`everyday` 日常源码库（`10k × 1.5 KB`）与 `concurrent-commits` 多路并发合并

| 生命周期阶段（`200` 目录 `10,000 × 1.5 KB` 源码） | 引用 `LayerFS v2.0.2`（`30` 核 Debian 原生 FUSE） | `Steward Copy`（`off`） | `Steward OverlayFS`（`auto`） | 加速比（对比 `LayerFS` / `Copy`） |
| :--- | :---: | :---: | :---: | :---: |
| **首次建库 / 快照捕获（Import）** | `617.7 ms` | `126.0 ms` | **`126.0 ms`** | **较 `LayerFS` 快 `4.9×`** |
| **单分支挂载 / 派生（`K = 1`）** | `144.9 ms` | `80.5 ms` | **`15.1 ms`** | **`9.6×` / `5.3×`** |
| **首次遍历 `os.walk + lstat`（`10,000` 文件）** | `778.0 ms` | `10.2 ms` | **`21.9 ms`** | **较 `LayerFS` 快 `35.6×`** |
| **热缓存遍历 `os.walk + lstat`（`10,000` 文件）** | `75.9 ms` | `9.7 ms` | **`12.5 ms`** | **较 `LayerFS` 快 `6.1×`** |
| **抽样读取 `2,000` 个源码文件（`3.0 MB`）** | `286.9 ms` | `8.3 ms` | **`9.5 ms`** | **较 `LayerFS` 快 `30.2×`** |
| **单文件修改提交（`O(delta log N)`）** | `18.8 ms` | `142.4 ms` | **`9.8 ms`** | **`1.9×` / `14.5×`** |
| **卸载与临时层清理（Unmount）** | `71.3 ms` | `19.4 ms` | **`5.5 ms`** | **`13.0×` / `3.5×`** |
| **写入前分支额外磁盘占用** | `0.0 KB` | `14,687.5 KB` | **`0.0 KB`** | **消除 `100%` 冗余拷贝** |

**`K = 2, 4, 8` 并发世界线派生 + 无冲突修改 + 并发快照捕获 + Rust 三路 Bonsai `merge_trees`（`10,000` 文件）**：

| 并发分支数（`K`） | `Steward Copy` 派生 / 并发提交总墙钟 | `Steward OverlayFS` 派生 / 并发提交总墙钟 *(最快–最慢单路)* | 派生 / 提交加速比 |
| :---: | :---: | :---: | :---: |
| **`K = 2`** | `145.5 ms` / `292.5 ms` | **`15.5 ms` / `19.5 ms`** *(`10.1–19.3 ms`)* | **`9.4×` / `15.0×`** |
| **`K = 4`** | `292.1 ms` / `590.7 ms` | **`15.2 ms` / `29.8 ms`** *(`7.1–28.7 ms`)* | **`19.2×` / `19.8×`** |
| **`K = 8`** | `570.7 ms` / `1,193.5 ms` | **`14.9 ms` / `60.3 ms`** *(`8.7–57.8 ms`)* | **`38.3×` / `19.8×`** |

*（由于 `register_overlays_batch` 在单次 RPC 内将同一份 `Arc<BTreeMap>` 共享给全部 `K` 个分支，派生 `8` 条 `10,000` 文件的隔离分支耗时 **`14.9 ms`**，与派生单分支基本恒定。）*

---

## 四、套件 3 与套件 4：增量编译 ABI 安全性（`warm-merge`）与 `60,000` 文件重型依赖共享

### 4.1 `MultiLib-C`（`make` + `gcc` 陈旧 `.o` 跨分支污染测试，每组 `N = 5` 轮）

在 `layerfs-benchmark` 的 `MultiLib-C` 场景中，分支 A 修改了公共头文件 `include/common.h` 的结构体内存布局并编译；分支 B 稍晚修改了 `src/mod_b.c` 并基于**旧头文件 ABI** 编译出时间戳更新的 `build/mod_b.o`（`mtime(B.mod_b.o) > mtime(A.common.h)`）。合并 A、B 后执行增量 `make` 并校验二进制输出是否等于 `make clean` 净室真值（`218`）：

| 测试场景（每项独立跑 `5` 轮） | 引用 `LayerFS`（`a52b4063cf`） | `Steward OverlayFS + Bonsai Merge` | 架构根因解析 |
| :--- | :---: | :---: | :--- |
| **`C0`（负向对照：人为注入未来 `.o`）** | 捕获陷阱 | 捕获陷阱（输出 `127 != 218`） | 证实当 `.o` 时间戳新于 `.h` 时 `make` 会跳过重编并链接出坏产物 |
| **`C1a`（`A <- B`：改头文件 ABI + 较新的旧 ABI `.o`）** | **`0 / 5` 失败** | **`5 / 5` 全过（`100%`）** | 纯 FS 的 `.lww` 合并了 B 的陈旧 `.o` *(后续于 `layerfs#1137` 追踪修复)*；Steward 直接丢弃临时 `upperdir` 中的 `.o`，仅三路合并 Bonsai 源码 |
| **`C1b`（`B <- A`：反向合并顺序）** | `5 / 5` 全过 | **`5 / 5` 全过（`100%`）** | Steward 的三路 `merge_trees` 满足合并顺序无关对称性 |
| **`C8`（`+3.0s` 跨节点时钟超前偏移 `.o`）** | **`0 / 5` 失败** | **`5 / 5` 全过（`100%`）** | 分支临时层内未来时间戳的 `.o` 永不进入 Bonsai 快照或宿主 `build/` |

### 4.2 `Rust/Cargo` 多 Crate 温热 `target/` 零重编复用（`--sandbox-exec --logical-cwd`）

`rustc`/`cargo` 会将工作区绝对路径（`CARGO_MANIFEST_DIR` 及 `.d` 依赖路径）哈希进 `target/debug/.fingerprint/`。一旦分支挂载路径改变，指纹即刻失效并触发全量重编（如 `layerfs-project#383` 记录的跨挂载路径下 `24–25` 个 crate 全量重编耗时 `8,847 ms`）。Steward 的 `linux-userns-bind` 沙箱将每个候选分支的 `OverlayFS` 根目录反向绑定回宿主的原规范路径 `--logical-cwd`（宿主冷编译基线 `351.8 ms`）：

| `Rust/Cargo` 三 Crate 增量编译场景 | OverlayFS 派生耗时 | `cargo check` 耗时 | 重编 Crate 数 | `upperdir` CoW 写入量 | 宿主 `target/` 零污染 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`0` 改动热缓存校验** | **`0.56 ms`** | **`7.84 ms`** | **`0` 个** | **`0.00 KB`** | `True`（`100%`） |
| **修改叶子 Crate（`app`）** | **`0.54 ms`** | **`20.74 ms`** | **`1` 个** | `36.37 KB` | `True`（`100%`） |
| **修改底层公共 Crate（`common_defs`）** | **`0.52 ms`** | **`38.64 ms`** | **`3` 个** | `94.17 KB` | `True`（`100%`） |

### 4.3 `AgentFS` 级 `60,000` 文件 `node_modules` 前端巨仓并发派生（`K = 4` 分支）

| 实测指标（`600` 包 × `100` 文件 = `60,000` 依赖文件，`K = 4`） | `Steward Copy`（`STEWARD_OVERLAY=off`） | `Steward OverlayFS`（`STEWARD_OVERLAY=auto`） | 提升幅度 |
| :--- | :---: | :---: | :--- |
| **一次性派生 `K = 4` 个隔离工作区** | `1,224.24 ms` | **`0.74 ms`** | **派生提速 `1,654×`** |
| **分支内完整可见全部 `60,000` 个依赖文件** | **`False`** *(触发 `50,000` 物理拷贝安全上限)* | **`True`（`100%` 内核 CoW 共享）** | 突破文件数上限且零拷贝 |
| **修改 `1` 个源码文件（`src/index.js`）快照提交** | `~140.0 ms` | **`0.65 ms`** | **提交提速 `215×`** |
| **首次写入前额外磁盘消耗** | `> 100 MB` *(若放开上限)* | **`0.00 KB`** | 零冗余落盘 |

---

## 五、套件 5：`O(1)` 有界内存流式大日志引擎基准（`tools/bench_large_logs.py`）

`v2.14.0` 之前，预览与检索大体积 `spill` 日志会整块读入内存，深行号 `read(offset, limit)` 每次从字节 `0` 线性重扫，且工作区与 `--read-dir` 挂载目录在 `grep` 时会静默跳过 `> 2 MiB` 的大文件。`steward/logstream.py` 将上述路径统一重构为 `64 KiB` 分块流式引擎（支持跨分块 ANSI SGR 颜色码剥离、UTF-8 边界拼接与 `old\rnew\r\r\n -> new` 延迟回车折叠），并配以全局硬上限 `<= 256 KiB` 的纯内存自适应稀疏行偏移 LRU 索引（在 `_bash_preview` 首遍流式截断时同步零成本预热）：

### 5.1 负载 A：`120.16 MiB` / `1,500,000` 行带 ANSI 颜色码的 EDA 静态时序日志（含 `5` 处稀疏违例块）

| 操作类型（`120.16 MiB` 日志） | `v2.14.0` 前（`v2.13.1`）耗时 / 峰值堆 | `v2.14.0`（`logstream`）耗时 / 峰值堆 | 实测收益与定性改进 |
| :--- | :---: | :---: | :--- |
| **`_bash_preview`（`8 KiB` 首尾截断 + 顺带预热索引）** | `~1,150 ms` / `> 120 MB` | **`859.8 ms` / `421.5 KB (0.41 MB)`** | **峰值堆直降 `> 290×`**，且单遍建好内存索引 |
| **`read`（`spill`，首次深跳 `offset = 1,200,000`）** | `~555 ms` / `~0.3 MB` | **`0.4 ms` / `290.4 KB (0.28 MB)`** | 直接命中 `_bash_preview` 预热索引，`O(1)` 瞬时定位 |
| **`read`（`spill`，连续 `20` 次随机深行号翻页）** | `11,102.6 ms` *(中位 `555 ms`)* | **总计 `4.7 ms`** *(中位 **`0.2 ms`**) / `382.1 KB`* | **多轮深偏移翻页提速 `2,362×`** |
| **`read`（`workspace`，冷跳 `1.2M` -> `20` 次热翻页）** | `~555 ms` -> `~11,100 ms` | **冷跳 `69.0 ms` -> `20` 次总计 `3.5 ms`** / `394.1 KB` | **工作区大日志热翻页提速 `3,170×`** |
| **`grep`（`spill` `120 MiB` 全文正则检索）** | `~980 ms` / `> 120 MB`（`5/5`） | **`479.1 ms` / `446.9 KB (0.44 MB)`**（`5/5`） | **峰值堆直降 `> 270×`**，速度提升 `2.0×` |
| **`grep`（`workspace` 单文件与 `--include "*.log"`）** | **`(no matches)`（`0 / 5`，`> 2 MiB` 被跳过）** | **`298.2–299.0 ms` / `286.5–287.3 KB`**（**`5 / 5`**） | **彻底消除工作区 `> 2 MiB` 大日志 `grep` 盲区** |
| **`grep`（`--read-dir` 只读挂载单文件与目录）** | **`(no matches)`（`0 / 5`，`> 2 MiB` 被跳过）** | **`297.3–305.6 ms` / `293.6–294.6 KB`**（**`5 / 5`**） | 支持最高 `512 MiB` 外部挂载报告流式秒级检索 |

### 5.2 负载 B（`64.85 MiB` `50` 万帧 `\r` 进度条流 + `63.97 MiB` 单行压缩网表 JSON）与负载 C（`2,000` 文件高频轮转）

| 极端流式与多文件轮转负载 | `v2.14.0` 前峰值堆 | `v2.14.0` 墙钟耗时 | `v2.14.0` 峰值堆（`tracemalloc`） | GC 后常驻堆内存 |
| :--- | :---: | :---: | :---: | :---: |
| **`64.85 MiB` `\r` 进度条（`500,000` 帧）`_bash_preview` / `read` / `grep`** | `194.68 MB` | **`15.5 / 6.2 / 7.1 ms`** | **`273.9 / 261.0 / 200.6 KB`（`0.20–0.27 MB`）** | `< 8 KB`（**内存降幅 `728×–994×`**） |
| **`63.97 MiB` 单行无换行 JSON `_bash_preview` / `read` / `grep`** | `128.13 MB` | **`22.4 / 19.7 / 29.7 ms`** | **`355.2 / 343.4 / 337.2 KB`（`0.33–0.35 MB`）** | `< 8 KB`（**内存降幅 `370×–389×`**） |
| **`2,000` 个日志文件（共 `261.7 MiB`）连续 `read + grep` 轮转淘汰** | 无上限累积 | **`1,383.5 ms`**（`391.6 + 991.9`） | **`307.9 KB`（`0.30 MB`）** | **`6.2 KB`（`0.006 MB`）** *(`16` 文件 LRU 封顶)* |

---

## 六、多实例并发 OS 物理内存（`smaps_rollup` PSS）与一键复现

通过 Linux `/proc/<pid>/smaps_rollup` 的 `Pss` 字段对挂载 `10,000` 文件仓库 `OverlayFS` 分支的实时 Steward 进程组进行物理内存计量：

- **单个活跃 Steward 会话（`Python` + `steward-kernel-bridge`）**：**`22.9 MB` PSS**（Python `20.7 MB` + 静态 Rust 内核桥 `2.2 MB`）。
- **单会话内开启 `K = 8` 条并发 `OverlayFS` 世界线（`10,000` 文件仓库）**：峰值合计 **`~39.0 MB` PSS**（折叠卸载后即回落至 `~23 MB`）。
- **`10` 个完全独立的 Steward 会话同时并发运行（同时挂载 `40` 条活跃 `OverlayFS` 分支）**：总物理内存仅 **`229.0 MB` PSS**（平均 `22.9 MB`/会话），尚不足主流 Node.js / `git worktree` CLI 单个子代理实例（常驻 `200–500 MB` RSS）的一半，同时保持 `append_only_rate = 1.0` 与 `--logical-cwd` 增量编译热缓存命中。

*（在 `deepseek-flash --effort low`、`STEWARD_OVERLAY=require` 下挂载 `15 MB` / `18` 万行 `--read-dir` STA 时序报告与 `5,000` 文件 `node_modules` 的实机端到端收尾压测中，`steward run --split --review`（`COMPLETE`、`APPROVED`、`5` 步、`0` 重试、`append_only_rate = 1.0`、总计 `27,331` tokens）与 `steward race -n 3 --recon`（`COMPLETE`、KV 缓存命中率 `84.61%`、`0` 残留临时目录）均一次通过。）*

### 在任意 Linux / WSL2 环境一键复现全部基准

```bash
cargo build --release -p steward-kernel-bridge
python3 tools/bench_overlay.py --json /tmp/steward-overlay-bench.json
python3 tools/bench_large_logs.py --json /tmp/steward-large-logs-bench.json
```
