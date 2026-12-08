# Steward

**面向长程软件工程与自举演进的因果快照编码微内核（Causal Snapshot Coding Microkernel）**

大多数编码 Agent 把状态管理堆进提示词与串行 Shell，跑得越久上下文越脏、重放账单越呈平方级膨胀。**Steward** 选择做减法：向模型**仅暴露 6 个极简纯文本工具**（`read`、`edit`、`write`、`glob`、`grep`、`bash`），而在水面之下由 **Rust 语义内核 + 零第三方依赖 Python 调度层** 确定性维护 **Bonsai 内容寻址快照树、SQLite 因果 DAG、零先验无盘盲审、两阶段投机竞速（`race`），以及绑定文件哈希的双上限认知折叠**。

模型只专注读码、改码与跑验证；快照、分支隔离、前缀缓存钉死、验证锁与因果回滚全部由微内核接管。

---

## 核心特性

- **极致 LLM 亲和的 6 工具表面**
  工具固定为 `read` / `edit` / `write` / `glob` / `grep` / `bash`，不让模型拼哈希、写状态信封或管分支号。原生支持 `read(..., outline=True)` 符号骨架速览、同折叠周期重复读取自动去重（`[Unchanged in context]`）、单文件多处 `edits` 与跨文件 `*** Begin Patch` 原子修改，以及**单轮并发工具合批执行**——直接砍掉单线程 Shell Agent 的 $O(N^2)$ 串行重放。
- **Rust Bonsai 快照树与毫秒级无盘分支**
  每轮工具批次自动落盘不可变快照（32 步关键帧 + 增量树、Racy-Git 纳秒级 `stat` 缓存、内容寻址去重 Zlib Blob）。`fork(carry_history=False, workspace=None)` 零磁盘拷贝即可派生隔离只读视图；Rust 侧按唯一 Blob 多核并行解压与必含字面量预筛（`grep_candidates`），在 **1,638 文件大仓上无盘 `grep` 仅需 3 次管道 RPC、耗时 `25.5 ms`**。
- **因果世界线分裂与坍缩（Worldline Split-Fold，`depth <= 1`）**
  拒绝「主/子 Agent 拟人派单 + 轮询 + 路径牢笼」：严守 6 工具不变量与 Byte-0 前缀同构，复杂跨模块任务到达正交奇点时原地分裂为 $K$ 条满血记忆平行世界线（默认自适应 5 文件 / 8 步唤醒，或 `--split` 首步开启，`--max-worldlines 0` 关闭），通过电平触发 WAR/RAW 因果总线无风暴同步共享文件分歧，收口时由 Rust `merge_trees` 执行 $K$-路 Myers 闭区间连通分量合流与前缀自由拓扑修复，零 `<<<<<<<` 标记落盘为 1 个主干坍缩节点，并在真实工作区完成全局验证与作者增量 `undo`。
- **零先验无盘盲审（`--review`）与先探路后竞速（`race --recon`）**
  - **独立无盘盲审**：作者收敛后自动派生无历史、无物理目录的只读审查分支，仅凭任务目标与不可变 `tree_diff` 审计补丁；收口轮通过 `tool_choice: "none"` 钉死工具定义，保持 **100% 前缀缓存追加率（`append_only_rate = 1.0`）**，检出缺陷自动 fork 修复闭环。
  - **共享探路 + 多路竞速**：`steward race --recon -n 3 --check "..."` 先在无盘主干共享定位代码并预热 KV Cache（跨候选分支绑定 `prompt_cache_key`），再分叉多路共享只读依赖的隔离工作树并行实现，仅把首个通过全部验证门禁的胜出增量写回宿主目录。
- **双上限认知折叠与 SHA-256 锚定不变量**
  - **注意力软上限（默认 `250K` tokens，显式配置 `--fold-tokens` 时按硬护栏 `80%` 联动）+ 硬窗口起飞前护栏**：日常在模型最佳注意力区间择机折叠（持有未决验证锁时自动留出 `+32K` 弹性收尾预算），请求发送前按配置硬上限确定性兜底，绝不截断当前用户指令。
  - **旁路认知交接 + 哈希锚定（Claims）**：旁路 `handoff` 通道零污染复用主分支缓存前缀，生成单行不可变折叠收据，并将已核实的代码不变量锚定到对应文件的 Bonsai Blob SHA-256；一旦后续外部命令改动底层文件，自动经 `inbox` 投递失效提醒。
- **硬验证收据锁（`--check`）、因果回滚（`undo`）与自举演进**
  绑定 `--check` 后，微内核按最新快照树哈希核验测试收据（Receipt），未通过前拒绝标记 `COMPLETE`。支持一键回滚历史节点（`steward undo`）、导出单文件离线 HTML 飞行记录仪（`steward trace --html`）及接入编辑器 ACP 协议（`steward acp`）。Steward 自身的双上限认知折叠、跨 PID 命名空间租约与 Rust 无盘批量 `grep` 均由 Steward 自举实现并通过自身盲审。

---

## 实测开销与基准表现

以下数据来自受控线缆台账与真实工程仓库遥测（深度设计复盘见 [**Steward 开发手记：All Context You Need; All Attention You Need**](docs/engineering-notes.md)，全量账单见 [实测与基准报告](docs/benchmarks.md) 与 [跨模型×跨底座受控评测](docs/benchmark-cross-harness-3051c4d.md)）。

### 1. 同模型同仓库实战账单：Steward 自举（含无盘盲审）vs 通用单流 Shell Agent

对比模型均为 **`gpt-6.2-astra`（Responses API）**；**等效计费单位**按主流缓存定价权重 `1× 未缓存输入 + 0.1× 缓存输入 + 4× 输出`（单位：Token）折算：

| 运行方式与真实工程任务 | 推理档位 | 请求数 / 工具调用 | 总输入 | 缓存命中率 | 未缓存输入 | 总输出 | **等效计费单位** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Codex CLI**：Steward 核心统一精炼实现（不含独立盲审） | `xhigh` | 76 / 74 | 9.41M | 95.3% | 444.9K | 51.3K | **1,547K** |
| **Codex CLI**：Steward 提交区间独立代码审查 | `high` | 88 / 81 | 15.77M | 95.4% | 723.1K | 29.2K | **2,344K** |
| **Codex CLI**：`SeLis`（1,638 文件）3 笔提交独立盲审 | `xhigh` | 61 / 60 | 11.86M | 93.0% | 831.8K | 27.2K | **2,044K** |
| **Steward 自举 1**：5+1 项压测缺陷加固（**含盲审 + 自动修复**，9 文件） | `xhigh` | 37 / 117 | 2.31M | 79.3% | 478.9K | 24.1K | **759K** |
| **Steward 自举 2**：双上限认知折叠与锚定认领（**含盲审 + 自动修复**，4 文件） | `xhigh` | 32 / 88 | 1.86M | 90.6% | 175.8K | 23.0K | **437K** |
| **Steward 自举 3**：跨 Rust/Python 无盘批量 `grep`（**含盲审**，8 文件） | `xhigh` | **24 / 83** | **0.94M** | 88.2% | **111.0K** | **13.1K** | **246K** |
| **Steward 三次自举总计**（3 次实现 + 3 次无盘盲审 + 2 次返修，21 文件） | `xhigh` | 93 / 288 | **5.12M** | 85.0% | 765.7K | 60.2K | **1,441K** |

- **三次全闭环自举总成本 < 对照组单跑一次同级实现**：Steward 靠单轮并发工具合批（24 次请求完成 83 次工具调用）与紧凑上下文底座（单步均值 `39K ~ 62K` vs 对照组峰值 `192K ~ 319K`），使单次跨 Rust/Python 改造的等效账单降至对照组的 **约 1/6（`246K` vs `1,547K`）**。
- **高表观缓存命中率不等于省钱**：70+ 轮串行重刷 200K 上下文即便命中 95% 缓存，仅 `0.1×` 缓存过路费便高达 `900K ~ 1,500K` 等效单位，超过 Steward 含独立盲审在内的整场总开销。

### 2. 关键内核机制微基准（`SeLis` 1,638 文件 Rust + TypeScript 仓库）

| 评估维度 | 实测表现 |
| :--- | :--- |
| **无盘快照批量 `grep`（`grep_candidates`）** | 跨进程管道调用从 **1,639 次降至 3 次**，全仓唯一 Blob 去重并行预筛耗时 **`25.5 ms`** |
| **跨阶段前缀缓存钉死（`tool_choice: "none"`）** | 45 步实现 + 盲审 + 续跑修复连续两轮保持 **`append_only_rate = 1.0`**，续跑缓存命中率达 **`96.39%`** |
| **投机竞速（`steward race`）** | 3 候选并行实现复杂分页渲染优化，16 步 / 39 次请求内产出通过门禁的胜出补丁，缓存命中率 **`85.58%`** |

---

## 三层架构

```text
crates/
  steward-kernel/         纯语义内核：因果事件模型、忽略规则、Myers/Bonsai Diff、SHA-256
  steward-kernel-sqlite/  持久化存储引擎：Bonsai 关键帧/增量快照树、去重压缩 Blob、SQLite 因果账本
  steward-kernel-bridge/  常驻单连接 JSONL 管道桥接进程（零网络、零外部副作用）

steward/                  Python 零第三方依赖微内核
  tools.py                6 个纯文本工具（含符号 outline、多处/跨文件 edit、无盘批量 grep）
  llm.py                  Responses / Chat 双协议 SSE 客户端、缓存组路由与工具前缀钉死、Token 计量表
  loop.py / worldline.py  工具分段并发屏障、因果世界线分裂坍缩与 WAR/RAW 总线、双上限认知折叠、验证收据锁
  workflows.py            run_probe、blind_review、solve_with_review、speculative_race (--recon)
  cli.py / acp.py / trace.py  命令行入口、交互式 REPL、ACP 编辑器服务、离线 HTML 飞行记录仪

agent_runtime/            确定性进程执行底座
  process.py / batch.py   进程组隔离、超时取消、SIGTERM → SIGKILL 清理契约与 BatchRunner 并发屏障
```

---

## 快速上手

### 1. 环境准备与构建

要求 **Python >= 3.12** 与 **Rust 工具链**（运行时 Python 层零第三方库依赖）：

```bash
# 编译 Rust 语义内核桥接二进制
cargo build --release -p steward-kernel-bridge

# 配置凭据池 Profile（支持 OpenAI Chat Completions 与 Responses 协议）
./bin/steward config --profile work \
  --base-url https://api.openai.com/v1 \
  --api-key "$STEWARD_API_KEY" \
  --set-default

# 按需拉取上游模型并在原生方向键 TUI 中勾选白名单（自动推断 responses 协议与每模型思考档位）
./bin/steward config --profile work --discover

# 查看脱敏配置或连通性校验
./bin/steward config --show
./bin/steward config --check
```

`--permissions`（也可用 `STEWARD_PERMISSIONS`、profile 或 REPL 的 `/permissions` 设置）控制文件工具和工具集：

| 模式 | 文件访问 |
| --- | --- |
| `read-only` | 只有 `read`、`glob`、`grep`；限工作区内非符号链接的文件及会话 spill。 |
| `workspace-write`（默认） | 显式读取可访问宿主文件（包括 `~/` 和依赖链接）；`edit`、`write` 只能写工作区，拒绝符号链接。 |
| `full-access` | 额外允许显式写工作区外的普通文件，不替换符号链接。竞速候选自动降为 `workspace-write`。 |

无盘审查和探查始终只读快照及 spill。可写模式的 `bash` 以宿主进程权限运行；文件工具的路径检查不是 shell 沙箱。如需限制命令的文件或网络访问，请使用外部 OS 沙箱。

### 2. 常用工作流

```bash
# 单任务执行 + 硬验证门禁 + 零先验无盘盲审（跨模块大任务默认自适应唤醒世界线分裂）
steward run --cwd /path/to/repo \
  --check "pytest -q" \
  --review \
  "修复分页边界越界问题并补充回归测试"

# 跨多模块改造：首步即开放因果世界线分裂（先串行改公共接口，再并行合流各子模块）
steward run --cwd /path/to/repo \
  --split --max-worldlines 4 \
  --check "pytest -q" \
  "扩展协议核心数据结构，并同步更新 CLI、ACP 服务与测试套件"

# 先无盘共享探路预热缓存，再分叉 3 路隔离工作树并行竞速
steward race --cwd /path/to/repo \
  --recon -n 3 \
  --check "cargo test --workspace" \
  "消除通道关闭时的偶发死锁"

# 在同一会话开启全新独立任务（边界确定性折叠旧上下文并重置验证锁）
steward run --cwd /path/to/repo -c --new-turn "更新 CLI 参数说明文档"

# 独立盲审 / 查看状态与快照 Diff / 一键因果回滚 / 导出离线 HTML 飞行记录仪
steward review --cwd /path/to/repo
steward status --cwd /path/to/repo
steward diff   --cwd /path/to/repo
steward undo   --cwd /path/to/repo
steward trace  --cwd /path/to/repo --html /tmp/steward-trace.html
```

不带提示词直接运行 `steward` 可进入交互式 REPL（内置 `/review`、`/diff`、`/status`、`/undo`、`/new`、`/model`、`/effort`），或通过 `steward acp` 以 stdio 模式接入支持 Agent Client Protocol 的编辑器。

### 3. 测试与离线自检

```bash
# Rust 内核单元测试 + 管道协议集成测试
cargo test

# Python 微内核全量离线测试
.venv/bin/python -m pytest -W error -q

# 端到端离线闭环自检（作者 -> 无盘盲审 NEEDS_FIX -> 分叉修复 COMPLETE）
.venv/bin/python benchmarks/verify_v2_selis23.py --fake
```

---

## 文档导航

- [交互式操作手册（单文件离线 HTML）](docs/manual.html)：零外部依赖工作台，含即时搜索、交互式命令拼装器、TUI 配置指引与 ACP 前端接入全景。
- [Agent / LLM 机器契约（`llms.txt`）](llms.txt)：极高信噪比结构化规格，供外部 Agent 零幻觉调用与集成 Steward。
- [ACP v1 协议与外部宿主隔离契约](docs/acp-contract.md)：标准 ACP 生命周期、`_meta.reasoningEfforts` 每模型滑块联动、2-Meta-Tool 外围桥与 5 个 `_steward/*` 因果原语。
- [开发手记：All Context You Need; All Attention You Need](docs/engineering-notes.md)：双上限折叠、无盘盲审与前缀缓存工程复盘。
- [实测与基准报告](docs/benchmarks.md)：同模型跨框架实战账单拆解、无盘微基准与历史对照摘要。
- [Rust 语义内核契约](docs/rust-kernel-contract.md)：Rust/Python 边界职责与 JSONL 桥接协议。
- [执行层语义](docs/runtime.md)：`state` / `cleanup` / `returncode` 三元组、进程组隔离与清理保证。
- [微内核架构蓝图](docs/v2-microkernel-blueprint.md) 与 [历史演进索引](docs/HISTORICAL.md)：早期阶段设计与 A/B 实验归档。

## 许可证

Copyright 2026 herenfor. 本项目采用 [Apache License 2.0](LICENSE) 开源许可协议。
