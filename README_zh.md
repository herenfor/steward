# Steward

[English](README.md) | **简体中文**

> **All Context You Need; All Attention You Need.**
> 面向长程软件工程与自举演进的**因果快照编码微内核**（Causal Snapshot Coding Microkernel）
> `v2.9.0` · `Apache-2.0` · `Python >= 3.12（零第三方运行时依赖）` · `Rust Bonsai + SQLite` · `ACP v1`

大多数编码 Agent 把状态管理堆进提示词、聊天轮询与串行 Shell，任务越长上下文越脏、重放账单越呈平方级膨胀。**Steward** 选择做极致的减法：向模型**永远只暴露 6 个纯文本物理工具**（`read`、`edit`、`write`、`glob`、`grep`、`bash`），而在水面之下由 **Rust 语义内核 + 零 PyPI 依赖 Python 调度层** 确定性维护 **Bonsai 内容寻址快照树、SQLite 因果 DAG、因果世界线分裂与坍缩（`Split-Fold`）、双水位工作集折叠、零先验无盘盲审与投机竞速（`race`）**。

模型只专注读码、改码与跑验证；快照隔离、Byte-0 前缀缓存钉死、三路行级合并、验证收据锁与因果回滚全部由微内核接管。

---

## 个人开发者安装

使用 Python 3.12+ 和 Bash，下载适用于 Linux x86_64/aarch64 或 macOS arm64/x86_64 的[预构建发行版](https://github.com/herenfor/steward/releases)。**Windows 用户请在 WSL2 内安装并运行 Linux 版**；原生 Windows 缺少必需的 POSIX 文件和进程组操作。不需要检出源码、安装 Rust 工具链或下载 PyPI 依赖。

- **归档包：** 解压对应的 `.tar.gz` 并运行 `./install.sh`，默认安装到 `$HOME/.local`，请将其 `bin` 目录加入 `PATH`。可用 `--prefix DIR` 更改路径，`--skill antigravity|claude|codex|all` 安装配套技能，或用 `--no-doctor` 跳过诊断。
- **远程安装：** `curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh` 会选择对应发行包，按 `SHA256SUMS` 校验后再解压。
- **Wheel：** 激活 Python 虚拟环境后，在对应 wheel 所在目录执行 `python -m pip install --no-index --no-deps ./steward-*.whl`。

`steward doctor --output json` 离线检查 Python、Bash、内核桥接程序和状态目录，不输出 API 密钥。`platform` 项检查 `dir_fd`、禁止跟随符号链接的文件操作、文件锁和进程组；缺少必需能力时退出码为 1。通过 Linux `/proc` 发现逃逸进程是可选增强。跨系统共享源码时，可将 `STEWARD_KERNEL_BIN` 指向匹配当前系统和 CPU 的可执行桥接程序。未配置模型不算运行时故障，可运行 `steward config` 完成配置。

## 核心特性

- **死守 6 工具不变量与高吞吐单轮合批**
  工具表面永久固定为 `read` / `edit` / `write` / `glob` / `grep` / `bash`，不引入 `spawn_agent` / `poll` 等管理学伪工具。原生支持 `read(..., outline=True)` 符号骨架速览、零 PyPI 依赖统一多模态 `read`（静态图片缩放与 `1:1` `crop` 局部放大、GIF/FFmpeg 视频时间戳故事板网格与区间下钻、原生 WAV/FFmpeg 音频声学指标与波形/STFT 频谱图，以及 `mcp_call` 图片直通，全程以 `blobs.db` 哈希指针落盘零膨胀）、同折叠周期重复读取自动去重（`[Unchanged in context]`）、单文件多处 `edits` 与跨文件 `*** Begin Patch` 原子修改，以及只读工具单轮并发合批执行——直接砍掉单线程 Shell Agent 的 $O(N^2)$ 串行重放。
- **Rust Bonsai 快照树与毫秒级无盘分支**
  每轮工具批次自动落盘不可变快照（32 步关键帧 + 增量树、Racy-Git 纳秒级 `stat` 缓存、内容寻址去重 Zlib Blob）。`fork(carry_history=False, workspace=None)` 零磁盘拷贝派生隔离只读视图；Rust 侧按唯一 Blob 多核并行解压与必含字面量预筛（`grep_candidates`），在 **1,638 文件大仓上无盘 `grep` 仅需 3 次管道 RPC、耗时 `25.5 ms`**。
- **因果世界线分裂与坍缩（Worldline Split-Fold，`depth <= 1`）**
  跳出「主/子 Agent 自然语言派单 + 轮询 + 悲观路径锁」陷阱：复杂跨模块任务在主干串行落盘公共底座后，通过行首尾块控制指令 `STEWARD_SPLIT: [...]` 原地分裂为 $K$ 条 Byte-0 100% 同构的满血记忆平行世界线（默认触及 ≥ 5 文件或 ≥ 8 步自适应唤醒，或 `--split` 首步开启）。并发期经双槽防抖 WAR/RAW 电平总线静默同步共享文件分歧；坍缩期由 Rust `merge_trees` 执行 **$K$-路 Myers 闭区间连通分量行级合流与前缀自由拓扑修复**，零 `<<<<<<<` 脏标记落盘为主干上的 **1 个坍缩账本节点**（`200K+` 局部试错噪音随临时分支蒸发，维持 `append_only_rate = 1.0`）。
- **4 段因果工作集折叠（`180K / 250K` 迟滞带）与 SHA-256 锚定不变量**
  在 `[180K, 250K)` 黄金迟滞带仅于自然相位边界折叠，生成零重叠的 **Markov 四段因果回执**（`:handoff` 语义交接 + Bonsai 实况增量/探路索引 + 去重命令收据 + Blob SHA-256 锚定 `CLAIM`），文件一旦被外部修改即刻触发失效提醒。
- **零先验无盘盲审（`--review`）、投机竞速（`race --recon`）与三树因果回滚（`undo`）**
  - **独立无盘盲审**：作者收敛后派生零历史、零物理目录的只读审查分支审计 `tree_diff`，`NEEDS_FIX` 自动分叉修复。
  - **共享探路 + 多路竞速**：`steward race --recon -n 3 --check "..."` 先无盘读码，再让三个隔离候选从相同的上下文开始并行实现。每个候选用自己的 `branch_id` 生成独立的 `prompt_cache_key`，代理通过 `X-Steward-Parent-Branch` 识别父分支并进行亲和路由。仅发布首个通过全部校验的候选增量。
  - **三树分离（`B, M, P`）、外部不可逆因果轴 `S = (T, E)` 与诚实 `undo`**：区分分裂基线树 `B`、作者合成树 `M` 与宿主实时树 `P`；`steward undo` 在 `worldline` 坍缩与 `race` 胜出发布两条路径上统一仅逆转作者增量 `M -> B`，**绝不误删用户在编辑器中并发保存的无关文件**。一旦发生不可逆外部副作用（MCP、`dsbot` 或 `full-access` 工作区外写入），内核先落盘写前意图（`steward.effect.intent`）并推进 `(tree_id, effect_id)` 因果屏障；`undo` 默认拒绝静默部分回滚，仅在显式指定 `--workspace-only`（ACP `workspaceOnly: true`）时恢复文件并写入残余屏障，彻底阻断旧 `PASS` 回执复活。
- **快照外置只读参考空间、无盘查册坍缩与 Domain Pack Contract v1（`--read-dir` / `--pack` / `--probe`）**
  不增加第 7 个模型工具、不污染 Bonsai 快照库，即可挂载百兆级外部参考手册、硬件 SDK 与零成本静态校验器：Layer 1（`--read-dir`）以严格 S1 `O_NOFOLLOW` 全模式穿透读写/只读/无盘/世界线/竞速分支；Layer 2（`STEWARD_PROBE: [...]`）在 `workspace=None` 上派生共享提示词前缀、各用独立缓存键的无盘只读查册分支，翻阅万页手册后仅将精炼契约卡坍缩回主干；Layer 3 & 4（`pack.json` / `steward.pack.v1`）以极薄宏串联 `llms.txt` 路由、解释器隔离的 `<pack>/bin` 注入与带 `[DOC] <canon>#Lstart-Lend` 行号指针的 `--check` 校验器。
- **限定范围的快照外写入（`--write-dir`）**：可重复指定已存在的工作区外目录，也可通过 `config.json` 的 `write_dirs` 或 ACP 的 `writeDirs` 授权。各模式均可读取和搜索，只有可写主干能执行 `edit`/`write`，世界线分片与竞速候选不可写入。变更不进入 Bonsai 快照，`steward status --output json` 通过 `external_files_changed` 单独报告。
- **外围标准 MCP Client 总线、能力作用域审批与开放 OAuth 2.1 金库（`steward mcp`）**
  在 CLI（`steward mcp`）与 ACP（`mcpServers`）统一接入标准 `stdio` 与 `Streamable HTTP` MCP 服务，同时死守 Byte-0 前缀缓存不变性：绝不把远端工具目录展开进顶层 `tools=[...]`，仅暴露字节恒定的 `mcp_list` / `mcp_call` 双元工具，超大返回自动走 `spill_output` 落盘防爆窗，非幂等 HTTP `tools/call` 禁止断连与 `404` 自动重放，`stdio` 子进程清洗敏感环境变量并纳入 `reap` 进程账本围栏。ACP `accept-edits` 下审批按 `(authority, operation, scope)` 三元组精准缓存（`scope: null` 单次强审移除 `allow_always`），`STEWARD_SPLIT` 与 `race` 分支统一拦截全部 `Write.EXTERNAL` 副作用。动态 OAuth 2.1 令牌（RFC 9728 / RFC 8414 / RFC 7591 动态注册 / PKCE `S256` / RFC 8707 `resource` / RFC 8628 设备码 / 跨进程单飞刷新）独立存放于 `0600` 锁保护的 `<state_dir>/auth.json`（`steward.auth.v1`），与静态 `config.json` 物理隔离，对文件工具与 Bonsai 快照完全不可见。
- **三层扩展与服务生命周期**
  用前台 `bash` 执行 Domain Pack 校验器，用会话托管的 `stdio` MCP 复用工具进程。常驻服务由外部独立托管，第三层（Tier 3）Python `TaskSpec` 只负责调用，修改服务状态须声明 `Write.EXTERNAL`。`RoutedTools(base, split_writes=True)` 在 `<prefix>_help` 和 `<prefix>_call` 之外增加 `<prefix>_write`，用于写入或需要审批的操作。工厂固定各分支的声明，执行仍受目标工具权限约束。
- **保留收据的输出预览**
  `bash` 和路由调用的 8 KiB 预览为 `[exit code: N]` 预留空间。可按提示用 `read` 或 `grep` 查看完整日志。Python 嵌入方可以通过 `Tools.bash_hint` 追加独立的上下文建议，不改写工具输出、收据或日志。
- **原生 ACP v1 服务与多凭据池方向键 TUI**
  `steward config --discover` 提供纯标准库备选屏方向键 TUI，按需嗅探 `/models` 协议与三层思考档位并写入本地白名单；`steward acp` 零网络阻塞启动，支持 `<profile>/<model>` 多池切换、`_meta.reasoningEfforts` 每模型独立思考滑块联动、`_session/steering` 中途转向及 `ds-bot` 2-Meta-Tool 隔离桥接。

---

## 实测开销与系统足迹

完整系统与实证研究见 [Steward v2.8.0 实证研究报告](docs/empirical-study-v2.8.zh.md)（[English](docs/empirical-study-v2.8.md)）；工程复盘见 [Steward 开发手记：All Context You Need; All Attention You Need](docs/engineering-notes.md)，完整账单见 [实测与基准报告](docs/benchmarks.md) 与 [跨模型×跨底座受控评测](docs/benchmark-cross-harness-3051c4d.md)。

### 1. 同模型同仓库实战账单：Steward 自举（含无盘盲审）vs 通用单流 Shell Agent

受控对比均使用**同一前沿 Responses API 模型**；**等效计费单位**按主流缓存定价权重 `1× 未缓存输入 + 0.1× 缓存输入 + 4× 输出`（单位：Token）折算：

| 运行方式与真实工程任务 | 推理档位 | 请求数 / 工具调用 | 总输入 | 缓存命中率 | 未缓存输入 | 总输出 | **等效计费单位** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Codex CLI**：核心统一精炼实现（不含独立盲审） | `xhigh` | 76 / 74 | 9.41M | 95.3% | 444.9K | 51.3K | **1,547K** |
| **Codex CLI**：提交区间独立代码审查 | `high` | 88 / 81 | 15.77M | 95.4% | 723.1K | 29.2K | **2,344K** |
| **Codex CLI**：`SeLis`（1,638 文件）3 笔提交独立盲审 | `xhigh` | 61 / 60 | 11.86M | 93.0% | 831.8K | 27.2K | **2,044K** |
| **Steward 自举 1**：5+1 项压测缺陷加固（**含盲审 + 自动修复**，9 文件） | `xhigh` | 37 / 117 | 2.31M | 79.3% | 478.9K | 24.1K | **759K** |
| **Steward 自举 2**：双上限认知折叠与锚定认领（**含盲审 + 自动修复**，4 文件） | `xhigh` | 32 / 88 | 1.86M | 90.6% | 175.8K | 23.0K | **437K** |
| **Steward 自举 3**：跨 Rust/Python 无盘批量 `grep`（**含盲审**，8 文件） | `xhigh` | **24 / 83** | **0.94M** | 88.2% | **111.0K** | **13.1K** | **246K** |
| **Steward 三次自举总计**（3 次实现 + 3 次无盘盲审 + 2 次返修，21 文件） | `xhigh` | 93 / 288 | **5.12M** | 85.0% | 765.7K | 60.2K | **1,441K** |

### 2. 微内核资源占用与延迟实测（Linux `smaps_rollup` / `SeLis` 1,638 文件大仓）

| 维度 | 实测数据 |
| :--- | :--- |
| **体积与运行时依赖** | Rust `steward-kernel-bridge` strip 后 **`3.25 MB`**（Linux 发行版采用纯静态 `musl` 链接，零动态库依赖）+ Python 标准库层 **`~580 KB`**，**零 PyPI / NPM 依赖** |
| **物理内存（PSS）** | 空载 `steward acp` **`20.5 MB`**；单活跃会话 **`24.8 MB`**；**10 并发会话总计仅 `35.3 MB`（摊薄 `3.53 MB/会话`）** |
| **核心操作延迟** | ACP 冷启动握手 `80.6 ms`；`session/new` 快照建库 `16.9 ms`；1,638 文件无盘 `grep` **`25.5 ms`**；30 MB 会话库投影 `2.3 ms` |
| **前缀不可变性** | 明文 CoT（DeepSeek Chat）与不透明推理项（Responses API）跨世界线分裂坍缩全程保持 **`append_only_rate = 1.0`** |

### 3. 外部社区独立同题 A/B 实测（源自 [GitHub Issue #2](https://github.com/herenfor/steward/issues/2)，由 [`@Gu995`](https://github.com/Gu995) 贡献）

| 严格同模型受控对照（统一 `deepseek-flash` `high`） | Steward 实测表现 | 对照组 Agent 表现 | 实测收益 |
| :--- | :--- | :--- | :--- |
| **纯微内核 3 题多文件盲测**（原生 `steward run` 固定 6 工具 vs `DSH`，含 17 项退出后隐藏对抗测试） | **`3/3`（隐藏 `17/17`）** · 首步基座 `2,338` tok · `54` 步 / `76` 次调用 · **总吞吐 `1.14M`** · `append_only_rate = 1.000` · **Rust 桥+工具总开销仅 `1.27%~1.31%`** | `3/3`（隐藏 `17/17`） · 首步基座 `4,549` tok · `56` 步 / `88` 次调用 · 总吞吐 `1.45M` | **静态前缀 `-48.6%` · 总吞吐 `-21.7%`** *(自发多写 2.9× 单测/模糊测试)* |
| **65nm CMOS 反相器全流程 6 里程碑**（RHEL 7.9 + NFS + LSF，受控 `steward` MCP vs 自由 Shell 手搓脚本；产线 53~86 步长程缓存命中 **`95.7%~97.5%`**） | **`6/6` 签核完赛（`450.3s`）** · `51` 步 / `75` 次调用（一次成功率 `94.7%`） · **总吞吐 `4.40M`** | `1,200.8s` 超时强杀（`rc=1`，残留 9 个孤儿进程） · `197` 步 / `211` 次调用 · 总吞吐 `31.24M` | **提速 `>= 2.67×` · 总吞吐下降 `85.9%`（`7.10×`）** |
| **`v2.4.0` 纯微内核千步级真实代码库重构自举**（CentOS 7.7 `glibc 2.17` 静态 `musl` 桥，16 轮 `run` + `-c` 续跑，仅 6 核心工具） | **重构 `50` 个文件（`+17,078 / -809` 行，新增 `273` 单测，`794/794` 全绿）** · `1,064` 步 / `1,249` 次调用 · `5,417.5s`（`5.09s/步`） · **输入 `134.43M`（命中 `131.00M`）** | *(单基座大规模长程产线遥测)* | **综合 KV 缓存命中率 `97.45%`（峰值 `98.78%`，新增未缓存仅 `~3.22K/步`） · `0` 崩溃/锁错/重试** · [完整明细](docs/benchmarks.md) |

---

## 三层架构

```text
crates/
  steward-kernel/         纯语义内核：因果事件模型、忽略规则、Myers K-路行级 Diff/Merge、SHA-256
  steward-kernel-sqlite/  持久化引擎：Bonsai 关键帧/增量树、merge_trees 拓扑合流、Zlib Blob、SQLite 因果账本
  steward-kernel-bridge/  常驻 JSONL 管道桥接进程，支持共享 blob 存储

steward/                  Python >= 3.12 零第三方依赖微内核
  tools.py                6 个纯文本工具（符号 outline、多处/跨文件 edit、无盘批量 grep）
  llm.py                  Responses / Chat 双协议 SSE 客户端、分支独立缓存键与工具前缀钉死、Token 计量表
  loop.py / worldline.py  分段并发屏障、因果世界线分裂坍缩、无盘查册坍缩与 WAR/RAW 总线、双水位折叠、验证收据锁
  packs.py / paths.py     快照外置 ReadMount（S1 O_NOFOLLOW）、ExecutionPolicy 与 steward.pack.v1 打包宏加载器
  mcp.py / auth.py        外围 MCP Client 总线（stdio + Streamable HTTP，固定 mcp_list/mcp_call）与 OAuth 2.1 金库
  workflows.py            run_probe、blind_review、solve_with_review、speculative_race (--recon)
  cli.py / acp.py / trace.py  CLI 入口、原生方向键 TUI 配置器、交互式 REPL、ACP v1 服务、离线 HTML 飞行记录仪

agent_runtime/            确定性进程组执行底座
  process.py / batch.py   进程组隔离、超时取消、SIGTERM -> SIGKILL 清理契约与 BatchRunner 并发屏障
```

---

## 快速上手

### 1. TUI 模型池配置

安装发行版后直接使用 `steward`。若从源码检出运行，请先执行 `cargo build --release -p steward-kernel-bridge`，再将示例中的 `steward` 替换为 `./bin/steward`。

```bash
# 配置 API 凭据池 Profile（支持 OpenAI Chat Completions 与 Responses 协议）
steward config --profile work \
  --base-url https://api.openai.com/v1 \
  --api-key "$STEWARD_API_KEY" \
  --set-default

# 打开纯标准库方向键 TUI：按需拉取 /models、嗅探 responses 协议与每模型思考档位并勾选白名单
steward config --profile work --discover
steward config --show
```

### 2. 常用工作流与 ACP 编辑器接入

```bash
# 单任务执行 + 硬验证门禁 + 零先验无盘盲审（跨模块大任务默认自适应唤醒世界线分裂）
steward run --cwd /path/to/repo \
  --check "pytest -q" \
  --review \
  "修复分页边界越界问题并补充回归测试"

# 跨多模块大工程：首步开启因果世界线分裂（主干先串行落盘公共接口，再并行合流各子模块）
steward run --cwd /path/to/repo \
  --split --max-worldlines 4 \
  --check "pytest -q" \
  "扩展协议核心数据结构，并同步更新 CLI、ACP 服务与测试套件"

# 单点硬骨头攻坚：先无盘探路，再由 3 路隔离工作树共享探路结果并行竞速
steward race --cwd /path/to/repo \
  --recon -n 3 \
  --check "cargo test --workspace" \
  "消除通道关闭时的偶发死锁"

# 挂载外部只读参考手册或 Domain Pack（自动开启无盘查册坍缩与静态校验器闭环）
steward run --cwd /path/to/repo \
  --pack /opt/packs/sta-tcl \
  "更新时序约束并通过 sta-lint 校验"

# 盘点只读技能包，外部目录只列出、不自动授权；注册、启用、停用、移除均不修改源文件
steward skill list --cwd /repo --discover-external --output json  # steward.skills.v1
steward skill add docs /opt/skills/docs --disabled
steward skill enable docs
steward run --cwd /repo --skill docs "阅读 SKILL.md 并检查示例"  # 或 --no-skills
steward skill disable docs
steward skill remove docs

# 接入外部 MCP 服务（stdio 或 Streamable HTTP + 开放 OAuth 2.1）并按需开关挂载
steward mcp add docs --url https://mcp.example.com/mcp
steward mcp login docs --no-browser
steward mcp list --output json
steward run --cwd /path/to/repo --mcp docs "查询远端 Schema 并更新 client.py"

# 审查 / 状态 / 快照 Diff / 保留宿主并发修改的因果回滚 / 崩溃孤儿进程收割 / 离线 HTML 飞行记录仪
steward review --cwd /path/to/repo
steward status --cwd /path/to/repo
steward diff   --cwd /path/to/repo
steward undo   --cwd /path/to/repo
steward reap   --session <id> --output json
steward trace  --cwd /path/to/repo --html /tmp/steward-trace.html
```

接入 **Zed / `ds-bot`** 等支持 Agent Client Protocol v1 的客户端，只需配置 stdio 启动命令 `steward acp`：

```json
{
  "name": "Steward",
  "command": "steward",
  "args": ["acp"]
}
```

> **跨平台 / 远端 `ssh -T` 与共享 NFS 机房接入要点**：ACP 协议直接复用 `stdout`/`stdin` 传输单行 JSON-RPC 帧——远端启动时务必禁用伪终端（`ssh -T`），并在包装脚本中将登录初始化噪音重定向至 `stderr`（如先 `exec 3>&1`，初始化输出 `>&2`，最后 `exec steward acp <&0 >&3`），防止 shell profile 横幅或交互提示污染 `stdout`/`stdin`。在共享 NFS/Lustre/GPFS/CIFS 机房中，SQLite 自动降级为 `DELETE` 日志、`STEWARD_BLOB_STORAGE=auto` 自动选用自包含单文件 `inline` 胶囊、`STEWARD_STAT_CACHE=auto` 对网络盘工作区自动跳过跨机 `stat_cache` 复用，且 `live.json` 记录 `host_id` 防止跨机误收割；设置 **`STEWARD_STORE_DIR`** 指向节点本地盘即可只将热存储域（`sessions/blobs/spill/runs`）迁往本地 NVMe 吃满 `WAL` 并发，同时保留跨节点共享的 `config.json` 与 `auth.json`。`status`/`diff`/`trace`/`session/list` 均走纯只读桥接（`--read-only`，零写 `live.json` 与 DB），支持异机无损巡检；`steward gc` 全程委派静态 Rust 桥执行（零宿主 Python `sqlite3` 依赖，原生兼容 RHEL 7）。

### 3. 硬抢占、带外进程收割与本地因果头

- **抗 `SIGKILL` 进程组台账与带外收割（`steward reap`）**：每个 `bash` 进程组与桥接进程在启动前都会原子落盘至 `sessions/<root>.live.json`。当外层被 `kill -9` 或宿主异常崩溃时，执行 `steward reap --session <id> --output json`（`steward.reap.v1`）即可按身份校验清剿残留进程组（Linux 下同步扫描 `AGENT_RUNTIME_TOKEN` 追杀 `setsid` 逃逸孙进程），待严格确认 `fenced: true` 后再将 `RUNNING` 分支恢复为 `INCOMPLETE`。`--all` 自动跳过存活会话；`--force` 强杀存活会话与三路回滚 `--undo` 仅允许针对单一会话执行。
- **ACP 会话内抢占（`_steward/reap`）与 `stdin` 断管看门狗**：对打开中的 ACP 会话，调用 `_steward/reap` 可立即升级终止卡死子进程（`SIGTERM` → `SIGKILL`）并可选回滚改动，同时保持桥接库连接不断开；关闭 `steward acp` 的 `stdin` 管道会触发有界停机及独立 3.5 秒 `SIGKILL` 兜底看门狗，取消模型请求则会立刻关断底层流式 Socket 止损。
- **本地回环因果头**：面向 `127.0.0.1`、`localhost`、`::1` 的代理请求默认附带 `X-Steward-Session`、`X-Steward-Branch`、`X-Steward-Parent-Branch` 与 `X-Steward-Role`，便于本地租约截断与缓存路由；外网公有端点默认零附加头，仅在显式设置 `STEWARD_CAUSAL_HEADERS=1` 时开启。

### 4. 离线测试套件

```bash
cargo test
.venv/bin/python -m pytest -W error -q
```

---

## 文档导航

- [交互式操作手册（`docs/manual.html`）](docs/manual.html)：100% 离线单文件 HTML 工作台，含即时搜索、交互式命令拼装器、并发范式选型表与架构图解。
- [Agent / LLM 机器契约（`llms.txt`）](llms.txt)：由自省单测锁死零漂移的高密度技术规格，供外部 Agent 直接加载。
- [ACP v1 协议契约（`docs/acp-contract.md`）](docs/acp-contract.md)与[集成示例](docs/acp-integration.md)：`_steward/reconfigure` 在主干安全点更新挂载、技能、MCP 服务及 `foldTokens`（`steward_capabilities_update`），不改变系统提示或工具定义。Desk 可在初始化与打开会话时双重协商 `ask_host`（反向 `_steward/ask_host`）及 `steward_milestone`（`steward.milestone.v1`）。
- [MCP Client 与 OAuth 2.1 契约（`docs/mcp-and-auth-contract.md`）](docs/mcp-and-auth-contract.md)：`stdio` 与 Streamable HTTP 传输、`reap` 进程围栏、固定 `mcp_list`/`mcp_call` Byte-0 不变性、`<state_dir>/auth.json` 凭据金库安全模型与模型网关开放 OAuth 槽位规范。
- [Domain Pack 领域包契约 v1（`docs/domain-pack-contract.md`）](docs/domain-pack-contract.md)：四层渐进式外部知识挂载、无盘只读查册坍缩 `STEWARD_PROBE`、`llms.txt` 路由、`[DOC]` 校验指针与极薄 `pack.json` 规范。
- [开发手记：All Context You Need; All Attention You Need](docs/engineering-notes.md)：双水位折叠、无盘盲审与前缀缓存热力学复盘。
- [实测与基准报告（`docs/benchmarks.md`）](docs/benchmarks.md) · [Rust 内核契约（`docs/rust-kernel-contract.md`）](docs/rust-kernel-contract.md) · [执行层语义（`docs/runtime.md`）](docs/runtime.md)。

## 许可证

Copyright 2026 herenfor. 本项目基于 [Apache License 2.0](LICENSE) 开源发布。
