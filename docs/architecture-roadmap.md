# 下一代架构蓝图与全景演进路线图（Epistemic Context Kernel）

> 本文档定义 `steward` 跳出传统 Agent Loop，统一支撑 **子代理（Subagent）、多代理协作（Teamwork）与常驻交互 Bot** 的总体架构与分步边界。
> **给实现者（Codex）的硬前提**：严守 [handoff.md](handoff.md) 第四节全部硬约束（不改 `agent_runtime/` 与 `docs/runtime.md`、子进程统一经 `BatchRunner`、离线测试只用 `FakeModel`）。**禁止在主干之外继续平铺新的独立循环或临时旁路表**；所有持久化保持标准 SQLite 表与纯 JSON 协议（禁用 `pickle` 等语言私有序列化，为远期 Rust 化预留零迁移边界）。

## 一、核心定位：同一真值图上的三种形态

传统多 Agent 框架模仿“传话筒科层制”，导致交接失真、互相吹捧（LGTM 偏见）、前台阻塞与缓存粉碎。`steward` 将三者统一为**同一持久真值图（`ContextStore`）上的不同受控视图**：

- **子代理（Subagent）** = 垫在父前缀末尾的**调用栈探针帧（`ProbeFrame`）**：保持工具声明与父请求前缀不变以便复用服务端缓存，执行层收窄权限，查完弹栈折叠噪音，只留核实结论与原文引用。
- **多代理协作（Teamwork）** = 共享领域契约前缀与不可变文件树快照的平行视图：靠 `Attestation` 硬验收章与受控信息隔离（如盲审、赛马分支）对接，不靠群聊扯皮。
- **常驻交互 Bot** = 只读前台接待台 + 安全边界反应堆：秒回人类，新意图落盘为修订事件，后台执行视图在 `READY` 边界无感暂停、续跑或重组。

---

## 二、全景分阶段路线图

### 第一部分：核心微内核四步走（正在推进）

| 阶段 | 状态 | 核心交付 | 实验验收口径 |
|---|---|---|---|
| **Stage 1** | ✅ 已完成 | SQLite 内容寻址文件快照；`FileSelection` / 单消息选区；`SUPERSEDES` 边、`Attestation` 与硬完成门禁 | 461 项离线测试通过；根除历史文件穿越与未验假完成 |
| **Stage 2** | ✅ 已完成 | 任务级 `SUPERSEDES` 隔离；确定性热交接胶囊 `stable_prefix_v2` | 478 项测试通过；真实 DS 四阶段发票题从历史 20 步降至 **10 步**、0 失败读取 |
| **Stage 3** | ✅ 已完成 | **调用栈探针子帧（`ProbeFrame`）、按行内核公证剪报与四阶段缓存观测** | 510 项测试通过；真实 DS 复测消除父帧重读（读取 12→**6 次**），弹栈后主干体积从 `28.7KB` 骤降至 **`8.5KB`**，二阶段窗口缩减 **58%**（`27.8KB`→`11.2KB`） |
| **Stage 4** | ✅ 已完成 | **协议循环收拢、`trap_blocked` 软中断与安全边界反应堆**（见 [Stage 4 验收](stage-4-implementation.md)） | 548 项测试通过；真实 DS 双任务 48 次请求长跑 `steady_step` 缓存率 **91.4%**（每步仅 ~469 非缓存 token），跨任务重组零污染 |

### 第二部分：云就绪高密度存储、分代折叠与高阶协作形态

- **Stage 5（🚧 规格已就绪）：Bonsai 增量快照、抗膨胀存储与云就绪无盘工作区**（详见 [Stage 5 规格](stage-5-bonsai-and-cloud-workspaces.md)）
  1. *关键帧 + Bonsai 增量树与近时强校验*：每 32 步落关键帧、中间仅存路径增删改差集与 `context_file_changes` 因果索引，配合 `stat` 缓存与 1 秒近时强重算，消灭大仓库目录表膨胀与全盘重扫；
  2. *抗膨胀与透明压缩去重*：默认启用 SQLite `WAL`，支持 `.stewardignore`、单文件 `2 MiB` 超限外部摘要防爆库，以及 `> 4 KiB` 大消息块 `zlib` 透明去重外置；
  3. *云端 Scale-to-Zero 原语*：支持 `workspace=None` 零磁盘只读视图、按需稀疏物化 `materialize(..., paths=...)` 与中断脏盘一键无损回滚 `restore_workspace`。
- **Stage 6：分代可证伪压缩、标准安全工具包与工作树协作原语**
  1. *老年代零模型坍缩与带保质期锚点卡片（`Anchored Claim`）*：按哈希因果将已被 `VALID` 版本覆盖的中间试错读写折叠为单行变更账单；跨文件结论绑定源哈希与需求节点，变动自动标 `STALE`；
  2. *标准安全工具与高阶协作*：内置哈希锁局部修改 `patch_file`、受限 `grep/glob`，以及基于无盘/稀疏工作树的 **受控盲审视图（Blind Reviewer）**、**投机赛马分支（Speculative Race）** 与 **时光机换模分叉（Time-Travel Fork）**。

### 第三部分：工程化与跨语言路线（长期演进）

- **存储与并发深化**：启用 SQLite `WAL` 模式与 `busy_timeout` 支撑常驻 Bot 读写并发；超大二进制 blob 支持外部内容寻址目录分离。
- **Rust 加速与单二进制分发**：依托纯 SQLite Schema + JSON `CommandSpec/ContextPacket` 边界，后期可按需用 Rust（`PyO3` 或独立宿主二进制）接管大仓库增量快照扫描、进程组/cgroup 沙箱与免 Python 环境 CLI 分发。
