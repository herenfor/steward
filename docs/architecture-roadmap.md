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

### 第一部分：核心微内核四步走（全部完成）

| 阶段 | 状态 | 核心交付 | 实验验收口径 |
|---|---|---|---|
| **Stage 1** | ✅ 已完成 | SQLite 内容寻址文件快照；`FileSelection` / 单消息选区；`SUPERSEDES` 边、`Attestation` 与硬完成门禁 | 461 项离线测试通过；根除历史文件穿越与未验假完成 |
| **Stage 2** | ✅ 已完成 | 任务级 `SUPERSEDES` 隔离；确定性热交接胶囊 `stable_prefix_v2` | 478 项测试通过；真实 DS 四阶段发票题从历史 20 步降至 **10 步**、0 失败读取 |
| **Stage 3** | ✅ 已完成 | **调用栈探针子帧（`ProbeFrame`）、按行内核公证剪报与四阶段缓存观测** | 510 项测试通过；真实 DS 复测消除父帧重读（读取 12→**6 次**），弹栈后主干体积从 `28.7KB` 骤降至 **`8.5KB`**，二阶段窗口缩减 **58%**（`27.8KB`→`11.2KB`） |
| **Stage 4** | ✅ 已完成 | **协议循环收拢、`trap_blocked` 软中断与安全边界反应堆**（见 [Stage 4 验收](stage-4-implementation.md)） | 548 项测试通过；真实 DS 双任务 48 次请求长跑 `steady_step` 缓存率 **91.4%**（每步仅 ~469 非缓存 token），跨任务重组零污染 |

### 第二部分：云就绪高密度存储、分代折叠与高阶协作形态（全部完成）

- **Stage 5（✅ 已完成）：Bonsai 增量快照、抗膨胀存储与云就绪无盘工作区**（见 [Stage 5 规格](stage-5-bonsai-and-cloud-workspaces.md)、[Stage 5 验收](stage-5-implementation.md)）
  - 561 项离线测试通过；160 文件 × 40 步演进 `artifact_trees` JSON 缩减 **94.0%**、表页缩减 **92.9%**；原沙盒销毁后无盘视图审查 `12.9ms`、新沙盒稀疏检出 `2.7ms`；文件库默认开启 `WAL + busy_timeout`、`.stewardignore`、`> 2 MiB` 外部文件摘要与 `> 4 KiB` 消息块 `zlib` 去重。
- **Stage 6（✅ 已完成）：分代因果折叠、可证伪锚点卡片与工作树多代理原语**（见 [Stage 6 规格](stage-6-folding-claims-and-teamwork.md)、[Stage 6 验收](stage-6-implementation.md)）
  - 570 项离线测试通过；`fold_epoch` 老年代零模型确定性折叠使消息投影缩减 **75.2%** 并维持后续 `steady_step` `append_only`；`Anchored Claim` 在文件改动或任务级 `SUPERSEDES` 时自动标 `STALE`；内置句柄锁 `patch_file / grep_files / glob_files`，打通无盘图隔离 `Blind Reviewer`、硬验证 `Speculative Race` 与 `Time-Travel Fork`。

### 第三部分：产品化、云端多租户与跨语言演进（下一阶段方向）

- **真实长程基准与宿主应用层（CLI / Daemon / Bot 接入）**：基于 `BoundaryReactor` + 标准工具包封装开箱即用的本地/服务端宿主入口、可观测性面板与真实多仓库 benchmark。
- **云端远端对象存储与外部沙盒后端**：将 `artifact_blobs` / `external` 大文件与对象存储（S3/R2）分层对接，把 `WorkspacePool + materialize` 对接云端轻量容器/微虚拟机实现秒级弹性拉起与 Scale-to-Zero。
- **Rust 加速与单二进制分发**：依托纯 SQLite Schema + JSON `CommandSpec/ContextPacket` 边界，按需用 Rust（`PyO3` 或独立宿主二进制）接管超大仓库增量快照扫描、进程组/cgroup 沙箱与免 Python 环境单二进制分发。
