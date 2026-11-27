# steward

一个**长跑 Agent 的执行骨架**：模型循环在上，可验证的工具执行层在下，中间用事件记录串起来。

核心是**上下文组合**：持久保存上下文和产物引用，用任务、显式证据选择与工具集合组成执行视图，
再由共享模型和执行器推进。候选目录、已接入来源和实际模型输入分开；模型按需接入、读取证据。
来源可以互不相关，也可以在运行途中产生；视图结果可继续参与组合，不要求统一的分支收敛流程。
`step(context_id)` 一次推进一轮，完整步骤边界可以换执行实例续跑。
接口、例子与边界见 [上下文组合核心](docs/context-core.md)。
当前整体思路、已实现边界与待讨论问题见 [设计快照](docs/design-status.md)。

Stage 1 已加入不可变文件快照、文件/单消息选区，以及绑定文件树和需求版本的验收凭证。
配置必选验证器的视图，检查缺失或失效时不能被模型直接结束为 COMPLETE。
实现与使用边界见 [Stage 1 说明](docs/stage-1-implementation.md)。
Stage 2 已修正多任务需求替代，加入冻结的初始工作区胶囊 stable_prefix_v2，
并完成同题离线闭环及真实 DS 对照；见 [Stage 2 说明](docs/stage-2-implementation.md)。
Stage 3 已加入调用栈式探针与分阶段缓存观测。双臂均通过验收，探针组因重复读取未达到后半程输入收敛目标。详见 [Stage 3 说明](docs/stage-3-implementation.md)。

`handoff` 在安全步骤边界把同一任务交给新的上下文组合：保留原始目标、进度和验证引用，
校验并复制当前产物，沿用任务预算，停止原执行游标。接手者按需取证并继续实施。
设计与边界见 [跨视图任务接续](docs/task-continuation.md)。目标是改善交接、工作流和任务效果。

对人 agent 可通过正常交流提出局部等待、继续或新上下文接续；它只读取证据和分配，不执行具体工作。
原话、模型解释和实际应用分别持久保存，新意见与执行版本在应用前校验。
入口与边界见 [用户意图接续](docs/user-intent.md)，真实演示为 `examples/demo_intent_real.py`。

每轮输入通过 ContextPacket 显式封装，保留原有内容与工具协议；请求前后记录用量、大小和来源。
`trace --metrics` 可查看 provider token、重复消息、来源读取及独立验收，缺失用量不估算。
实现与测量基线见 [输入与观测](docs/context-observation.md)。
组合视图已采用固定规则、选定原文在前的请求布局，并分别观测本地前缀变化与服务端缓存；
见 [缓存友好的上下文编译](docs/context-cache.md)。98% 按长任务持续推进后的表现评估，长任务验证仍待进行。

共同基线上的 `fork / decide / continue_from` 作为一组可用流程保留：并行实现、局部决策、
接续整合与联合验证。已验证 3 / 4 / 7 路并发、嵌套来源回读及决策协议错误反馈，
详见 [上下文协作流程](docs/context-collaboration.md)。

目标不是再包一层 LangChain，而是回答一个问题：**Agent 调用的工具不管怎么结束（超时、被取消、留下后台进程、逃逸出进程组），报告给模型的必须是实话；现场要收拾干净，收拾不干净要如实说出来。**

## 两层

```
agent/            模型循环：回复 → 工具调用 → 执行 → 结果回填
agent_runtime/    工具执行层：进程组、超时、取消、清理、状态记录
```

- `agent/` 只做编排，**不自己起子进程**；所有工具调用都经过 `BatchRunner`。
- `agent_runtime/` 的语义（`state` / `cleanup` / `returncode`）原样带回给模型，agent 层不重新解释。

## 快速上手

```bash
python3 -m venv --without-pip .venv
python3 -m pip --python .venv/bin/python install -r requirements-dev.txt
.venv/bin/python -m pytest                    # 离线测试
PYTHONPATH=. .venv/bin/python examples/demo.py  # 用 FakeModel 跑一遍循环，打印事件
PYTHONPATH=. .venv/bin/python examples/demo_context.py  # 并行实现两个部分，再统一决策
```

## 目录

| 路径 | 内容 |
|---|---|
| `agent/model.py` | 模型接口、`FakeModel`、严格解析的 OpenAI 兼容适配器 |
| `agent/tools.py` | 工具注册表：工具名 + 参数 → `CommandSpec` |
| `agent/loop.py` | Agent 循环、结构化结果、最大步数和失败重试上限 |
| `agent/trace.py` | 内存事件 + SQLite 事件逐条落盘与恢复 |
| `agent/session.py` | 单会话消息记录及重试计数；上下文分支不使用 |
| `agent/job.py` | 步骤检查点与保守恢复 |
| `agent/cli.py` | 按 run_id 只读查看事件时间线 |
| `agent/context.py` | 不可变上下文节点、共享祖先与分支产物引用 |
| `agent/snapshots.py` / `agent/attestation.py` | 文件树与 blob 快照、需求替代边、验收凭证及完成门禁 |
| `agent/capsule.py` | 新视图初始文件树和前驱验收状态的确定性冻结投影 |
| `agent/probes.py` | 单层探针、执行权限收窄、栈顶解析与预算继承 |
| `agent/views.py` | 跨来源组合、初始证据选择、候选提供与显式接入 |
| `agent/handoff.py` / `agent/artifacts.py` | 跨视图任务状态引用、执行权转移和校验后的产物副本 |
| `agent/dialogue*.py` | 正常交流记录、只读对人角色、提案校验及原子应用 |
| `agent/view_tools.py` | 候选分页、来源接入、读取和每视图工具选择 |
| `agent/packet.py` | 保持现有内容的每轮输入快照、逐条来源及 manifest |
| `agent/observation.py` / `agent/usage.py` | 模型尝试关联、请求大小及 provider 用量 |
| `agent/metrics.py` | 用量覆盖率、重复输入、读取、重试和独立验收汇总 |
| `agent/cache.py` | 请求前缀差异、跨视图匹配及成对 provider 缓存指标 |
| `agent/step.py` | 单轮推进；执行进度与预算保存在 context 存储中 |
| `agent/decision.py` | 决策校验、显式提交、模型可见的协议错误反馈 |
| `agent/integration.py` | 图内文件采纳、冲突拒绝、哈希保护的显式修改 |
| `agent/context_tools.py` | 复用节点读取入口，不自动展开祖先 |
| `agent/collaboration.py` | 共享执行器并行实现、单个收敛角色决策 |
| `agent/workspace.py` | 工具工作目录视图与代码差异 |
| `examples/demo_real.py` | 真实模型工具调用演示，使用环境变量配置 |
| `examples/demo_decision_repair_real.py` | 注入格式错误，由真实 DS 接收反馈并修正提交 |
| `examples/demo_integration_real.py` | 四个 DS 分支实现，收敛接续后联合失败、修正及验证 |
| `examples/demo_views_real.py` | 独立来源组合、运行中提供新来源、按需读取与换实例续跑 |
| `examples/demo_handoff_real.py` | 四视图接续实施、三次任务交接和独立联合验收 |
| `examples/demo_warm_handoff_real.py` | 同题合同与上游文件预挂载，记录热交接对照数据 |
| `examples/demo_probe_real.py` | 多源排查与两阶段实现的平铺、探针双臂对照 |
| `examples/demo_intent_real.py` | 用户修改意见、局部等待、新视图接续及自然语言结果反馈 |
| `examples/demo_cache_real.py` | 四项任务共享原始发票数据，观测跨视图与连续请求的缓存 |
| `agent_runtime/` | 执行层：状态机、子进程执行器、并发批量运行、SQLite 落盘 |
| `tests/` | 执行层验收测试 + agent 循环的端到端测试 |
| `tools/mutate.py` | 变异测试：改坏一处代码，看测试能不能抓住 |
| `docs/runtime.md` | 执行层的语义：三个字段、状态机、清理流程、已知局限 |
| [docs/handoff.md](docs/handoff.md) | 交接：现状、目录、下一步清单（接手先读） |
| [docs/stage-1-implementation.md](docs/stage-1-implementation.md) | Stage 1 已实现接口、兼容和验收边界 |
| [docs/stage-2-implementation.md](docs/stage-2-implementation.md) | Stage 2 任务隔离、热胶囊、离线回归及真实实验记录 |
| [docs/stage-3-implementation.md](docs/stage-3-implementation.md) | 探针 API、分阶段缓存、离线回归及两轮真实对照 |
| [docs/usage.md](docs/usage.md) | 真实演示、持久化接入与恢复边界 |
| [docs/context-core.md](docs/context-core.md) | 上下文组合基础操作，不固定协作拓扑 |
| [docs/design-status.md](docs/design-status.md) | 当前设计思路、实现边界及待讨论选择 |
| [docs/context-cache.md](docs/context-cache.md) | 缓存布局、指标口径、兼容处理及短任务实验 |
| [docs/context-observation.md](docs/context-observation.md) | ContextPacket、观测口径与真实 DS 基线 |
| [docs/context-collaboration.md](docs/context-collaboration.md) | 上下文协作理念、首版 API 与后续闭环 |

## 已知边界

- 默认 Trace 只在内存；传入 SQLiteTrace 和 Job 启用事件持久化与检查点。
- 只有 `CommandSpec` 落盘，协程工具不写库。
- 每个 run_id 单 worker，没有任务队列或租约。可选的权限审批尚未实现。
- 执行窗口中断报结局未知，不自动重放副作用；已提交的完整步骤可继续。
- 不自动继承来源正文、摘要或截断；已消费的自身过程随视图增长，尚无 token 预算和自动调度策略。

## 来源

`agent_runtime/` 与 `tests/` 的绝大部分来自另一个学习仓库（`personal-agent-runtime`），
在那里按站点一步步做出来并验收过：v0.1 的 117 个测试、48 个变异全部检出。
这里只保留执行层和它的验收测试，学习用的实验脚本、站点记录、设计过程都不带过来。
