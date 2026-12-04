> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 工程线交接：现状、目录、下一步清单

> 给接手这个仓库的 Agent。第四节是硬约束；第五节保留早期清单。
> 最新阶段顺序以 [architecture-roadmap.md](architecture-roadmap.md) 为准，Stage 3 交付见第十六节。

## 一、这是什么

一个以**上下文组合**为核心的 Agent 执行骨架：上下文和产物持久保存，模型与执行器按需推进视图。
候选来源、已接入引用和实际输入分开；共同基线上的分支收敛只是其中一种流程。

```
agent/            模型循环：回复 → 工具调用 → 执行 → 结果回填
agent_runtime/    工具执行层：进程组、超时、取消、清理、状态落盘
```

`agent_runtime/` 是另一个学习仓库里按站点做出来并验收过的执行层（v0.1：117 个测试、48 个变异全部检出），这里原样搬过来，只保留执行层和它的验收测试。**不要重新发明它**：超时、取消、进程组清理、逃逸检测这些语义已经定好了，写在 `docs/runtime.md`。

## 二、现在能跑什么（已验证）

- 2026-11-27：Stage 3 后全量 **508 passed**（原有 478 项与新增 30 项）。验收命令与真实实验结果见第十六节。
- `PYTHONPATH=. .venv/bin/python examples/demo.py` 用 FakeModel 跑三步：跑测试 → 写文件 → 结束，事件按顺序打印。
- `examples/demo_real.py` 已用现有 OpenAI 兼容接口 配置的 `deepseek-flash` 跑通真实工具调用。
- 工具结果按调用 ID 回填 JSON，区分命令失败和清理未完成；保留 stdout/stderr 各 4096 字节尾部。
- 已撤回最近 N 轮、摘要、自动继承和整段历史拼接；分支直接使用 context 图及显式节点读取。
- 单会话消息及失败计数仍随 Job 保存，但这条路径不参与分支协作。
- 协作入口 `step(context_id)` 每次只推进一轮；步骤游标、失败计数和预算存入 context 库，完整边界可换执行实例续跑。
- 收敛协议错误反馈给同一个模型上下文修正；`submit_decision` 验证通过才提交，不重跑分支。
- 3 / 4 / 7 路并发及嵌套来源回读通过；收敛节点可绑定整合目录，沿用 step 接续、采纳文件和联合验证。
- 4 个 DS 分支生成实现及测试，接续发现并修正接口冲突，16 项联合测试通过；原测试文件未改。
- `compose` 可直接组合无共同基线的来源；`offer_sources` 在安全边界提供新候选，模型按需接入和读取。
- DS 组合实验通过：运行后加入税务来源，11 轮换实例续跑，按需读取四个业务来源并通过计算验收，未读取无关历史。
- ContextPacket 保持现有输入内容与顺序，逐条记录来源；模型请求、失败、provider usage 及读取版本可以关联统计。
- handoff 在 READY 边界转移同一任务：原始状态引用、经校验的产物副本、沿用预算及原游标停止；四视图 DS 联合验收通过。
- 对人 agent 只读并提出局部继续、等待或重组提案；保存原话、解释和实际应用记录，DS 新意见→重组实施→独立验收通过。
- 组合视图共用规则和原文先于身份信息；新增来源追加通知，已加入前缀差异和实际缓存指标；长任务 98% 尚未验证。
- SQLite 事件逐条 commit；安全步骤边界恢复不重复执行副作用；执行窗口中断则报 `RecoveryRequired`，不猜测成功、不重跑。
- `python -m agent.cli trace <run_id> --db steward.db` 只读打印耗时、结局、清理状态。

## 三、目录

```
steward/
├── agent/
│   ├── model.py        Model、FakeModel、OpenAICompatibleModel（严格解析）
│   ├── tools.py        工具注册表：工具名 + 参数 → CommandSpec
│   ├── trace.py        内存 Trace + 按 run_id 恢复的 SQLiteTrace
│   ├── session.py      单会话消息记录 + 重试计数；分支不使用
│   ├── context.py      原始上下文图与分支引用
│   ├── snapshots.py    SQLite 内容寻址文件树与 blob；新节点原子关联快照
│   ├── attestation.py  需求替代边、验收凭证、确定性失效与完成门禁
│   ├── capsule.py      初始文件树、状态引用及前驱凭证的冻结胶囊投影
│   ├── probes.py       单层探针、调用栈、权限和预算
│   ├── views.py        组合视图、初始片段选择、候选提供与接入
│   ├── view_tools.py   候选分页、显式接入、读取和工具选择
│   ├── handoff.py      安全边界交接、产物校验复制与预算继承
│   ├── dialogue*.py    用户原话、只读对人 agent、提案校验与原子应用
│   ├── packet.py       每轮输入快照及无正文 manifest；保留现有输入
│   ├── observation.py  每次模型尝试的请求、响应和异常观测
│   ├── usage.py        provider token 计数；缺失/非法数据不估算
│   ├── metrics.py      输入、用量覆盖率、读取、重试和验收汇总
│   ├── cache.py        同执行/跨视图前缀差异及成对 provider 缓存统计
│   ├── step.py         单轮推进；上下文保存续跑状态，执行实例可替换
│   ├── decision.py     决策校验、结构化提交与协议错误反馈
│   ├── integration.py  显式文件采纳、冲突及哈希保护；复用 BatchRunner
│   ├── context_tools.py  原有读取工具共用入口；只读节点自身
│   ├── job.py          READY / PREPARED / EXECUTING / DONE 检查点
│   ├── cli.py          只读事件时间线
│   └── loop.py         Agent 循环、结构化结果、检查点与重试上限
├── agent_runtime/
│   ├── task_state.py   状态机：6 条合法转换，终态不可改
│   ├── process.py      子进程执行器：进程组、SIGTERM→grace→SIGKILL、归属检查
│   ├── batch.py        并发批量运行：超时、取消、结果翻译
│   ├── store.py        SQLite 读写：STARTING → RUNNING → FINISH
│   └── schema.sql      任务表（手写）
├── tests/
│   ├── test_agent_loop.py      agent 循环的端到端测试（FakeModel）
│   ├── test_model.py           手写响应和替身传输的离线协议测试
│   ├── test_trace.py           提交、SIGKILL、恢复续号与写冲突
│   ├── test_reports.py         结构化结局和输出尾部
│   ├── test_session.py         单会话完整消息及旧压缩检查点拒绝静默迁移
│   ├── test_job.py             各边界 SIGKILL、计数副作用与未知结局
│   ├── test_retries.py         重试上限、持久化预算与 RuntimeBug
│   ├── test_cli.py             只读命令、时间线与 UNKNOWN
│   ├── test_batch.py           并发与状态机
│   ├── test_batch_commands.py  子进程任务接入
│   ├── test_process.py         进程组、清理、逃逸、泄漏
│   └── test_store.py           落盘：每一行要和真实发生的事对得上
├── examples/demo.py    FakeModel 跑一遍循环
├── examples/demo_real.py  真实工具调用演示，事件写入 steward.db
├── tools/mutate.py     变异测试：改坏一处代码，看测试能不能抓住
├── docs/runtime.md     执行层语义（三个字段、状态机、清理、已知局限）
├── docs/handoff.md     本文件
├── docs/usage.md       真实演示、接入检查点与恢复约定
├── pyproject.toml      pytest 配置（pythonpath、10 秒超时）
└── requirements-dev.txt
```

## 四、硬约束

1. **agent 层不直接起子进程**。所有工具调用都走 `BatchRunner`；超时、取消、清理只有一份实现。
2. **不改 `agent_runtime/` 的语义**。确实要改，先改 `docs/runtime.md`，再跑全量测试和 `tools/mutate.py`。
3. **测试不联网**。模型一律用 `FakeModel`；真实模型的联调放在 `examples/`，不进测试。
4. **新行为必须有测试**。断言要能说出「这个测试防的是哪种错误实现」。
5. 环境：Python 3.14，`.venv/bin/python -m pytest`。单次读写控制在 100 行以内。
6. 提交信息用英文一句话，不加 AI 署名；只 `git add -- <具体文件>`。

## 五、清单（按优先级，做完一项勾一项）

### M1 真实模型适配器

- [x] 严格解析、离线协议测试、openai-compatible / deepseek-flash 真实工具调用已验收。
- 改：`agent/model.py` 加一个实现 `complete(messages) -> ModelReply` 的类（本地 Ollama 或 OpenAI 兼容接口）。
- 验收：`examples/demo_real.py` 用真实模型跑通一次工具调用；测试仍只用 `FakeModel`。
- 注意：**解析失败要报错，不能静默当成「没有工具调用」**——那会让循环以为任务完成了。

### M2 事件落盘

- [x] SQLiteTrace 逐条提交；真实 SIGKILL 后读取与 seq 续号测试通过。
- 改：`agent/trace.py` 加 SQLite 后端；表 `events(run_id, seq, kind, payload, at)`。
- 验收：跑到一半 `kill -9`，重启后能按 `run_id` 读出完整事件；测试用临时库。
- 注意：每写一条就 commit；`seq` 由 trace 自己分配，别依赖数据库自增（恢复时要能续上）。

### M3 工具结果结构化

- [x] JSON 结果与输出尾部；模型收到的 FAILED / DONE 和 SUCCEEDED / INCOMPLETE 输入不同。
- 改：`agent/loop.py` 的 `format_report`，给模型结构化结果（`task_id/state/cleanup/returncode/stdout 尾部`）。
- 验收：模型能区分「命令失败」和「清理未完成」；测试断言两种情况的输入不同。

### M4 旧会话压缩方案（已撤回，不再推进）

- 2026-11-27 按用户要求删除最近 N 轮、早期摘要和 prefix 继承，不保留旧策略开关。
- Session 仅保留单会话消息及 Job 重试状态；协作分支不创建 Session 副本。
- 当前上下文组合接口见 docs/context-core.md，不依据原 M4 清单重新引入压缩框架。

### M5 Job / Step 检查点与恢复

- [x] 四种安全边界 SIGKILL 恢复及副作用计数测试通过；执行窗口结局未知时拒绝重放。
- 改：新增 `agent/job.py`：步骤边界写检查点，启动时读检查点决定从哪一步继续。
- 验收：在每一个步骤边界 kill，重启后从该步继续；有副作用的步骤不重复执行（用文件计数验证）。
- 注意：这是整个项目最有价值的一项，也是「不虚报成功」的落点。

### M6 失败处理与重试

- [x] 失败结果回填、持久化重试上限、RuntimeBug / 异常组原样抛出测试通过。
- 改：`agent/loop.py`：工具失败给模型看；Runtime 自身 bug（`RuntimeBug`）直接终止，不重试。
- 验收：Runtime bug 不会被当成工具失败吞掉；重试次数有上限。

### M7 可观测性

- [x] CLI 时间线、运行隔离、缺库只读失败、缺失结局显式 UNKNOWN 测试通过。
- 改：新增 `agent/cli.py`：`python -m agent.cli trace <run_id>` 打印时间线。
- 验收：一条命令能看出每一步的耗时、结局、清理情况。

### M8 权限与审批（可选，harness 核心）

- [ ] 可选，尚未实施。
- 改：工具注册时声明风险等级；危险工具执行前需要人工确认。
- 验收：未确认的危险工具不执行，且事件里留痕。

## 六、待用户决定

- 已确定：复用 OpenAI 兼容接口 / `deepseek-flash`，base URL 为 `https://api.example.com/v1`，密钥只读环境变量 `STEWARD_API_KEY`。
- 真实演示分别覆盖固定工具、并行代码生成与联合修复、跨来源组合；测试仍全部离线。
- 要不要 Web UI。
- 要不要公开这个仓库。

## 七、已知问题

- 历史上全量测试卡住过一次，原因未定位；最新全量 478 项已通过。沙箱内线程退出异常另见第十四节。
- `pyproject.toml` 没有 `[build-system]`，装不了包，只能 `pythonpath` 跑。
- 默认 `Trace()` 仍在内存；需要持久化时显式传入 `SQLiteTrace`，检查点显式传入 `Job`，参见 `docs/usage.md`。
- 只有 `CommandSpec` 落盘，协程工具不写库。
- 每个 run_id 仅支持一个 worker；没有租约或多写入者协调。
- 工具执行与检查点不可能跨外部副作用原子提交。`EXECUTING` 中断一律结局未知，不自动重跑；即使命令可能已经完成，也必须先核对。
- 没有自动上下文压缩、token 预算或调度；显式组合接口已实现，不隐式截断自身过程。
- 失败重试是模型再次请求相同工具和参数，默认最多两次；没有隐式 HTTP 重试。

## 八、上下文协作第一版

验收：全量 302 个离线测试通过，4 路 DS 实现→收敛→接续→联合失败→修正→16 项通过；执行层与其语义文档未修改。

这一节记录已实现的分支收敛流程；后续核心接口见第九节，不要求所有任务采用此流程。
持久化 context，共享执行器；分支既可调查，也可并行实现和验证。
一次收敛调用由一个角色回读相关上下文和产物，决定继续、分叉或向人提问。

- [x] `agent/context.py`：SQLite 不可变节点、共享祖先、原始分支消息、决策及来源引用。
- [x] 删除私有分支会话、隐式祖先装载、整条历史读取、审阅快照复制和收敛摘要改写。
- [x] `agent/collaboration.py`：共享一个 Agent / 模型 / BatchRunner，并行上限和分支任务 ID 隔离。
- [x] `step(context_id)`：单轮推进及新节点返回；`implement()` 内部复用此入口，调用者可手动交替或并行推进。
- [x] 执行进度及预算持久化；换实例和重开数据库续跑，旧 head / 并发领取拒绝重复执行。
- [x] 真实 SIGKILL 验证 READY 边界可继续、执行窗口拒绝重放，且计数副作用不重复。
- [x] 收敛原始模型回复记入 trace；格式错误可定位，且不提交决策。
- [x] 协议错误回填原模型上下文，保留证据并有限次数补交；结构化提交和严格纯 JSON 均经过校验。
- [x] 格式/字段/工具批次/未知结局错误可修正；RuntimeBug / 取消 / HTTP / 存储错误不混入修正循环。
- [x] continue_from 为 continue 决策唯一绑定执行游标和整合目录，原决策节点直接进入 step；重复调用不重置预算。
- [x] 图内原始文件按 context ID 回读、显式采纳；内容冲突拒绝覆盖，修改须匹配当前哈希。
- [x] 3 / 4 / 7 路并发握手、嵌套来源、四部分联合失败及修正、接续准备失败回滚测试。
- [x] 模型传输失败且未追加工具意图时保留 READY 并抛出错误；实验显式重试，工具执行窗口仍不重放。
- [x] `agent/workspace.py`：独立工作目录、代码 diff；所有命令仍经过 BatchRunner。
- [x] 收敛角色分页读取原始上下文、文件和差异；单点决策持久化，重复请求复用已提交结果。
- [x] 并行文件握手、相互隔离的真实修改与验证、三种决策、错误/取消/真实 SIGKILL 不重放测试。
- 分支流程之上已经增加自由组合入口；没有摘要、检索或自动调度框架。

运行 `PYTHONPATH=. .venv/bin/python examples/demo_context.py` 查看离线闭环。
详细 API、恢复边界和明确未实现项见 `docs/context-collaboration.md`。
分支目录目前是副本，不是 Git worktree；调用者保持基线不变，目录分开不等于权限沙箱。
单会话 Job 和分支检查点不能混用；分支 READY 完整边界可以继续，ACTIVE 中断不自动重放。
`context_execution` 只存游标及预算，不存消息副本；旧 RUNNING 分支没有游标时禁止自动恢复。
真实 DS 小实验已通过分支逐轮切换、换执行实例、一过一败的工具检查及最终决策提交。
额外故障注入实验证明：格式错误反馈后，DS 用一次真实调用修正并提交成功，原实现不重跑。
现场、历史失败及运行入口见协作文档；未提交的收敛轮次暂不支持跨进程恢复。
最新四路实验：examples/demo_integration_real.py；现场 /tmp/steward-integration-real-cechc1g_。
支持 --resume 在安全边界接续保留现场；不会重放 UNKNOWN。分支数与并行名额独立，不限于两路。

## 九、上下文组合核心（当前主线）

验收：328 个离线测试全过，两个旧离线演示通过；真实 DS 组合实验通过。执行层及语义文档未修改。

设计与 API 见 docs/context-core.md。这层作为项目基础接口，具体工作流在其上组合，
不把「共同基线 → N 分支 → 单一收敛」固化为所有任务的运行方式。

- [x] compose：任意已有来源组成可执行视图，直接沿用 step，不要求先 fork 或提交决策。
- [x] catalog / entries / inputs 分离：候选不装载正文，接入只增加引用，初始输入明确选择节点片段。
- [x] list_sources / attach_context：模型分页发现并接入获准来源，再显式读取原始消息或文件。
- [x] offer_sources：在安全边界提供运行后才产生的候选，追加版本记录，不覆盖根定义、不自动接入。
- [x] 每视图选择工具；共享提供方不修改全局定义，未选工具调用作为 FAILED 反馈，命令及协程都走 BatchRunner。
- [x] 视图结果可再组合，保留原始图引用；不继承未使用的候选授权、工具集合或来源全文。
- [x] 复用原有执行游标、预算和恢复边界；来源操作不重置步数，ACTIVE 不接受调用者改动。
- [x] 离线覆盖 12 个独立候选、分页片段、途中提供来源、权限范围、准备回滚及四视图共享执行器隔离。
- [x] DS 实验：四个独立业务来源，初始只选订单，途中提供税务；11 步完成按需取证、写入和独立验收。

运行：`PYTHONPATH=. .venv/bin/python examples/demo_views_real.py`。
现场：`/tmp/steward-views-real-a_cub6e6`，trace run `views`。无关历史未接入、未读取；
没有决策/接续记录，来源文件及视图原定义不变；一次传输错误在 READY 边界由实验显式重试。
该实验验证组合机制，不提供协作质量、性能或费用优势的统计结论。

后续在这些操作之上验证局部组合与多阶段实现；暂未实现自动调度、检索或 token 预算。
初始选择和工具集合固定，换重点通过新视图表达；目录不是权限沙箱。
Stage 1 已为新节点保存文件快照，旧库无快照节点仍回退目录读取。

## 十、观测基线与 ContextPacket（本轮已实现）

验收：352 个离线测试全过，两个原有离线演示及新 DS 基线通过；agent_runtime/ 与 docs/runtime.md 未修改。

- [x] run / step / decide 模型调用统一记录 model_request / model_response，失败及取消同样可观测。
- [x] 每次尝试独立 request ID；请求前提交，SIGKILL 后未回答的请求明确 UNKNOWN，用量不可用。
- [x] provider input/output/total、缓存和推理计数按返回值记录；缺失不填 0、不用字符数估 token。
- [x] ContextPacket 保留全部原有输入，不新增截断、摘要、策略或自动调度；来源可追溯到节点、消息位置或证据页。
- [x] 消息/工具定义的编码大小及真实请求体字节数；显式读取来源、页位置和内容哈希；工具及决策修正统计。
- [x] 只读 CLI --metrics；指标区分已知总和与缺失次数，不从模型自述推断独立验收。
- [x] 并行使用、用量缺失/非法、传输重试、协议错误、取消、原生工具协议及实际 SIGKILL 针对性测试。
- [x] 新 DS 基线保存到 /tmp/steward-views-real-j2mz3fkd；旧现场保留，没有回填旧 usage。

基线：11 次请求、13 次工具全部通过，provider input/output 为 31,691 / 1,022 tokens。
初末消息 JSON 为 1,635 / 11,456 字节，累计 79,731 字节，其中先前发过的相同完整消息 61,463 字节。
6 次显式来源读取没有重复页，独立验收通过。模型请求耗时合计 38.86 秒，不是完整任务墙钟时间。
这些数值是辅助观测；项目目标是改善执行、快速交接、工作流和最终效果，不能据此推断协作优势。

后续优先推进跨视图任务接续和受校验的工作流提案，显式输入选择按任务需要安排。
新观测事件不保存正文和凭据；原有详细 trace / 上下文仍包含回复及工具结果，不是脱敏日志。
详细口径和现场：docs/context-observation.md。

## 十一、跨视图任务接续（本轮已实现）

目标是快速、准确地交接任务，改善工作流和最终效果；token 观测是辅助信息。
验收：377 个离线测试全过，两个旧离线演示通过，两轮 DS 四视图实施及独立联合验收通过。
agent_runtime/ 和 docs/runtime.md 未修改。API 与限制见 docs/task-continuation.md。

- [x] ContinuationState：目标、约束、进度、未决项和验证的原始片段引用；不生成交接摘要。
- [x] handoff：仅当前 RUNNING / READY head，停止原游标，创建可重新选来源与工具的接手视图。
- [x] 原任务下一步、步数上限、失败次数及重试上限保留；重复交接幂等，不刷新预算。
- [x] 工作目录复制并校验 SHA256 / 大小 / 权限；持久保存交接时刻产物清单，read_handoff 分页读取。
- [x] 数据库及复制失败回滚、权限不继承、连续交接、文件版本保留、实际 SIGKILL 与错误反馈测试。
- [x] FakeModel 四阶段完整示例执行真实文件写入和固定最终检查，测试不联网。
- [x] DS 四视图接续：解析、计价、渲染、整合；接手后继续实施，之前完成的模块保留。

复测现场 /tmp/steward-handoff-real-674sy7q7：20 步、23 次实际请求、3 次交接，
接手后第 4 / 4 / 5 轮首次写实现；五次文件写入，其中 render 在自己阶段修改一次。
修正工作目录选择接口后，没有出现 selector 误用；3 次读取尚不存在模块的失败已反馈给模型。
最终固定验收通过；另一次独立 BatchRunner 验收保存 independent-final.json。
首轮现场和两轮统计解释见 docs/task-continuation.md；不从这两个样本推断速度或效果优势。

用户新意见驱动的受校验提案已实现，见第十二节；Stage 1 又加入文件快照与版本验收，见第十四节。
自主调度、快照物化目录和复杂任务同条件对照仍待实施。

## 十二、用户意图驱动的上下文接续（本轮已实现）

目标是让人保持正常交流，意见进入后按需组合新的实施上下文，复用已完成工作。
验收：413 个离线测试、两个旧离线演示通过，DS 四任务局部等待与新意图接续通过。
agent_runtime/ 和 docs/runtime.md 未修改；API、恢复边界与实验口径见 [用户意图接续](user-intent.md)。

- [x] Dialogue 原话独立保存；模型解释及已应用回复分开记录，正常视图隐藏未生效回复。
- [x] 对人 agent 仅 read_context / read_file / inspect_task / submit_plan，不做具体执行。
- [x] 模型决定相关任务继续、等待或重组；错误提案反馈修正，受权限和预算限制。
- [x] revision / expected_head 与安全阶段校验；无关任务推进不使整个提案失效。
- [x] 多项应用事务、幂等重开、复制失败回滚、实际 SIGKILL、提交后 trace 失败保护。
- [x] 新视图沿用原产物与预算，原始意见可回读；旧检查标为历史，不冒充新要求验收。
- [x] 移除视图首条系统消息中动态 head，保留 manifest 实际 head；离线验证连续请求前缀稳定。

现场 /tmp/steward-intent-real-gmjb85p8：三轮正常交流，发票按 5% 重组，副本继续等待，
其余两项独立推进。新实施者五轮、第三轮首次写入，独立验收 105.00 CNY，基数准备一次，原结果仍为 110.00。
初始任务和无关任务由 FakeModel fixture 驱动，对人角色及重组实施者使用真实 DS；不从单个样本推断性能优势。

此阶段提出的调度候选方向：意见在执行中到达时记录待处理事件，完整步骤结束后再规划和应用。
当前需调用方驱动安全边界及工作目录分配，未实现后台调度器。
这一版验证之后，缓存布局与诊断及 Stage 1–3 已按架构路线推进。

## 十三、缓存布局与当前设计说明（2026-11-27）

讨论入口：[当前思路与待讨论问题](design-status.md)。具体实现和实验：[缓存友好的上下文编译](context-cache.md)。
用户明确：上下文组合用于准确、高效接续任务，减少交接文档环节；98% 按长任务持续推进后的表现评估。
本轮没有新增自动摘要、语义压缩器、长任务稳定窗口划分或后台调度行为。

- [x] stable_prefix_v1：固定规则、显式选择的原文、视图身份元数据、原任务及自身过程。
- [x] 候选新增追加通知，不改写初始目录数量；旧空 offer 节点只投影，不改写原始数据库。
- [x] 同一执行前次请求和跨视图最佳前缀比较；区分工具、配置与消息变化，旧观测条件未知时显式缺失。
- [x] 成对有效 provider input/cached 计数、非缓存输入及加权比例；首次和后续请求可分别查看。
- [x] 15 个新增缓存测试；最新全量 **428 passed in 61.34s**。agent_runtime/ 及 docs/runtime.md 未改。
- [x] 四项真实 DS 短任务和原来源发现演示通过独立验收，没有生成交接摘要。

四任务现场 /tmp/steward-cache-real-iwvjr9kr：每项三轮，13 次尝试（一次显式传输重试），8 个工具全部成功。
四项结果 3402 / 3564 / 3726 / 3888 CNY 通过；后三个新视图首轮缓存约 91.4%，四项末轮约 95.7%～96.1%。
已有前缀保持完整，跨视图共用 3 条消息、14,337 字节；服务端 usage 只代表这次兼容网关的反馈。
这属于短任务机制验证，不能判断长任务能否达到 98%，也不是性能或质量优势的同条件对照。

以上是缓存阶段的历史记录。后续已确定四阶段路线，并完成下述 Stage 1。

## 十四、Stage 1：文件快照、结构化选区与完成门禁（2026-11-27）

实施依据：[架构路线](architecture-roadmap.md)、[Stage 1 规格](stage-1-truth-and-snapshots.md)。
API、兼容及限制见 [实现说明](stage-1-implementation.md)。本轮止于 Stage 1，不自动进入 Stage 2/3/4。

- [x] artifact_blobs / artifact_trees / context_node_trees 与新节点原子提交；历史文件读回不受物理修改或删除影响。
- [x] branch_id 当前目录读取保持实时；旧库无快照节点保留回退，拒绝将其用于 FileSelection。
- [x] 单消息索引与文件片段可混合输入；权限、越界、tool JSON 解包及 stable_prefix_v1 四段顺序有测试。
- [x] SUPERSEDES 与绑定文件树/需求版本的验收凭证；实际状态、清理、退出码及命令哈希随步骤提交。
- [x] 必选检查缺失、失败或失效时回填结构化拒绝；继续消耗原预算，耗尽则 INCOMPLETE。
- [x] handoff/recompose 默认继承门禁；旧检查不充当新分支凭证，普通无任务动作的交流不使凭证失效。
- [x] 新增 33 项离线测试，含捕获失败、提交失败、需求替代、清理未完成和凭证提交中实际 SIGKILL。
- [x] 存量 428 项全部保留；其中观测测试原本要求历史读随目录变更，按新规格改为分别断言快照和当前读取。
- [x] agent_runtime/ 与 docs/runtime.md 未改；没有热交接胶囊、ProbeFrame 或新增/统一执行循环。

全量命令：`PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider --tb=short`，
**461 passed in 62.82s**。所有测试使用 FakeModel/替身传输，不联网，没有真实模型调用。
受限沙箱中最小 `asyncio.run(asyncio.to_thread(lambda: 1))` 也卡在线程退出，导致适配器存量测试超时；
通过权限工具在正常执行环境运行同一测试集后全过，没有修改框架来适配该环境问题。

本阶段文件快照仍全量扫描、按内容去重；交接仍复制可编辑目录，不提前引入增量扫描、快照物化或缓存新布局。
后续已按独立 Stage 2 规格完成下述实现。

## 十五、Stage 2：任务隔离与热交接胶囊（2026-11-27）

依据：[Stage 2 规格](stage-2-warm-capsule.md)；API、兼容、实验详细口径见 [实现说明](stage-2-implementation.md)。

- [x] continue/recompose 按同一任务回找修订，wait 不写替代边；共享用户原话的凭证判定也按任务隔离。
- [x] 当前任务需求采集排除仅在图内可达的其他任务修订，首次新增要求也不能复用旧凭证假完成。
- [x] ContinuationState 六类状态均可引用消息或文件，negative 保存失败尝试的原始引用。
- [x] stable_prefix_v2：规则、显式输入、初始胶囊、原生轨迹；20 项文件清单、总数、树版本及前驱各工具最新凭证。
- [x] 胶囊在创建事务中冻结到现有 context_views.capsule 列；后续 head、文件和替代边变动不改前缀。
- [x] 旧视图迁移保留 v1；read_handoff 可见范围和分页保持不变，胶囊持久化失败回滚目录与游标。
- [x] demo_warm_handoff_real.py 复用同题驱动，合同首项、上游文件预挂载、必选 verifier 检查及独立最终验收。
- [x] 新增 17 项离线测试；两条旧 manifest 断言同步 origin 名称，不削弱原消息和哈希校验。
- [x] agent_runtime/ 和 docs/runtime.md 未改；没有 Stage 3/4、LLM 摘要、新表或新执行循环。

全量命令：`PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider --tb=short`，
**478 passed in 64.18s**；FakeModel/替身传输离线运行，正常权限环境沿用第十四节的沙箱问题处理。

真实 DS 两组均独立验收成功。热交接共 10 步、10 次请求，当前控制组 16 步、16 次请求；
历史 v1 基线为 20 步。当前控制组也已使用 v2 胶囊，因此不能当作重跑的 v1 对照。
热交接三次接手首次成功写入为 2 / 1 / null；pipeline 在 render 阶段已提前实现，末阶段没有再写。
热交接失败读取 0 次；一次并发读取/验证器调用被拒绝，单独重跑检查后通过。
热交接总缓存约 52.03%、后续请求约 73.51%，非缓存输入 18,649；控制组为 16,991。
请求更少不代表非缓存输入一定更少，短样本不用于判断长任务 98% 目标。

现场 `/tmp/steward-warm-handoff-real-log12i3j` 与 `/tmp/steward-handoff-real-3jdwvmy1`，
均有 contexts.db / trace.db / workflow.json；汇总 `/tmp/steward-stage2-comparison.json`。

## 十六、Stage 3：调用栈探针与分阶段缓存观测（2026-11-27）

- [x] `ProbeFrame` 复用现有单步执行，父子工具声明一致，子帧权限收窄。调用方通过 `active_head()` 选择栈顶。
- [x] 父轨迹只追加一条探针返回结果，子帧全文在图内可回读。探针耗尽自动返回，消耗计入父预算，未知结局仍拒绝重放。
- [x] `regime_cache` 分开观测初始化、交接或重组、进出探针和帧内持续推进，缺失用量不补零。
- [x] `demo_probe_real.py` 支持真实双臂和 FakeModel 离线闭环。Stage 3.1 补齐按行内核公证剪报与同帧去重后，全量离线 **510 passed**。
- [x] 最新真实双臂（`/tmp/steward-probe-real-__bfy46h`）独立验收全过：探针进入/返回/持续推进本地均为 100% `append_only`，**父帧重读降至 0 次（总读取 6 次）**；子帧峰值 `28,686` 字节弹栈后即缩至 `8,457` 字节，第二阶段父请求体积从平铺组 `27,792 / 29,957` 字节压降至 **`11,191 / 12,650` 字节（缩减约 59%，token 减半，Step 9 缓存命中 95.3%）**。

推进接口、验收命令及三轮原始数据演进见 [Stage 3 实现说明](stage-3-implementation.md)。
