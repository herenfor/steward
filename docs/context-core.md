> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 上下文组合核心

steward 的基础单位是可引用的上下文。执行器根据任务、选定证据和工具集合推进它，
执行过程仍存回上下文图。一次执行不需要一个独占的 Agent 实例，也不要求先分支、再集中收敛。
这应成为项目持续发展的核心接口；具体协作流程由调用者在这些操作之上组织。
设计目标是改善任务执行、交接与效果；用量指标只提供辅助观测。
用户原话可经对人角色解释，在安全边界选择继续、等待或重组接续，见 [用户意图接续](user-intent.md)。
整体思路与待讨论问题见 [设计快照](design-status.md)；请求布局及缓存验证见 [上下文编译](context-cache.md)。

## 三个不同的范围

| 范围 | 含义 | 是否把正文送给模型 |
|---|---|---|
| catalog 候选目录 | 调用者批准可接入的来源，名称映射到 context ID | 否；`list_sources` 分页返回引用 |
| entries / attached 已接入来源 | 当前视图可以沿 parent / sources 引用回读的范围 | 否；接入只增加图中的来源引用 |
| inputs / 显式读取结果 | 初始明确选中的节点片段，以及本视图工具调用读到的内容 | 是；与本视图自己的执行过程一起输入 |

接入节点后，其原始 parent / sources 链可以显式回读，但不会自动展开正文。
候选目录可以很大，初始输入可以很小；有完整查看权，不等于每次必须装载全部内容。
初始片段以带来源的引用保存，构造模型输入时才按页读取，并作为引用证据包装；
来源中的 assistant / tool 消息不会变成本轮正在执行的工具协议。
每轮输入现在由 ContextPacket 封装并记录组成与来源，正文保持原样；用量及基线见
[ContextPacket 与请求观测](context-observation.md)。尚未新增输入裁剪或自动组合策略。
新视图的身份段已扩展为冻结的初始工作区胶囊 stable_prefix_v2，包含文件清单和前驱验收状态；
同一视图持续推进时胶囊不变。旧视图保留 v1，详见 [Stage 2 说明](stage-2-implementation.md)。

## 最小操作

- `compose`：用任意已存在节点组成一个新执行视图。来源不要求有共同基线，视图拥有新的空工作目录。
- `offer_sources`：调用者在安全步骤边界提供新的候选，包括运行开始后才产生的节点；不自动接入。
- `attach_context`：调用者或模型接入已批准来源，只追加引用，不复制来源历史或文件。
- `ContextSelection`：调用者明确选择初始节点片段，最多每页 4000 字符；message_index 可选单消息。
- `FileSelection`：选择已接入来源节点快照中的文件片段，保留文件树及 blob 版本。
- `list_sources / read_context / read_file`：模型发现候选，并分页读取已接入的原始证据和产物。
- `step`：沿用现有执行循环推进一轮。工具由本视图选择，所有执行仍经过 `BatchRunner`。
- `handoff`：安全边界转移同一任务，校验并复制当前产物、保留原始状态引用及预算；源游标停止。
  API 和故障边界见 [跨视图任务接续](task-continuation.md)。

已停止视图的结果和中间节点可以成为另一个视图的来源。新视图只得到自己获准的来源；
不会继承旧视图未使用的候选目录或工具权限。局部整合、多个局部判断、交叉检查、再次分工
都可以由这些操作组成，不要求存在一个接收所有正文的全局判断者。

`fork / decide / continue_from` 保留为已有的流程入口：适用于共同基线上的并行实现、
明确的决策提交和文件整合。它们与新视图复用上下文存储、执行游标和 step，不构成唯一流程。

## 使用示例

```python
from agent.views import ContextSelection

# a、b、c 是互不相关的已有节点，也可以来自不同任务。
head = store.compose(
    "核对接口与测试证据，必要时读取实现来源，再写验证报告",
    "/tmp/steward-review-new",  # 必须是尚不存在且不与已有上下文目录重叠的路径
    sources={"contract": a, "implementation": b, "tests": c},
    entries=("contract",),
    inputs=(ContextSelection(a, offset=0, limit=1500),),
    tools=("write_report", "run_check"),  # 执行器注册表中已有的工具
)
view_id = head
result = await executor.step(store, head)
if result.state == "RUNNING":
    # 新证据的产生和是否提供由调用者安排；模型决定是否接入并读取。
    head = store.offer_sources(result.context_id, {"new_test_run": d})
    result = await another_executor.step(store, head)
view = store.view(view_id)  # 稳定入口；返回当前候选目录及 execution_id
```

工具注册表由执行器共享，视图只选择名字；不会修改全局工具定义。
未选择的工具或未接入来源访问会形成失败结果反馈给模型，允许在同一上下文里修正。
可信工具提供方可以返回 `CommandSpec`，或自行处理路径的 `TaskSpec` 协程；二者都交给 BatchRunner。

## 持久化与边界

视图初始定义存入 `context_views`；候选新增记录在追加节点对应的 `context_view_offers`，
原定义不覆盖。接入操作追加 parent / sources 节点；消息正文仍只保存各自的新增部分。
来源操作不增加模型步数，也不重置预算。调用者使用返回的新 head；旧 head 不能领取新步骤。
视图根 ID 可用于查询当前定义；继续执行时使用 `store.branch(view.execution_id).head_id`。

调用者只能在 PENDING 或 RUNNING / READY 边界提供、接入来源；模型接入发生在当前 ACTIVE
步骤内部。重开数据库、更换模型和执行器后可以继续 READY；ACTIVE 中断仍拒绝重放。
未配置门禁时，停止仅表示模型认为完成；配置 required_verifiers 的视图须有针对当前文件树与需求版本的有效凭证。
检查缺失或失效时反馈给模型继续推进，预算耗尽则 INCOMPLETE；见 [Stage 1 说明](stage-1-implementation.md)。
模型传输错误沿用原有边界，不隐式重试。

本版没有自动调度、摘要、检索、token 预算或自动选择最佳上下文的策略。
初始选择及工具集合固定；需要改变重点时，用原始引用组成新视图，已经读入的过程不会自动消失。
可达性和工具选择是框架的访问范围约定，目录隔离不构成系统权限沙箱。
新节点的 context_id 文件读取使用不可变快照；branch_id 仍读实时目录，旧库无快照节点回退原逻辑。
上下文库仍按单写入进程使用，没有跨进程租约。TaskSpec 沿用执行层不落盘的边界。
引用共享避免存储与隐式装载的副本；已选证据和自身过程仍随 API 请求发送，不共享模型内部缓存。

## 验证

`tests/test_views.py` 离线验证跨根组合、候选/接入/输入分离、按页读取、原生工具消息引用、
运行中提供新来源、权限不继承、工具选择、换实例续跑、预算不重置、活动步骤拒绝外部修改及准备失败回滚。
四个视图还验证了共享同一个模型、工具注册表及执行器时，各自的工具选择和写入目录不会串用。
真实模型示例为 `examples/demo_views_real.py`，固定计算和验收命令由 BatchRunner 执行，现场启动时打印。
实验用于验证这些组合操作能工作，不证明协作质量、时间或成本优势。

2026-11-27 真实 DS 实验通过，现场为 `/tmp/steward-views-real-a_cub6e6`，trace run 为 `views`：

- 订单、账户、配送、税务是四个独立根节点；另有一份未使用的历史来源。
- 初始只接入并选择订单正文；税务节点在第一个模型步骤结束后才创建并提供。
- 模型自行分页发现、接入账户/配送/税务并读取文件，历史来源未接入也未读取。
- 11 个已提交模型步骤、13 次工具调用；每轮重新打开库并创建 Agent / 模型 / BatchRunner。
- 模型计算并写入 118.65 CNY，通过固定的独立验收命令；来源文件与视图原定义保持不变。
- 未调用 fork / decide / continue_from，库中没有决策或接续记录。
- 一次模型传输失败由实验封装在 READY 边界显式重试；库不自动重试，已执行工具未重复。
