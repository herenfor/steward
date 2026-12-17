> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 用户意图驱动的上下文接续

目标是让用户通过正常交流改变任务推进方式：相关工作可以等待、继续，或携带当前产物进入新上下文。
用户不需要理解内部图结构；对人 agent 只读取证据、理解意图和提出安排，不执行实现、命令或测试。
多个执行视图仍由共享执行器推进。用量与缓存是工程约束，任务接续与最终效果是验证重点。

## 三种不同的记录

- 原始意见：`Dialogue.receive` 保存用户原话，创建独立不可变节点，不把整个会话链自动交给执行者。
- 模型解释：对人 agent 提交自然回复及结构化提案，解释与原话分别保存，不把解释冒充用户原文。
- 实际生效：`apply` 校验后提交的应用记录是执行变化的依据；提案生成不等于工作已经调整。

对人 agent 可用 read_context / read_file / inspect_task / submit_plan。
没有 shell、写文件、运行检查、分支实施等工具；未列出的工具被拒绝并反馈给模型。
读取范围由调用方提供的任务和来源确定，可沿原始引用回读，不装载所有来源全文。
自然回复使用用户熟悉的名称，内部 ID、阶段和工具细节留在提案中，除非用户主动询问。

## 最小 API

```python
from agent.dialogue_store import Dialogue

# 所有任务先运行到完整步骤边界；head_a / head_b 是当前 RUNNING / READY head。
dialogue = Dialogue.create(
    store, "user", existing_conversation_directory,
    tasks={"invoice": head_a, "audit": head_b}, sources={"contract": contract_id},
    capabilities={"invoice": ("write_result", "verify"), "audit": ("progress",)},
)
intent_id = dialogue.receive("税率确定5%，保留已准备的基数，换个上下文接着做。", message_id="client-123")
plan = await dialogue.propose(front_model, runner, trace=trace)
# 模型选动作与证据；调用方分配目录，模型不决定文件系统绝对路径。
applied = dialogue.apply(plan["id"], workspaces={"invoice": unused_directory}, trace=trace)
print(applied["reply"])
messages = dialogue.messages()  # 只有用户原文和已应用回复，可直接呈现为正常交流。
# 重开数据库后用 Dialogue(store, "user") 接续。重复消息 ID 不产生第二份用户意见。
```

每个动作包含 task / expected_head / action / reason / assignment / context_ids / tools。
`continue`、`wait` 要求 assignment=null、tools=[]；`recompose` 要求明确的新任务说明与所选能力。
对话本身可提交 actions=[]，不会改变执行。模型格式、范围或权限错误会反馈修正，且有修正上限。
同一提案的多项动作在一个数据库事务中应用，相关任务的更新成功后一起提交。

| 动作 | 生效行为 |
|---|---|
| continue | 保留当前执行历史，接入原始意见和提案引用；等待中的任务恢复 READY |
| wait | 只暂停指定任务，执行 phase=WAITING，不能领取步骤；其他任务可以继续 |
| recompose | 使用更新后的任务说明创建新视图，校验并复制当前产物，原游标停止，新视图继续 |

重组自动保留原始意见、解释及前驱引用；新输入只包含原始意见和明确选择的证据，不复制旧工具历史。
新任务说明表达当前理解，旧目标与旧检查保留为历史证据；原来的通过记录不代表新要求已通过。
步骤数、上限、失败计数和重试预算继承原任务，交流及等待不刷新预算。
`context_handoffs` 保留产物清单，`dialogue_recompositions` 关联新视图与意见/提案。

## 版本、恢复与当前限制

提案绑定用户意见 revision 及相关任务的 expected_head；新意见或任务推进会使旧提案失效。
不相关任务在规划期间推进，不强制使整个提案失效。相关任务进入 ACTIVE、停止或 UNKNOWN 时不能应用。
接收意见可以发生在 ACTIVE 期间；调用方在完成当前步骤后安排提案与应用，不中途改写正在运行的工具。
当前没有自主调度、自动排队等待安全边界、超时唤醒、创建全新任务或跨任务依赖推导。

WAITING 是 agent 层游标状态，不修改 agent_runtime/ 的工具状态机。
同一提案重复应用返回已提交的应用记录，不再次复制或追加；记录中的 head 是应用时的边界。
继续运行时通过 dialogue.snapshot() 获取任务当前 head，避免把旧应用记录当成当前执行位置。
已经处理的同一轮对话不会反复请求模型、重复应用。新消息会进入下一 revision。
只在 apply 成功后对外发布正常回复；未应用提案不进入 dialogue.messages() 或后续的正常交流历史。

准备失败回滚所有任务变化，并移除本次创建的目录。SIGKILL 可能遗留目录，但数据库不会半提交；
重试不覆盖遗留目录，可核查后选择新路径。文件复制的排除项、符号链接限制同 task-continuation.md。
应用记录与另一个 trace 数据库不能跨库原子提交；以应用表为准。trace 写入失败不删除已提交产物。
尚未实现通用的产物依赖与验收失效索引；模型判断保留范围，框架保存引用并验证边界、权限和文件复制。

## 请求布局与观测

组合视图现在先放固定系统规则及选定原文，再放视图身份元数据、原任务和原生工具历史。
实际 head 保存在 ContextPacket manifest，同一视图连续推进时保留既有消息前缀，只追加新消息。
运行中新增来源也追加通知；具体布局、旧数据兼容和缓存指标见 [上下文编译](context-cache.md)。
对人 agent 的动态执行状态放在本次交流输入后部，读取和修正过程继续追加。
这只是移除明显的前缀破坏，不实现任意 KV 拼接、缓存保证或完整的缓存感知编译策略。
厂商能力以官方接口为准；兼容网关实验的 usage 只能作为该次请求的反馈。

模型尝试、只读工具、提案修正及可选 dialogue_applied 事件可进入 SQLiteTrace。
metrics 增加 coordination_protocol_errors / coordination_proposals / coordination_applications；
最后一项统计已写入 trace 的应用事件，数据库应用表仍是恢复依据。

## 用户意图接续阶段验证（2026-11-27）

全量离线测试 **413 passed in 61.45s**，两个原有离线演示通过。
新增测试覆盖四任务局部调整、原文与解释分离、协议纠正、权限和安全边界、意见及 head 过期、
并发期间无关任务推进、预算继承、幂等重开、复制失败回滚、实际 SIGKILL 和完整离线演示。
`agent_runtime/` 与 `docs/runtime.md` 未修改。

真实现场：`/tmp/steward-intent-real-gmjb85p8`，含 contexts.db、trace.db、workflow.json 和工作目录。
初始四个任务由明确标注的 FakeModel fixture 准备；对人 agent 和重组后的实施者使用 openai-compatible / deepseek-flash。

- 三轮正常交流：暂缓发票和副本 → 确认 5% 并重组发票 → 查询结果。
- 等待期间，审计和独立校验由 fixture 驱动完成真实文件操作；它们没有被重组或停下。
- 新实施者运行五轮，第三轮首次写入；每轮重开上下文库、更换执行实例，继承原预算。
- 固定独立验收得到 **105.00 CNY**；subtotal=100、准备次数=1，原目录仍为 110.00 CNY。
- 副本保持 WAITING；最后一次对人回复 actions=[]，只汇报已有结果。

共 19 次真实模型尝试（含一次显式传输重试）、33 个成功工具结果、21 次来源读取。
18 次返回报告 input/output=53,974/5,485 tokens、cached input=35,328；一次传输异常无 usage。
这些是兼容网关对本次实验的反馈，不代表官方缓存承诺，也不能由单次实验推断性能优势。
五轮实施请求的首条系统消息哈希一致；这只验证稳定前缀布局。
此现场生成时尚未加入可选 dialogue_applied trace 事件，三次应用以 contexts.db 为准，没有回填旧事件。
