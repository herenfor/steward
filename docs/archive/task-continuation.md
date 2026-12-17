> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 跨视图任务接续

目标是让任务在不同上下文组合之间准确、快速地交接，并保留实施和验收能力。
用量观测是辅助信息；任务完成质量、接手后的有效行动和重复工作才是本阶段的验证重点。

`compose` 开始一个新视图；`handoff` 转移一个正在执行的任务。
交接后使用同一个 `step` 入口，执行器不持有私有交接会话。
这是供工作流组合的操作，不强制所有任务逐级交接，也不引入全局判断者。

## 状态是原始引用

`ContinuationState` 的 goals / constraints / progress / pending / verification 分别指向目标、约束、
进展、未决项和验证的原始节点片段。goals 至少一项；其余空字段表示未记录，不表示没有未决问题。
调用者明确指定分类；框架验证引用确实存在且属于源任务已经接入的图，不从模型文字提取事实或生成摘要。
每个字段使用 `ContextSelection`，保留 context ID 和页边界；正文通过 `read_context` 按需回读。
分类不证明内容正确；verification 只是证据，交接及后续修改都不自动宣称通过最终验收。

源任务 head 自动作为新视图的 `predecessor` 来源接入。新工具集合和额外候选显式指定，
旧视图未使用的候选及工具权限不继承。原目标任务文本继续有效，原有工具调用不会作为新执行历史重放。
原始记录仍可沿 parent / sources 回读，新视图可以选择完全不同的初始片段和能力。

## API

```python
from agent.handoff import ContinuationState
from agent.views import ContextSelection

# current 是一次工具步骤完整落盘后返回的 RUNNING / READY head。
state = ContinuationState(
    goals=(ContextSelection(original_contract),),
    constraints=(ContextSelection(original_constraints),),
    progress=(ContextSelection(current),),
    verification=(ContextSelection(original_check_result),),
)
head = store.handoff(
    current, "/tmp/steward-next-workspace", state=state,
    sources={"next_assignment": next_assignment}, entries=("next_assignment",),
    inputs=(ContextSelection(next_assignment),), tools=("edit", "check"),
)
result = await another_executor.step(store, head)
boundary = store.view(head).context_id
record = store.handoff_record(boundary)
```

`ContextWorkbench.handoff` 提供同样的接口。`handoff_record` 接受源 head 或目标视图根 ID；
执行应使用 `handoff` 返回的新 head。模型系统引用中直接列出接续状态的引用和产物数量。
交接视图额外提供 `read_handoff(offset=0, limit=20)`，每页至多 50 个文件版本。
当前产物通过 `read_file(branch_id='current', path=...)` 读取；context ID 选择的是来源自己的目录。

## 执行与文件边界

- 仅当前 RUNNING / READY head 可交接；PENDING、ACTIVE、UNKNOWN、已停止或旧 head 均拒绝。
- 复制当前工作目录，校验复制前后源文件和目标文件的 SHA256、大小、权限一致，记录相对路径清单。
- 同一 SQLite 事务提交目标视图、接续记录与执行状态；源游标变为 TRANSFERRED，不能再 step。
- 目标沿用原任务的下一步、最大步数、失败次数和重试上限；交接不能刷新预算。
- 同一源 head、相同配置重复调用，返回既有目标的当前 head；不同配置拒绝，不另建接手者。
- 准备异常回滚数据库并移除本次新建目录；已有目录不覆盖、不清理。

当前目录复制排除任意层级的 `.git` / `.venv` / `__pycache__` / `.pytest_cache`。
其余必须是普通文件或目录；符号链接和特殊文件拒绝。依赖环境由执行器提供，不复制虚拟环境。
源目录应由框架管理，调用者不要在交接时并发改动它；这不是文件系统沙箱或完整版本控制。
清单记录交接时刻的版本，目标可以继续编辑，不声称旧 hash 就是当前版本或旧验收仍有效。
Stage 1 已保存新节点的内容寻址文件快照，历史 context_id 读取不再随目录变化；
交接仍通过现有复制路径准备可编辑目录，尚未改成从快照物化工作目录。
有门禁的任务默认继承 required_verifiers，来源检查只作历史证据，目标分支需重新验收。
完整接口及旧库兼容边界见 [Stage 1 说明](stage-1-implementation.md)。
Stage 2 接手输入会投射初始文件清单与前驱验收状态；状态字段可用文件或单消息选区，
negative 可显式引用失败尝试。胶囊固定在创建时刻，后续文件读取和本分支验收仍基于当前状态；
同题新示例与对照数据见 [Stage 2 说明](stage-2-implementation.md)。

SIGKILL 若发生在文件复制与事务提交之间，数据库回滚，源任务仍保留 READY，目标目录可能遗留。
重试不会猜测、覆盖或自动删除遗留目录；检查后选择新路径，或由调用者清理。没有跨外部文件系统事务。
运行工具期间中断仍遵循原有 UNKNOWN / 不重放语义；本轮不改动 agent_runtime/。

## 验证与下一步

`tests/test_handoff.py` 离线覆盖跨视图实施、连续交接、原始证据、权限、预算、幂等、失败反馈、
复制和数据库故障、外部改动、文件版本与真实 SIGKILL；所有命令经 BatchRunner。
同一测试文件用 FakeModel 跑完整四阶段示例，执行真实文件写入及固定联合检查，不联网。

`PYTHONPATH=. .venv/bin/python examples/demo_handoff_real.py` 使用已有 DS 配置。
四个视图依次实现解析、计价、渲染和整合，三个交接点按固定验收命令安排。
每轮重开数据库、替换 Agent / 模型 / BatchRunner；接续状态保留原始引用，不生成交接摘要。
现场保存 contexts.db / trace.db / workflow.json 及各阶段目录，包含接手后首次写入轮数、
完成阶段所需步骤、实际请求尝试、文件写入和最终验收。传输重试计入实际请求，不当作新任务步骤。

当前仍由调用者安排交接时机和下一视图；模型可在其中自行读取、实现和处理工具失败。
现已增加对人 agent 的受校验提案：继续、局部等待或按新意见重组；见 [用户意图接续](user-intent.md)。
需要多任务、重复运行及同条件对照，才能判断交接速度和最终效果是否改善。

## 2026-11-27 DS 现场

首轮 `/tmp/steward-handoff-real-m4_t2inr`：四视图、三次交接、24 步（26 次实际请求，
含两次安全边界传输重试），四个模块各写一次，联合检查通过，完成阶段文件均保留。
接手后的首次写入分别在第 5 / 6 / 5 轮；11 个失败工具暴露了工作目录选择不清楚的问题。

随后明确当前目录 selector、read_file 的参数约束，并仅向接续视图提供 read_handoff。
复测 `/tmp/steward-handoff-real-674sy7q7`：20 步、23 次实际请求（3 次传输重试），
接手后的首次写入分别在第 4 / 4 / 5 轮；29 个工具成功、3 次失败均为读取尚不存在的模块。
共写入五次，render 在自己阶段修改一次；之前完成的模块未重写，最终联合检查通过。
额外由 BatchRunner 运行最终固定验收，结果保存 independent-final.json，不依赖模型自述。
两轮墙钟时间约 79.5 / 78.3 秒；请求变化与模型随机性、传输重试共同影响时间，不能推出速度优势。

这两轮使用早期版示例入口，workflow.json 的 requests 实为已提交步骤数，不含传输重试；
真实请求数取 observations.model_attempts。当前入口已分别记录 steps / model_attempts，
并在阶段检查之后自动追加独立最终验收。该统计与最终验收路径另有完整离线示例测试。
