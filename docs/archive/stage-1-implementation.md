> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 1：实现与验收说明

本轮按 [Stage 1 规格](stage-1-truth-and-snapshots.md) 实现，
总体阶段划分以 [架构路线](architecture-roadmap.md) 为准。
没有修改 `agent_runtime/`、`docs/runtime.md` 或统一执行循环；检查仍经过 BatchRunner。

## 文件真值与选区

`ContextStore` 在新节点提交的同一 SQLite 事务内保存文件树、去重 blob 和节点关联。
覆盖 create、advance、工具结果提交、交接与重组；交接根节点绑定复制后的文件树。
旧库初始化时新增表，不回写历史消息；没有快照的旧节点仍使用原目录读取。

`read_file(context_id=..., path=...)` 对有快照的节点读取保存的原字节，返回原 SHA256、
tree_id 和 blob_sha256；物理目录随后修改或删除不会改变结果。
`read_file(branch_id="current", ...)` 继续读取活动目录，供实施者检查刚写入的文件。
原有人工 `finish` 若发现文件已变化，会追加一个新节点保存最终文件树，不改旧节点。

排除 `.git/.venv/__pycache__/.pytest_cache`，拒绝符号链接和特殊文件。
若 ContextStore 数据库位于工作目录中，精确排除该库及其 journal/WAL/SHM，避免库递归保存自身。
扫描前后核对目录及文件属性，发现捕获期间变动会报错并回滚数据库；没有跨文件系统事务。
本阶段仍全量扫描，按内容去重保存；没有垃圾回收、增量扫描或快照工作目录物化机制。

```python
from agent.views import ContextSelection, FileSelection

head = store.compose(
    "基于原始接口和一次检查结果继续实现",
    "/tmp/steward-next",  # 必须尚不存在
    sources={"implementation": source}, entries=("implementation",),
    inputs=(FileSelection(source, "api.py"),
            ContextSelection(source, message_index=1)),
    tools=("edit", "check"), required_verifiers=("check",),
)
```

选区必须在初始 entries 可达范围内。FileSelection 只接受快照中存在的文件；
旧节点无快照时不能假装它有不可变文件选区。单消息索引越界报 ValueError，
合法 tool JSON 先解包再序列化；message_index=None 保留原节点消息数组投影。
两种选区可混用于 compose/handoff，保持 stable_prefix_v1 四段顺序。
文件证据仍是 user 引用，manifest 记录文件树、blob、路径及分页来源。

## 验收凭证与完成门禁

工具提供方通过 `Tool(..., verifier=True)` 标记检查工具，默认工具行为不变。
compose 校验 required_verifiers 是所选 tools 的子集；执行前再依据实际注册表校验 verifier 标记。
ContextStore 不持有工具实现，因此该标记检查发生在首次 step 领取之前。

验证器调用的实际命令哈希、运行状态、cleanup、returncode、执行后文件树和有效需求节点，
随工具结果节点及执行游标在同一事务提交到 context_attestations。
验证器需要单独占用工具批次；与其他调用并发时返回可修正的失败结果，避免把并发修改后的树
冒充已验证版本。模型可以先修改，再单独检查；不增加执行循环或绕过 BatchRunner。

`store.attestation_status(id, current_tree_id)` 只接受 SUCCEEDED / DONE / returncode=0，
并要求树哈希一致、所关联需求没有 SUPERSEDES 替代边。
树变化返回 workspace_modified，需求过期返回 constraint_superseded；
命令失败与清理未完成分别保留 execution_failed、cleanup_incomplete。
需求版本来自任务根、显式输入、交接目标/约束及已应用的用户意见；不做语义猜测。
Dialogue.receive 仅保存原话，应用涉及任务的修订时才写替代边；普通无动作回复不使凭证失效。

配置门禁后，模型无工具调用试图停止，只有当前分支每个必选验证器都存在 VALID 凭证才 COMPLETE。
否则把原 assistant 回复与 verification_gate_rejected 用户反馈提交到同一个新节点，
保留 RUNNING/READY；消耗一步预算，预算耗尽则 INCOMPLETE。
未配置门禁的视图保持原有停止语义。有效凭证只证明所注册命令的结果，不证明检查本身充分。

handoff/recompose 默认继承门禁，旧分支凭证仅作历史证据，新分支必须重新检查。
调用方可以显式配置接手视图门禁；对人模型的重组提案不能静默丢弃已有必选检查工具。
安全边界、原预算、UNKNOWN 与执行中断不重放语义保持不变。

## 验证范围

新增测试位于 `tests/test_snapshots_and_gates.py`，覆盖历史读回、库迁移、去重、模式、
越界越权、混合选区、四视图共享前缀、改后漏验、缺失检查、预算耗尽、需求替代、
失败退出、清理未完成、门禁继承、数据库回滚与凭证提交中实际 SIGKILL。
原观测回归中一条“历史节点随目录变动”的断言按新规格更新，继续分别验证历史和当前读取。
测试使用 FakeModel 或替身传输，不调用真实模型、不联网。

全量验收：461 项通过，包含原 428 项与新增 33 项；运行环境说明及完整命令见
[handoff.md 第十四节](handoff.md#十四stage-1文件快照结构化选区与完成门禁2026-11-27)。

Stage 1 交付时尚未实现后续阶段；之后的热交接和任务隔离修正见 [Stage 2 说明](stage-2-implementation.md)。
Stage 3 的 ProbeFrame 和 Stage 4 的循环合并仍未实现。
