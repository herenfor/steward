# Stage 2 实施规格书：修复跨任务替代污染 + 确定性热交接胶囊（`stable_prefix_v2`）

> 总体路线见 [architecture-roadmap.md](architecture-roadmap.md)，前置能力见 [stage-1-implementation.md](stage-1-implementation.md)。
> **硬边界**：不改 `agent_runtime/` 与 `docs/runtime.md`；不引入 LLM 生成的交接摘要；不提前实现 Stage 3（`ProbeFrame`）或 Stage 4（循环合并）。

## 一、本阶段要解决的两个问题

1. **修补 Stage 1 审出的跨任务 `SUPERSEDES` 误伤漏洞**：
   当前 `agent/dialogue_apply.py` 在应用任意非空提案时，按整个对话线程把上一条已应用 `intent` 标为 `SUPERSEDES`，且对 `wait` 动作也无条件写入 `supersede(..., source.base_id)`。这会导致修改或暂停任务 B 时，误将无关任务 A 的有效验收章变为 `STALE(constraint_superseded)`；反之若中间穿插了任务 B，还会漏掉任务 A 更早的修订。
2. **消除交接后的“4～5 轮摸底税”（热交接胶囊 `stable_prefix_v2`）**：
   旧版 `handoff` 在系统消息中隐藏了文件列表（仅给 `artifact_count`），也不展示前驱验收凭证状态，导致接手模型前 3～4 轮被迫调用 `read_handoff / read_file / read_context` 摸底。本阶段由内核从不可变快照与凭证表直接投影确定性“桌面现状单”，零模型摘要，同时严保视图内连续请求的 `append_only` 前缀稳定。

---

## 二、具体设计与不变量

### 1. 按任务作用域精确写入 `SUPERSEDES`（修正 `agent/dialogue_apply.py` 与 `agent/attestation.py`）
- **仅当动作改变或推进任务要求时替代**：
  - `action == "wait"` 仅挂起执行游标（`WAITING`），**不得**对原 `base_id` 或旧 `intent` 写入 `SUPERSEDES` 边。
  - `action in {"continue", "recompose"}` 作用于任务 `T` 时：仅对该线程此前**同样作用于任务 `T`（且动作为 `continue` 或 `recompose`）**的已应用 `intent` 写入 `SUPERSEDES` 边；`recompose` 同时对旧游标 `source.base_id` 写入 `SUPERSEDES`。
- **约束采集隔离**：`attestation.constraints(store, branch_id)` 只采集当前任务可达图内的目标/输入及真正作用于本任务的已应用 `intent`，确保修改或暂停任务 B 绝不污染任务 A 的 `VALID` 凭证。

### 2. 扩展 `ContinuationState`（修改 `agent/handoff.py`）
- `goals / constraints / progress / pending / verification` 五个现有字段放宽为同时接受 `ContextSelection` 与 `FileSelection`。
- 新增可选字段 `negative: tuple[ContextSelection | FileSelection, ...] = ()`：用于显式指向前驱踩过的失败尝试/死胡同证据（校验规则同其他字段：必须在源任务可达图内，文件选区必须存在于对应节点快照中）。

### 3. 确定性热交接胶囊与 `stable_prefix_v2`（新建 `agent/capsule.py` 并接入 `ViewContext`）
保持组合视图的四段式前缀顺序不变：
1. **Slot 0 (`system`)**：更新固定规则 `VIEW_INSTRUCTIONS`，告知模型视图胶囊已提供初始工作区文件清单与前驱验收状态，可直接编码或按需 `read_file(branch_id='current', ...)`，无需盲目枚举。
2. **Slot 1 (`user` × K)**：调用方显式排序的 `inputs`（`ContextSelection` / `FileSelection`）。多个阶段视图只要把公共契约（如 `CONTRACT`）排在 `inputs` 首位，即可跨视图共享 Slot 0 + 公共契约前缀。
3. **Slot 2 (`system`, `origin.kind="stage_capsule"`)**：`ContextPacket` 对新组合视图标记 `policy="stable_prefix_v2"`。在原有身份元数据基础上，**仅依据视图根 `view.context_id` 的不可变初始快照**编译以下确定性字段：
   - `workspace_tree_id`：`tree_for(store, view.context_id)`（旧库无快照时为 `None`）。
   - `workspace_files`：取自根快照 `artifact_trees` 的前 `N=20` 项 `[{"path", "size", "sha256"}]`，附 `workspace_file_total` 与 `workspace_files_truncated: bool`（超过 20 个文件时模型仍可用 `read_handoff` 分页）。
   - `handoff`（若是交接/重组视图）：保留状态引用（含新增 `negative`），并附上 `predecessor_attestations`——查询源分支的验收记录，按目标视图根 `tree_id` 与当前替代边计算每项工具的最新 `{tool, status, reason, tree_id}`。
   - **关键缓存不变量（硬约束）**：Slot 2 严禁读取随步骤变化的 `head_id` 或实时工作目录！同一视图从第 1 步推进到第 M 步期间，Slot 0/1/2 的字节与哈希**必须 100% 恒定**，`prefix_diagnostics` 中连续步骤必须保持 `append_only`。
4. **Slot 3**：本视图原生轨迹（保持原序追加）。`read_handoff` 工具行为与可见范围保持不变（非交接视图仍不声明 `read_handoff`，兼容存量测试）。

### 4. 同题对照实验入口（新建 `examples/demo_warm_handoff_real.py`）
- 复用 `examples/handoff_problem.py` 的完全相同四阶段发票任务（`parser → pricing → render → pipeline`），不写任何人工或模型交接摘要：
  - 将 `check_stage` 设为 `verifier=True`，视图启用 `required_verifiers=("check_stage",)`；
  - 四阶段均将 `ContextSelection(contract)` 置于 `inputs[0]`，交接时通过 `FileSelection` 预挂载已完成的上游模块文件（如 `parser.py`、`pricing.py`、`render.py`），后跟当前阶段说明 `ContextSelection(stages[next])`。
- 输出与 `demo_handoff_real.py` 同口径的 `workflow.json`（每阶段 `steps`、`model_attempts`、`turns_to_first_write`、失败读取次数、`prefix_diagnostics`、`provider_cache` 及独立最终验收），供直接对比旧基线（旧基线为总计 20 步，三次交接首次写入分别在第 `4 / 4 / 5` 轮）。

---

## 三、验收标准

1. **离线全量回归**：存量 461 项测试全部通过（注意同步更新受 `stable_prefix_v2` 名称或 `VIEW_INSTRUCTIONS` 文本影响的断言，不得削弱原测试意图）。
2. **新增离线测试（`tests/test_warm_capsule.py`）**：
   - **跨任务 `SUPERSEDES` 隔离**：双任务 `A/B`，更新或 `wait` 任务 `B` 不使任务 `A` 的 `VALID` 凭证失效；穿插任务 `B` 后再次修订任务 `A`，任务 `A` 的旧凭证准确变为 `STALE(constraint_superseded)`。
   - **胶囊内容与视图内前缀恒定**：交接后首轮请求即包含上游文件清单与前驱凭证状态；本视图第 1 步修改文件后，第 2 步请求的 Slot 0/1/2 哈希分毫不差，`previous_in_execution.reason == "append_only"`。
   - **跨阶段前缀复用**：连续三个交接视图（共享相同工具声明与首项 `contract` 输入）在 `prefix_diagnostics` 中准确共享 Slot 0 + `contract` 前缀。
   - **新实验离线通路**：用 `FakeModel` 完整跑通 `demo_warm_handoff_real.py` 四阶段闭环与独立验收（每阶段首轮直接写入、次轮检查、交接，无一次多余摸底读取）。
