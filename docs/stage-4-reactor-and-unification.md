# Stage 4 实施规格书：协议循环收拢、`trap_blocked` 软中断与安全边界反应堆

> 总体路线见 [architecture-roadmap.md](architecture-roadmap.md)，前置能力见 [stage-3-implementation.md](stage-3-implementation.md)。
> **硬边界**：不改 `agent_runtime/` 与 `docs/runtime.md`；不中断正在 `ACTIVE` 执行的子进程；离线测试一律用 `FakeModel`；不提前实现 Stage 5/6。

## 一、本阶段要解决的三个核心问题

1. **消除只读协议循环的重复造轮子**：当前 `ContextWorkbench._decide` 与 `dialogue.propose` 各自手写了一套近似的“模型观测 → 只读工具填充 → 单独提交校验 → 协议错误回填”循环。需提炼共用驱动，不改变二者对外签名与恢复语义。
2. **补齐任务内部主动挂起原语（`trap_blocked`）**：当前只有外部 `Dialogue` 能把任务置为 `WAITING`；当实施视图内部发现需求歧义或前置条件缺失时，缺少合法软中断，只能瞎猜或假装完成。
3. **打通常驻 Bot 的“安全边界反应堆（`BoundaryReactor`）”与长跑基准**：用户消息在任务执行途中到达时，无需手工对齐 `READY` 边界或手写 `/tmp` 目录分配，由反应堆在安全边界自动完成收信、探针排空、提案规划、目录池分配、原子应用与多任务推进，并用 40+ 步长任务验证 `steady_step` 缓存表现。

---

## 二、具体设计与不变量

### 1. 共用受控协议轮次驱动（新建 `agent/protocol_turn.py`，重构 `collaboration.py` 与 `dialogue.py`）
- 提炼统一的受控轮次辅助入口，统一处理：`ContextPacket` 封装与 `complete()` 观测、`validate_calls`、只读 `ContextReader.fill`、单独提交工具的 `BatchRunner` `TaskSpec` 校验，以及 `ModelResponseError` 修复预算计数。
- **兼容硬约束**：`ContextWorkbench.decide(...)` 与 `Dialogue.propose(...)` 的参数、返回结构、异常类型（如 `DecisionRepairLimitExceeded`）和 trace 事件名**保持 100% 向后兼容**，存量 510 项测试不得破损。

### 2. 协同软中断 `trap_blocked`（修改 `agent/views.py`、`agent/view_tools.py`、`agent/dialogue_store.py`）
- **显式开关**：`compose` 与 `handoff` 新增可选参数 `trap_enabled: bool = False`（默认 `False`，持久化到 `context_views` 新增列 `trap_enabled INTEGER NOT NULL DEFAULT 0`，`handoff / recompose` 默认继承，确保旧视图工具声明哈希不变）。
- **工具契约**：当 `trap_enabled=True` 时，`ViewTools` 额外声明 `trap_blocked(question: str, options: list[str] = [], evidence: list[dict] = [])`：
  - 仅允许在**父视图**中单独调用（混批或在 `ProbeFrame` 子帧中调用均返回权限错误反馈；子帧遇到问题应先 `return_probe` 回父帧）。
  - 校验：`question` 非空且 `<= 1000` 字符；`options` 为 `0..5` 个不重复非空字符串；`evidence` 若提供则复用 Stage 3.1 的消息/文件/行切片校验逻辑（附 `kernel_verified` 剪报）。
- **状态转换与前台可见性**：
  - 表 `context_blockers(cursor TEXT PRIMARY KEY REFERENCES context_branches(id), context TEXT NOT NULL REFERENCES context_nodes(id), question TEXT NOT NULL, options TEXT NOT NULL, evidence TEXT NOT NULL)`。
  - 在 `complete_step` 同一事务内：追加 assistant 调用与 `role="tool"` 结构化挂起结果，保持 `branch.state='RUNNING'`，将 `context_execution.phase` 置为 `'WAITING'`（消耗 1 步预算），写入 `context_blockers`。
  - `Dialogue.snapshot()` 的每个任务项新增 `"blocked"` 字段（无阻塞时为 `None`，有阻塞时返回 `{context_id, question, options, evidence}`），使对人 agent 与宿主可直接读取阻塞问题与选项。
  - 当后续 `dialogue.apply` 对该任务执行 `continue` 或 `recompose` 时，在同一事务内清除旧游标的 `context_blockers` 记录并恢复推进。

### 3. 安全边界反应堆与工作目录池（新建 `agent/reactor.py`）
- **`WorkspacePool(root: Path)`**：按单调序号为 `recompose` 自动分配不重叠的新目录（如 `root / f"{task}-r{seq:03d}"`），准备失败沿用原有清理回滚，免去调用方手写临时路径。
- **`BoundaryReactor(store, dialogue, executor, *, front_model=None, workspace_pool, max_parallel=2, trace=None)`**：
  - `receive(text, *, message_id=None) -> str`：随时接收用户原话写入 `dialogue.receive(...)`（幂等），**绝不取消或打断正在运行的 `step()`**。
  - `sync_dialogue() -> dict | None`：当 `handled < revision` 时：
    1. 若待协调任务当前处于 `PROBING`（探针子帧尚未结束），先推进该探针直至弹栈回到父游标 `READY`（或子帧预算耗尽自动弹栈），确保不卡在半截栈帧上协调；
    2. 调用 `dialogue.propose(...)` 生成提案，为其中所有 `recompose` 动作从 `workspace_pool` 分配目录并调用 `dialogue.apply(...)`，返回应用结果（含自然语言 `reply`）。
  - `step_all() -> dict` / `run(max_rounds=100) -> dict`：每轮先检查并处理未同步的用户新意见（安全边界拦截），再并行推进所有处于 `PENDING` 或 `RUNNING + READY`（含活跃探针栈顶）的任务各一步，直至所有任务进入终态（`COMPLETE / INCOMPLETE`）或全部挂起（`WAITING`，等待用户回答），绝不在无可执行任务时空转死循环。

### 4. 长周期综合实验入口（新建 `examples/demo_long_horizon_real.py`）
- 构造 **双任务并行 + 多源探针公证剪报 + 中途 `trap_blocked` 提问 + 用户插话变更需求（触发 `SUPERSEDES` 与局部重组）+ 多模块连续推进（总计 25～45+ 请求步）** 的完整闭环：
  - 支持 `FakeModel` 离线完整跑通与真实 `deepseek-flash` 运行；
  - 输出分阶段 `regime_cache`（重点报告长序列 `steady_step` 的成对有效缓存命中率、非缓存 token、跨任务隔离有效性及最终独立验收）。

---

## 三、验收标准

1. **存量回归**：原有 510 项离线测试全部通过。
2. **新增离线测试（`tests/test_reactor_and_traps.py`）**：
   - **协议驱动统一回归**：`decide` 与 `propose` 的协议错误修复、重试耗尽、原生/纯 JSON 提交行为保持一致且无回归。
   - **`trap_blocked` 完整闭环**：验证参数/越权/子帧调用拦截；父视图触发后准确进入 `WAITING` 并在 `Dialogue.snapshot()` 暴露问题、选项与 `kernel_verified` 剪报；用户经 `Dialogue` 回复 `continue` 或 `recompose` 后自动解除阻塞继续完成门禁验收。
   - **运行途中插话无损调度**：模拟任务 A 在子进程执行（或探针探索）期间到达用户新消息，验证子进程不被中途杀死，完整步骤落地后 `BoundaryReactor` 自动完成探针收口、提案规划、`WorkspacePool` 分配与局部应用，无关任务 B 不受干扰且凭证保持 `VALID`。
   - **长任务离线通路**：用 `FakeModel` 完整驱动 `demo_long_horizon_real.py` 全流程并通过独立最终验收。
