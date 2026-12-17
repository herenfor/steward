# Stage 3 实施规格书：调用栈式探针子帧（`ProbeFrame`）与四阶段缓存观测

> 总体路线见 [architecture-roadmap.md](architecture-roadmap.md)，前置能力见 [stage-2-implementation.md](stage-2-implementation.md)。
> **硬边界**：不改 `agent_runtime/` 与 `docs/runtime.md`；**不新建独立模型循环**（探针子帧必须复用现有 `step()` 单步推进与恢复机制）；不提前实现 Stage 4/5/6。

## 一、本阶段要解决的核心问题

在长任务中，80% 的工具调用属于“翻候选来源、读多份文件、试错排查”的高噪音探索。若留在主视图中，后续每一步都要为过时废料重复付费并稀释注意力；若切 `handoff` 或传统子代理，则会因改写系统提示或工具列表而**粉碎 KV 缓存前缀**，或依赖不可靠的纯文本摘要回传。

本阶段引入**调用栈式探针子帧（`ProbeFrame`，即“草稿纸机制”）**：
1. **压栈零冷启动**：子帧直接垫在父视图当前完整消息前缀之后，且**保持 API 工具声明（`tools` schema）与父视图 100% 一致**，从而在进入子帧第 1 步时直接复用父前缀缓存。
2. **执行层权限收窄**：子帧仅允许执行父视图能力子集（默认只读），越权调用在 `ToolRegistry.build()` 层拦截反馈，不破坏头部工具声明哈希。
3. **弹栈折叠噪音**：子帧调用 `return_probe` 提交简明结论与**经校验的原始证据引用**后，子帧探索轨迹留存在 `ContextStore` 图内备查，但从父视图活跃输入中**整块弹出**，父视图仅追加一条结构化返回结果，下一步继续命中原父前缀缓存！

---

## 二、具体设计与不变量

### 1. 启用方式与工具声明恒定契约（修改 `agent/views.py`、`agent/view_tools.py`）
- `compose` 与 `handoff` 增加可选参数 `probe_enabled: bool = False`（默认 `False`，确保全部存量 478 项测试工具数量与前缀零变化；持久化到 `context_views` 新增列 `probe_enabled INTEGER NOT NULL DEFAULT 0`）。
- 当 `probe_enabled=True` 时，`ViewTools` 统一额外声明两个内置工具（父帧与探针子帧声明**完全相同**的 `definitions()`，保证 `cache_tools_sha256` 恒定）：
  - `spawn_probe(goal: str, tools: list[str] = [], max_steps: int = 6)`：在父视图中单独调用（禁止与其他工具混批）；在子帧中调用直接按权限错误拒绝（禁止嵌套子帧，保持单层栈清晰边界）。
  - `return_probe(conclusion: str, evidence: list[dict])`：仅在子帧中允许单独调用；在父视图中调用返回明确错误反馈。

### 2. 栈帧状态与预算继承（新建 `agent/probes.py`，复用 `ContextStore` 游标）
- **表结构**：`context_probes(probe_cursor TEXT PRIMARY KEY REFERENCES context_branches(id), parent_cursor TEXT NOT NULL REFERENCES context_branches(id), anchor_head TEXT NOT NULL REFERENCES context_nodes(id), goal TEXT NOT NULL, allowed_tools TEXT NOT NULL, call_id TEXT NOT NULL, result_context TEXT REFERENCES context_nodes(id))`。
- **压栈（`spawn_probe` 执行与 `complete_step` 提交）**：
  - 校验：`goal` 非空；`tools` 必须是父视图 `view.tools` 的子集，且**不得包含非验证型写工具以外的未授权工具**（默认 `tools=[]` 表示仅允许只读视图工具 `read_context / read_file / list_sources / attach_context` + `return_probe`）；`1 <= max_steps <= remaining_parent_steps`（若父视图剩余步数不足 2 步则拒绝开启探针，因为压栈与返回后父视图至少还需推进）。
  - 原子状态转换：父游标写入本次 `spawn_probe` 的 assistant 调用节点作为 `anchor_head`，并将父 `context_execution.phase` 置为 `'PROBING'`；创建 `probe_cursor`（共享父 `workspace`，`state='RUNNING'`, `phase='READY'`, `max_steps=probe_max_steps`, `max_retries=parent.max_retries`）。
- **单步推进与栈顶解析**：
  - 新增 `store.active_head(context_id)`（或让 `workbench.step` / 显式调用获取当前活跃栈顶）：当父游标处于 `PROBING` 时，栈顶为未结束的 `probe_cursor.head_id`；直接对处于 `PROBING` 的旧父 `head` 调用 `step` 报 `ContextNotReady`。
  - 子帧每一步完全复用 `advance()`（含 `ACTIVE / READY / UNKNOWN` 崩溃保护与模型传输重试释放）。
- **弹栈返回（`return_probe`）与预算耗尽回退**：
  - `evidence` 每项支持 `{"context_id": ..., "message_index": ...}` 或 `{"context_id": ..., "path": ...}`（至少 1 项，且必须在当前已接入可达图与快照中真实存在；`conclusion` 非空且 `<= 1000` 字符；非法格式通过工具失败回填子帧修正，不直接崩溃）。
  - 验证通过后，在同一事务内：
    1. 子帧 `probe_cursor` 标为 `COMPLETE`（`phase='DONE'`）；
    2. 父游标在 `anchor_head` 之后追加**单条**对应 `call_id` 的 `role="tool"` 结果节点（内容含 `probe_head_id`、`conclusion`、规范化 `evidence` 及子帧消耗步数，且节点 `sources=(probe_head_id,)` 保留完整图可达性！）；
    3. 父游标 `next_step` 增加子帧实际消耗步数（**探针步数计入父任务总 `max_steps` 预算，严禁借探针无限刷步数**），若未超限则恢复 `phase='READY'`，否则标为 `INCOMPLETE`。
  - 若子帧耗尽自身 `max_steps` 仍未提交 `return_probe`：子帧标 `INCOMPLETE`，自动弹栈向父游标回填 `{"state": "INCOMPLETE", "probe_head_id": ..., "error": "probe step budget exhausted without return_probe"}`，恢复父游标（按总预算置 `READY` 或 `INCOMPLETE`），绝不卡死父任务！

### 3. 子帧零冷启动编译（`ProbeContext.request_parts()`）
- 构造模型请求时，子帧严格拼接：
  1. 父视图在 `anchor_head` 时刻的完整 `request_parts()`（含父 `spawn_probe` 的 assistant 消息）；
  2. 一条匹配 `call_id` 的 `role="tool"` 帧入口提示（说明当前处于临时探针帧、`goal`、可用工具范围及完成时单独调用 `return_probe`）；
  3. 子帧自身的原生轨迹消息。
- **核心缓存效果**：子帧第 1 步与父视图压栈前最后一步共享全部前序消息与完全相同的工具声明；子帧弹栈后，父视图下一步相比 `anchor_head` 仅多出 1 条精简 tool 结果，中间探索消息彻底消失！

### 4. 四阶段缓存指标拆分（扩展 `agent/cache.py` 与 `agent/metrics.py`）
- 在 `ContextPacket` state / 请求观测中标识请求所属 `regime`（旧记录缺省归类）：
  - `cold_init`：非交接根视图的首轮请求；
  - `recompose_boot`：交接/重组视图的首轮请求；
  - `probe_enter` / `probe_return`：进入探针子帧的首轮请求，以及弹栈返回父视图后的首轮请求；
  - `steady_step`：同一帧内后续连续推进请求（长任务 98% 缓存目标的考核区间）。
- `summarize()` 新增 `regime_cache` 按上述分类分别统计请求数、本地 `append_only` 比例及成对有效 provider `hit_fraction`（缺失仍不补零）。

### 5. 多源排查对照实验入口（新建 `examples/demo_probe_real.py`）
- 构造含 **6 份冗长业务来源（含干扰项与跨文件规则，总计约 15～20KB）** + **两阶段连续实现（先写 `settlement.py` 过检查，再在同一视图继续写 `summary.py` 过最终检查）** 的固定题目：
  - `demo(root, *, use_probe=True/False)` 支持同题双臂对照与离线 `FakeModel` 注入。
  - 对比记录后半程（第二阶段）主视图单次输入字节/`input_tokens`、`probe_enter` 与 `probe_return` 的前缀/缓存命中率、总非缓存输入及独立最终验收。

---

## 三、验收标准

1. **存量回归**：原有 478 项离线测试全部通过。
2. **新增离线测试（`tests/test_probes.py`）**：
   - **压栈/弹栈前缀连续性**：验证 `Parent -> Probe Step 1` 与 `Anchor -> Parent Resume` 工具声明哈希一致、消息前缀严格 `append_only`，且子帧中间读取的大段文本不出现在弹栈后的父请求中，但仍可通过 `probe_head_id` 在 `ContextStore` 回读。
   - **权限收窄与防嵌套**：只读探针调用父视图的写工具被拦截为失败结果；探针内再调 `spawn_probe` 被拒绝；`return_probe` 缺引用或引用不存在节点/文件被拦截并允许子帧内修正。
   - **预算守恒与超时自动弹栈**：探针消耗步数计入父总预算；探针耗尽 `max_steps` 未调 `return_probe` 时安全弹栈回填 `INCOMPLETE`，父任务可继续或按总预算终止；探针 `ACTIVE` 中断遵循原有 `UNKNOWN` 不重放语义。
   - **四阶段指标与双臂离线演示**：验证 `regime_cache` 准确区分 `cold_init / probe_enter / probe_return / steady_step / recompose_boot`，且 `FakeModel` 跑通 `demo_probe_real.py` 双臂对照。
