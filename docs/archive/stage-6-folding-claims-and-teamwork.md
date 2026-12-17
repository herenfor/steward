# Stage 6 实施规格书：分代因果折叠、可证伪锚点卡片与工作树多代理原语

> 总体路线见 [architecture-roadmap.md](architecture-roadmap.md)，前置能力见 [stage-5-implementation.md](stage-5-implementation.md)。
> **硬边界**：不改 `agent_runtime/`、`docs/runtime.md` 及 Stage 1～5 规格书；所有执行仍经 `BatchRunner`；离线测试禁止联网；保持存量 561 项测试 100% 原样通过。

## 一、本阶段要解决的四个收官问题

1. **老年代试错噪音膨胀与 LLM 摘要失真**：长链路调试会产生大量失败测试输出与已被后续修改覆盖的旧文件读取；用模型做摘要既丢哈希证据又破坏前缀缓存，需在**不删改原始 `context_nodes`、不调模型、不破坏 `assistant/tool` 原生配对**的前提下实现安全边界分代折叠。
2. **跨代理/跨阶段结论腐烂无感知**：口头结论（如“某模块满足某契约”）在底层文件被改或用户需求 `SUPERSEDES` 后仍被下游误信，需引入绑定文件哈希与约束节点的**带保质期锚点卡片（`Anchored Claim`）**。
3. **缺乏零子进程开销的标准局部编辑与检索工具**：常规视图不应每次靠拼装 `python -c` 全量覆写文件，需内置经 `BatchRunner` 调度的哈希锁 `patch_file` 及尊重 `.stewardignore` 的分页 `grep_files / glob_files`。
4. **多代理协作缺少反吹捧与赛马/回溯标准原语**：需基于无盘快照、物理工作树与 `Attestation` 落地 **图隔离无盘盲审（Blind Reviewer）**、**投机赛马（Speculative Race）** 与 **时光机负向分叉（Time-Travel Fork）**。

---

## 二、具体设计与不变量

### 1. 老年代确定性因果折叠（`agent/folding.py`、`agent/views.py`、`agent/probes.py`、`agent/cache.py`）
- **零模型因果账单 `store.causal_ledger(base_id, head_id) -> dict`**：纯 SQLite 汇总 `(base_id .. head_id]` 内的净文件变更（`tree_diff` + `context_file_changes` 触碰次数）、被覆盖的 `FAILED / TIMEOUT` 工具步清单，以及各验证工具最新 `Attestation` 的实时状态（`VALID / STALE / FAILED`）。
- **显式安全边界折叠 `store.fold_epoch(context_id) -> dict`**：
  - 仅允许在组合视图游标处于 `RUNNING + READY` 边界、且当前 `head` 节点树拥有至少一枚实时 `VALID` 的 `Attestation` 时调用；在表 `context_epoch_folds(cursor, checkpoint_context PRIMARY KEY, attestation, tree_id)` 记录折叠水位线（绝不修改 `context_nodes` 原始记录，`store.node() / history()` 保持逐字无损）。
  - `ViewContext._trajectory_parts()` 投影 `(view.context_id .. latest_checkpoint]` 老年代时，**1:1 保留全部 `assistant.tool_calls` 与 `tool.tool_call_id` 配对结构**，仅将被该检查点覆盖的膨胀 `tool.content`（① `FAILED / TIMEOUT` 执行结果；② `sha256` 已被 `checkpoint` 树新版本替代或删除的旧 `read_file` 页且 `> 256 B`；③ 检查点前非读取类成功命令冗余输出且 `> 512 B`）替换为紧凑确定性回执 JSON（含 `folded_old_generation: true`、`reason`、`checkpoint_context_id`、`attestation_id`、`original_bytes` 及按需展开指引 `read_context(context_id, message_index)`）。
  - **缓存相位保护**：`cache.REGIMES` 新增 `"epoch_fold"`（置于 `"steady_step"` 前）；刚执行 `fold_epoch` 后的首步标记为 `"epoch_fold"`，此后老年代前缀冻结不变，后续年轻代推进继续保持 `steady_step` 100% `append_only`。

### 2. 带保质期可证伪锚点卡片（`agent/claims.py`、`agent/context.py`、`agent/capsule.py`）
- 表 `context_claims(id TEXT PRIMARY KEY, context TEXT NOT NULL REFERENCES context_nodes(id), branch TEXT REFERENCES context_branches(id), claim TEXT NOT NULL, file_anchors TEXT NOT NULL, constraint_ids TEXT NOT NULL)`。
- **`store.record_claim(context_id, claim, *, files=(), constraints=()) -> str`**：校验 `claim`（`1..1000` 字符），**至少绑定一项文件或约束锚点**（拒绝无锚空泛观点）；`files` 项支持相对路径字符串（默认取 `context_id` 快照）或 `(anchor_context_id, path)`，精确锁定 `(context_id, path, tree_id, sha256)`；若 `context_id` 属于某分支当前/历史节点，自动并入 `attestation.constraints(store, branch_id)`。
- **`store.claim_status(claim_id, *, current_tree_id=None, branch_id=None) -> dict` 与 `store.claims_for(context_id)`**：若任一锚定文件在 `current_tree_id` 中缺失或 `sha256` 改变，返回 `{"status": "STALE", "reason": "file_modified", "path": ...}`；若任一 `constraint_ids` 被 `SUPERSEDES` 废弃（按 `branch_id` 作用域或全局边判定），返回 `{"status": "STALE", "reason": "constraint_superseded", "context_id": ...}`；否则返回 `{"status": "VALID", "reason": None}`。
- **胶囊透出**：仅当新视图入口可达图中存在已登记卡片时，`capsule.freeze` 在 `stage_capsule["anchored_claims"]` 中附上各卡片及相对当前视图树与游标的实时 `VALID / STALE` 状态（无卡片时不新增字段，保持旧胶囊逐字节兼容）。

### 3. 工作区绑定的标准安全工具包（`agent/toolpack.py`、`agent/tools.py`、`agent/workspace.py`）
- 扩展 `Tool` 支持可选工作区协程/函数绑定（经 `WorkspaceTools.build` 注入当前分支物理 `workspace` 并封装为 `BatchRunner` 的 `TaskSpec`，无物理工作区直调时显式报错；`SelectedTools / ViewTools / RecordingTools` 原样透传，默认 `VIEW_TOOLS` 集合保持不变）。
- `register_standard_tools(registry)` 注册三项非验证器标准工具：
  1. **`patch_file(path, expected_sha256, edits=None, content=None)`**：严格限制在工作区内（拒绝符号链接、`..` 与数据库自身文件）；强校验当前文件 SHA-256 等于 `expected_sha256`（新文件要求 `expected_sha256=None` 且提供 `content`）；`edits=[{"old", "new", "replace_all"?: false}]` 默认要求每处 `old` 非空且精确唯一命中 1 次，临时文件原子替换并保留权限，返回新旧 `sha256`。
  2. **`grep_files(pattern, path_glob=None, regex=False, offset=0, limit=50)`**：遵守默认忽略集与 `.stewardignore`，自动跳过二进制与 `> 2 MiB` 外部文件，单行截断至 `300` 字符，返回稳定排序分页匹配。
  3. **`glob_files(pattern="*", offset=0, limit=100)`**：按 `fnmatchcase` 列出工作区内非忽略常规文件相对路径与字节大小，拒绝符号链接。

### 4. 工作树多代理协作原语（`agent/teamwork.py`、`agent/collaboration.py`）
全部复用既有 `View / Agent.step / BatchRunner` 执行通道，不新起旁路循环，并在 `ContextWorkbench` 上暴露同名便捷方法：
- **图隔离无盘盲审 `compose_blind_review(store, task, *, candidate_context, baseline_context, contract_sources=None, contract_inputs=(), probe_enabled=True) -> str`**：创建 `workspace=None` 只读视图，底层直接继承 `candidate_context` 的不可变 `tree_id`（使 `read_file(branch_id='current')`、`workspace_diff(context_id=baseline_context)` 及引用 `view_context_id` 的 `ProbeFrame` 文件剪报完整可用），但**绝不将 `candidate_context` 连入 `context_nodes.sources`**——审查员调用 `read_context(context_id=candidate_context)` 必被内核 `PermissionError` 物理拦截，从图可达性上根除作者自夸导致的 LGTM 偏见（保持普通 `store.compose(..., base_context=...)` 既有连边语义不变）。
- **硬验证赛马 `speculative_race(workbench, base_id, task, workspaces, *, strategies=None, executors=None, tools=(), verifiers=(), probe_enabled=False, cleanup_losers=False) -> dict`**：从 `base_id` 派生 `>= 2` 个隔离候选视图按轮并发步进（`gather(..., return_exceptions=True)`，禁 `TaskGroup` 连坐取消）；仅当某候选 `COMPLETE` 且全部 `verifiers` 在终点树上持有 `VALID Attestation` 时提前胜出，其余仍在 `RUNNING` 的分支停靠在干净 `READY` 边界不再消耗步数（`cleanup_losers=True` 时安全回收败者物理目录并保留其 SQLite 快照证据）。
- **时光机负向分叉 `time_travel_fork(store, historical_context_id, task, workspace, *, dead_end_context=None, negative_refs=(), tools=(), required_verifiers=(), probe_enabled=False, trap_enabled=False) -> str`**：即使原工作区已被后续错误步骤覆写或销毁，仍从 `historical_context_id` 的快照精确物化干净目录并建立新视图；若指定 `dead_end_context`，将其挂为受控只读参考并在交接/胶囊状态中显式登记 `negative` 死胡同引用，供升级模型避坑重做而不继承失败轨迹噪音。

---

## 三、验收标准

1. **存量回归**：原有 561 项离线测试全部无修改通过。
2. **新增离线测试（`tests/test_folding_claims_and_teamwork.py`）**：
   - **分代因果折叠**：构造多步失败命令 + 旧文件读取 + 修复后通过 `verifier` 的视图，验证 `fold_epoch` 前禁止无有效凭证折叠、折叠首步标 `epoch_fold`、后续步保持 `steady_step` `append_only`、工具调用配对合法、请求体积显著下降且 `read_context` 仍可读回原始失败输出。
   - **锚点卡片自动过期**：验证无锚观点被拒；文件改写 1 字节或需求节点触发任务级 `SUPERSEDES` 后，`claim_status` 与下游视图 `stage_capsule["anchored_claims"]` 自动由 `VALID` 翻转为 `STALE`（且跨任务无关修订不误伤）。
   - **标准工具包**：验证 `patch_file` 哈希锁冲突拦截、非唯一片段拦截与权限保留；验证 `grep_files / glob_files` 遵守 `.stewardignore`、跳过二进制/超限文件并防符号链接越界。
   - **三大协作原语**：验证 `Blind Reviewer` 可无盘审阅候选代码与差异但 `read_context(candidate_context)` 抛 `PermissionError`；验证 `speculative_race` 拒绝“口头完成但未过验证器”的假赢家、真赢家出炉后停靠败者并可回收败者目录；验证原目录被污染删除后 `time_travel_fork` 仍能从历史节点干净分叉并携带 `negative` 死胡同证据完赛。
3. **收官全链路演示（`examples/demo_epistemic_kernel.py`）**：串联“多步试错演进 + `fold_epoch` 折叠 + `Anchored Claim` 登记 + 物理沙盒销毁后 `Blind Reviewer` 无盘盲审揪出缺陷 + `time_travel_fork` / `speculative_race` 哈希锁修复过检”，输出折叠率、步数节省与端到端验收指标。
