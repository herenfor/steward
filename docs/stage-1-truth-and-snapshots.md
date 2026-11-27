# Stage 1 实施规格书：不可变产物快照、结构化选区与硬验收门禁

> 总体背景见 [architecture-roadmap.md](architecture-roadmap.md)。本阶段只落盘“文件快照真值、干净选区与确定性验收门禁”，**不改动 `agent_runtime/` 与 `docs/runtime.md`，不提前实现 Stage 2/3/4**。

## 一、本阶段要解决的三个具体问题

1. **修复历史文件穿越 Bug**：`context_nodes` 目前只存可变目录路径，后续步骤改写文件会污染历史节点的 `read_file(context_id=...)` 结果。
2. **补充干净的文件与单消息选区**：避免只能靠 `json.dumps(messages)` 按字符硬切双层转义 JSON。
3. **把验收状态与完成门禁收进内核**：用“绑定文件树哈希 + 需求版本”的确定性 `Attestation` 取代示例脚本手写断言，拦截改完代码不重跑检查就结束的假 `COMPLETE`。

---

## 二、范围与数据模型设计（在 `ContextStore` SQLite 内原子维护）

### 1. 内容寻址文件树快照（新建 `agent/snapshots.py`，供 `ContextStore` 调用）
- **表结构**（在 `ContextStore` 初始化时 `CREATE TABLE IF NOT EXISTS`，兼容旧库）：
  - `artifact_blobs(sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, content BLOB NOT NULL)`
  - `artifact_trees(tree_id TEXT PRIMARY KEY, entries TEXT NOT NULL)`：`entries` 为按 `path` 排序的 JSON 数组 `[{"path": "a.py", "sha256": "...", "size": 12, "mode": 420}]`，`tree_id = digest(encode(entries))`。
  - `context_node_trees(context TEXT PRIMARY KEY REFERENCES context_nodes(id), tree_id TEXT NOT NULL REFERENCES artifact_trees(tree_id))`
- **扫描规则**：复用 `agent/artifacts.py` 的排除集（`.git/.venv/__pycache__/.pytest_cache`），拒绝符号链接与特殊文件。
- **捕获时机**：`store.create`、`store.advance`、`store.complete_step`、`handoff`、`recompose` 在同一 SQLite 事务内捕获当前工作目录 `tree_id` 并关联到新生成的 `context_id`。
- **读取语义**：`ContextReader.read("read_file", ...)` 当使用 `context_id` 选择器且该节点已有 `tree_id` 时，**必须直接从 `artifact_trees / artifact_blobs` 读取当时快照**（不受后续物理目录修改或删除影响）；`branch_id="current"` 仍读当前活动工作目录；旧库无 `tree_id` 的历史节点回退原逻辑。

### 2. 结构化证据选区（扩展 `agent/views.py` 与 `ContextReader`）
- **保留向后兼容**：`ContextSelection(context_id, offset=0, limit=4000, message_index=None)` 在 `message_index is None` 时保持原行为不变（确保旧测试 100% 兼容）。
- **单消息干净读取**：当指定非负整数 `message_index` 时，定位 `node["messages"][message_index]`（越界报 `ValueError`）；若该消息是 `role == "tool"` 且 `content` 为合法 JSON 字符串，则在投影文本中将其解包为结构化对象后再序列化，消除双层转义反斜杠。
- **新增 `FileSelection(context_id: str, path: str, offset: int = 0, limit: int = 4000)`**：
  - 允许传入 `compose` / `handoff` 的 `inputs`（混合支持 `ContextSelection` 与 `FileSelection`）。
  - 校验 `context_id` 必须在初始 `entries` 可达范围内，且文件存在于该节点的不可变快照中。
  - 在 `ViewContext.message_parts()` 中装入为 `role="user"` 的 `selected_evidence`（记录 `kind="selected_file"`, `context_id`, `tree_id`, `path`, `blob_sha256`, 分页信息），依然位于 `stable_prefix_v1` 的视图身份元数据之前。

### 3. 类型化替代边、`Attestation` 账本与完成门禁（新建 `agent/attestation.py`）
- **类型化边表**：`context_edges(source TEXT NOT NULL, target TEXT NOT NULL, kind TEXT NOT NULL, PRIMARY KEY(source, target, kind))`，外键指向 `context_nodes(id)`。
  - 当 `Dialogue` 应用新修订意见（或 `recompose` 接替前驱任务）时，自动写入 `kind='SUPERSEDES'` 边（新意见节点 `SUPERSEDES` 上一已处理意见节点）。
- **验证工具标记与凭证记录**：
  - `Tool` 数据类增加可选字段 `verifier: bool = False`（默认 `False`）。
  - 表 `context_attestations(id TEXT PRIMARY KEY, branch TEXT NOT NULL, context TEXT NOT NULL, tool TEXT NOT NULL, command_sha256 TEXT NOT NULL, tree_id TEXT NOT NULL, constraints TEXT NOT NULL, state TEXT NOT NULL, cleanup TEXT, returncode INTEGER)`。
  - 在 `step.py` 完成工具批次时：凡带有 `verifier=True` 的工具调用，随 `complete_step` 原子写入一条凭证，`tree_id` 取工具执行后的工作目录快照，`constraints` 记录当前视图关联的有效需求/目标节点 ID。
- **纯确定性有效性判定 `store.attestation_status(attestation_id, current_tree_id)`**：
  - 仅当 `state == 'SUCCEEDED' and cleanup == 'DONE' and returncode == 0`，且 `tree_id == current_tree_id`，且 `constraints` 中没有任何节点被 `SUPERSEDES` 边替代时，返回 `{"status": "VALID", "reason": None}`；
  - 否则返回 `{"status": "STALE" | "FAILED", "reason": "execution_failed" | "cleanup_incomplete" | "workspace_modified" | "constraint_superseded"}`。
- **视图硬完成门禁（`required_verifiers: tuple[str, ...] = ()`）**：
  - `compose` 与 `handoff`（及 `recompose`）支持可选参数 `required_verifiers=()`（工具名必须属于该视图已选 `tools` 且 `verifier=True`）。
  - 在 `advance()` 中，当模型返回无 `tool_calls` 试图停止且视图配置了 `required_verifiers` 时：检查每个必选验证工具是否在当前工作区最新 `tree_id` 上存在 `VALID` 凭证。
  - 若全部 `VALID`，正常 `COMPLETE`；若任一缺失或已 `STALE`/`FAILED`，**严禁标为 `COMPLETE`**：将该轮模型回复与一条 `role="user"` 的结构化门禁拒绝反馈 `{"type": "verification_gate_rejected", "missing_or_stale": [...]}` 一并提交至新节点，保持 `RUNNING / READY`（消耗 1 步 `max_steps` 预算；若刚好耗尽 `max_steps` 则转为 `INCOMPLETE`）。

---

## 三、明确不做的事（Non-Goals）

- 不改 `agent_runtime/` 任何代码与语义；不绕过 `BatchRunner` 执行检查。
- 不在本阶段修改 `ViewContext` 的四段式前缀顺序（热交接胶囊留到 Stage 2）。
- 不在本阶段引入 `ProbeFrame` 子帧或合并 `decide/propose` 循环（留到 Stage 3/4）。

---

## 四、验收标准（Codex 交付前必须全部满足）

1. **存量回归**：原有 428 项测试零破坏全部通过。
2. **新增离线测试（`tests/test_snapshots_and_gates.py`）**，至少覆盖以下错误防护：
   - **防时空穿越**：节点 A 写入 `x=1` 后，后续步骤改写 `x=2` 甚至删除该文件，`read_file(context_id=A, path=...)` 仍精确返回 `x=1` 及其原哈希。
   - **干净选区与跨视图前缀**：`FileSelection` 与带 `message_index` 的 `ContextSelection` 正确装载、越界/越权报错，且多视图共享 `FileSelection` 时保持 `stable_prefix_v1` 共享前缀。
   - **防改后漏验假完成**：模型先跑通 `verifier` 工具 → 再修改任意文件 → 不跑检查直接停止，被门禁拦截回填 `workspace_modified`；重跑检查通过后才允许 `COMPLETE`；若一直不跑直至步数耗尽，结局为 `INCOMPLETE` 而非 `COMPLETE`。
   - **防需求过期冒充验收**：用户通过 `Dialogue` 提交新修订意见触发 `SUPERSEDES` 后，原凭证状态自动变为 `STALE(constraint_superseded)`。
   - **防 `cleanup=INCOMPLETE` 蒙混过关**：即使 `returncode == 0`，若 `cleanup != DONE`，凭证仍不得判为 `VALID`。
