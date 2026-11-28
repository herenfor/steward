# Stage 6.2 规范：面向真实大模型的系统调用 ABI 收敛（Agentic Tool ABI）

> **背景**：在 1,638 文件真实仓库（`epub-read` `ER-0252`）实网压测中，Steward 暴露出一类共性缺陷：内核工具在安全/认识论不变量之外，对**输出尺寸上限、CLI 通配符习惯、工作区默认句柄与 JSON 可选 `null` 参数**采取了面向 `FakeModel` 单测的死板校验或残缺匹配（如 `fnmatchcase` 不支持 `{ts,tsx}` 与零层 `**/`、`return_probe` 对行区间超 `600` 字符直接抛异常导致探针超时清零）。本规范遵循 **Postel 法则（严守安全与认识论硬边界、宽容模型调用直觉）**，一次性收敛全部内核工具 ABI。
> **硬约束**：零第三方依赖；严禁修改 `pyproject.toml`、`agent_runtime/`、`docs/runtime.md`；存量 571 项离线测试必须 100% 保持通过。

---

## 1. `agent/toolpack.py`：Ripgrep 级 Glob、可选 `null` 容错与可诊断 `patch_file`

1. **完整 Glob 匹配器 `_match_glob(path: str, pattern: str) -> bool`（替代裸 `fnmatchcase`）**：
   - 归一化前导 `./`；率先展开花括号分支 `{a,b,c}`（支持多组如 `{src,tests}/**/*.{ts,tsx}`）。
   - **目录前缀直觉**：若展开后的子模式不含通配元字符（`*`、`?`、`[`），去掉末尾 `/` 后当 `path == norm` 或 `path.startswith(norm + "/")` 时匹配成功（使 `path_glob="src/ui"` 等价于 `rg ... src/ui`）。
   - **无斜杠基名直觉**：若子模式不含 `/`（如 `"*.ts"`、`"*.{ts,tsx}"`），只要完整路径或 `PurePosixPath(path).name` 匹配即命中。
   - **零或多级目录 `**`**：`/**/` 与前导 `**/` 必须匹配**零个或多个**目录段（使 `src/**/*.tsx` 同时命中 `src/App.tsx` 与 `src/ui/Drawer.tsx`），末尾 `/**` 匹配该目录下任意层级，单星号 `*` 在含 `/` 模式中匹配单段 `[^/]*`。
2. **JSON `null` 可选参数容错与分页上限截断**：
   - 当模型将可选参数序列化为 `None`（如 `glob_files` 的 `pattern=None`、`grep_files` 的 `regex=None`、`_page` 的 `offset=None` / `limit=None`、`patch_file` 的 `replace_all=None`）时，自动回退为各自默认值（注意：`bool` 传给整型参数如 `offset=True` 仍须抛 `ValueError`）。
   - `_page` 中若 `limit > 1000`（整型），自动截断为 `1000` 而非抛错；`offset < 0` 或 `limit < 1` 仍抛 `ValueError`。
3. **`patch_file` 精确可操作报错与 CRLF 兼容（保留存量单测断言子串）**：
   - `sha != expected` 时：抛 `ValueError(f"file SHA-256 does not match expected_sha256 (actual_sha256={sha})")`（必须保留 `"does not match"` 子串，同时直接告知当前哈希省去重读）。
   - `edits` 中 `old` 匹配 `0` 处时：若原文件使用 `\r\n` 而 `old` 使用 `\n`，且将 `old`/`new` 转为 `\r\n` 后能合法匹配，则按原文件换行符完成替换；否则抛 `ValueError(f"edit old text not found in {path}; read_file target lines first")`。
   - `edits` 中 `old` 匹配 `>= 2` 处且 `not replace_all` 时：统计次数 `n` 并抛 `ValueError(f"edit old text matched {n} locations; must match uniquely unless replace_all is enabled")`（必须保留 `"uniquely"` 子串）。

---

## 2. `agent/probes.py` & `agent/view_tools.py`：探针防炸毁与超时渐进降级

1. **`return_probe` 行区间自动截断（严禁因行内容超 600 字符抛错炸毁探针）**：
   - **保留 `offset/limit` 严格校验**：显式传 `offset/limit` 时仍要求 `offset >= 0` 且 `1 <= limit <= 600`（兼容 `test_probes.py` 存量单测）。
   - **`start_line..end_line` 自动截断**：当传 `start_line`（若省略 `end_line` 且仅传 `start_line` 则默认取单行 `end_line = start_line`，兼容存量单测）时，若多行拼接超过 `600` 字符，**绝不抛异常**——按整行累加至不超过 `600` 字符（若首行单行即超 `600` 字符则截断为前 `600` 字符），更新实际返回的 `end_line`，基于该真实截断子串计算 `excerpt_sha256` 并置 `kernel_verified=True` 与 `truncated=True`。
2. **`conclusion` 超长自动收敛（`> 1000` 字符）**：
   - 先校验 `evidence` 非空合法（保证 `test_probes.py` 中 `{"conclusion": "x"*1001, "evidence": []}` 依然 `FAILED`）；若 `conclusion` 为非空字符串且超过 `1000` 字符，自动截断为前 `997` 字符加 `"..."` 并在结果中附带 `conclusion_truncated=True`，不再因字数略超毁掉最后一跳交卷。
3. **`validate_evidence` 支持 `"current"` 快照文件别名**：
   - 当证据项包含 `"path"`（文件引用，不含 `message_index`）且 `context_id == "current"`（或省略 `context_id` 但传了 `branch_id == "current"`）时，自动沿当前游标祖先链解析到最近一个拥有不可变文件树快照（`snapshots.tree_for(store, node_id) is not None`）的节点 ID（如组合视图根 `view.context_id`），对其执行同等的不可变快照读取与 `kernel_verified` 哈希核验。同步更新 `PROBE_TOOLS[1]` 描述说明文件证据可传 `context_id="current"`。
4. **探针步数耗尽时的线索打捞（`probes.pop(store, cursor, None)` 渐进降级）**：
   - 当探针未调 `return_probe` 耗尽步数弹栈时，保持原有 `{"state": child.state, "probe_head_id": child.head_id, "steps": used, "error": "probe step budget exhausted without return_probe"}` 字段不变（100% 兼容 `test_probes.py`），同时从探针分支消息历史中提取非空的 `"salvaged_reads"`（**优先保留全部已成功执行的 `read_file` 记录 `{path, start_line, end_line, sha256}`**，剩余槽位再补充 `grep_files` 命中的 `{path, line_number}`，上限 10 条）与 `"last_assistant_note"`（最后一条非空助手文本前 `400` 字符），杜绝首轮宽泛 grep 挤占后面精准精读记录。

---

## 3. `agent/context_tools.py` & `agent/view_tools.py`：`read_file` 默认工作区容错

1. **单工作区默认 `"current"` 与 `null` 分页参数忽略**：
   - 在 `ContextReader.read` 中，对 `offset`、`limit`、`start_line`、`end_line`、`message_index` 值为 `None` 的键视同未传（注意 `bool` 仍须拒绝）。
   - 当 `name == "read_file"` 且 `"current" in self.workspaces` 时：若模型省略了 `branch_id`/`context_id`（或传了 `None`），默认按 `branch_id="current"` 处理；若模型误传 `context_id="current"`（未传 `branch_id`），同样映射到 `"current"` 工作区。
   - **保留存量 Schema 兼容**：保持 `VIEW_TOOLS[1]`（`read_file`）原有的 `parameters["oneOf"]` 结构及描述中的 `"branch_id='current'"` 字样不变（`tests/test_handoff.py` 对此有强断言）。

---

## 4. `agent/folding.py` & `agent/context.py`：跨代折叠前缀钉死（Multi-Epoch Prefix Pinning）与缓存收益预算

1. **多轮 `fold_epoch` 老年代前缀字节级稳定（严禁二次折叠篡改已折叠占位符）**：
   - 在 `folding.project(store, cursor, groups, parts, root)` 中，按时间正序读取当前游标的全部折叠记录：`SELECT checkpoint_context, attestation, tree_id FROM context_epoch_folds WHERE cursor=? ORDER BY rowid ASC`，仅保留 `checkpoint in nodes` 的有效检查点。
   - 按 `rowid ASC` 依次遍历每个 `(checkpoint, receipt, tree)`，扫描 `(root .. checkpoint]` 区间内满足 `_reason(...)` 的工具消息：仅当 `(node, index) not in replacements` 时，用**首次折叠该消息的** `(checkpoint, receipt)` 生成替换 JSON。
   - **不变量**：单次 `fold_epoch` 的输出与原 Stage 6 逐字节一致；当后续发生第二次、第三次 `fold_epoch` 时，已被早期检查点折叠的历史消息其 `checkpoint_context_id` 与 `attestation_id` **永久钉死在首次折叠值**，绝不因新检查点产生前缀漂移而击穿服务商 KV-Cache。
2. **零副作用折叠预算评估 `store.fold_budget(context_id) -> dict`（暴露于 `ContextStore.fold_budget`）**：
   - 在 `agent/folding.py` 新增只读评估函数 `fold_budget(store, context_id) -> dict`（不写库），计算组合视图在当前 `context_id` 处的折叠经济学指标：
     - `total_bytes: int`：当前投影轨迹（已扣除既有 `context_epoch_folds` 折叠后的消息列表）中全部消息 `content` 字符串的 UTF-8 总字节数；
     - `reclaimable_bytes: int`：若此刻对 `context_id` 执行 `fold_epoch`，相较于既有折叠状态**新增**可净回收的 UTF-8 字节数（`sum(max(0, old_bytes - folded_bytes))`，仅统计此前尚未被折叠的消息）；
     - `reclaimable_count: int`：新增可被折叠的工具消息条数；
     - `head_has_fresh_attestation: bool`：`context_id` 节点自身是否刚刚产出了当前游标在该树上的最新 `VALID` `context_attestations` 记录（为 `True` 代表验证器刚跑完、模型尚未获得哪怕一轮机会读取该验证通过输出，编排层此刻绝不可立即折叠把刚跑通的测试回执藏起来）。

---

## 5. 验收测试要求

1. 在 `tests/test_folding_claims_and_teamwork.py` 新增离线单测覆盖：
   - `{ts,tsx}` 与零层 `src/**/*.tsx` 及目录前缀 `src/ui` 搜索、可选 `None` 参数、`patch_file` 精确报错与 CRLF 保持、`return_probe` 超 600 字符行区间自动截断与 `context_id="current"` 核验、探针超时 `salvaged_reads`（`read_file` 优先于 `grep_files`）打捞、`read_file` 省略 `branch_id` 默认 `"current"`；
   - **多轮折叠前缀钉死与 `fold_budget`**：验证连续两次在不同 `head` 调用 `fold_epoch` 时，第一代已折叠工具消息的 `checkpoint_context_id` 与字节内容保持 100% 不变（前缀不漂移）；验证刚执行完 `verifier` 的 `head` 上 `store.fold_budget(head)["head_has_fresh_attestation"] is True`，再推进一轮普通消息后翻转为 `False` 且 `reclaimable_bytes > 0`。
2. 全量离线测试 `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q` 100% 通过。
