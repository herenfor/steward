# Stage 6.3 规范：去枷锁运行时人体工学（Frictionless Runtime Ergonomics）

> **核心理念**：微内核的严谨性属于 **Runtime 水下机制**（自动计算哈希、自动固化 `Bonsai` 增量树、自动使过期 `Anchored Claim`/`Attestation` 变 `STALE`、自动按读写屏障调度），绝不应暴露为刁难大模型的表层安检栏杆。吸收 `@herenfor/dsh-tune`（`fs-view`、`tool-use-prompt`）实证经验，一次性拆除面向模型的表层摩擦。
> **硬边界**：不改 `pyproject.toml`、`agent_runtime/`、`docs/runtime.md` 及 `/home/herenfor/test/epub-read`；不跑慢速全量测试套件与双臂 A/B，仅跑关联单文件离线快测与 Steward 单边快速验证。

---

## 1. `agent/toolpack.py`：免手填哈希 `patch_file`、通用非阻塞 `bash` 与标准工具提示词

1. **`patch_file` 哈希下沉至 Runtime（`expected_sha256` 改为可选）**：
   - Schema 中 `"required"` 从 `["path", "expected_sha256"]` 改为 **`["path"]`**，描述更新为：`"Atomically edit a file via exact unique edits=[{old, new, replace_all?}] or create/replace via full content. Runtime tracks SHA-256 automatically; expected_sha256 is optional."`
   - **水下兼容规则**：
     - 若调用方**显式传入了** `"expected_sha256"` 键（含显式传 `expected_sha256=None` 仅创建新文件，或传入具体 64 位哈希）：严格执行原有 `if sha != expected: raise ValueError(...)` 校验，确保 Stage 6 存量哈希锁单测 100% 原样通过；
     - 若模型**省略了** `"expected_sha256"` 键（`"expected_sha256" not in args`）：Runtime 直接读取当前文件计算 `old_sha256`，若传 `edits` 则要求文件已存在且每条 `old` 唯一精确匹配（支持 CRLF 自动对齐）后原子替换；若传 `content` 则原子创建或覆盖文件；照常返回 `{"path", "old_sha256", "new_sha256"}` 供水下 `ContextStore` 记录因果变更与 `Bonsai` 快照。
2. **标准可选通用命令工具 `register_standard_tools(registry, *, include_bash: bool = False, bash_timeout: float = 180.0)`**：
   - 当 `include_bash=True` 时，额外注册通用 `bash(command: str)` 工具（`argv=lambda a: ["bash", "-lc", str(a["command"])]`，`timeout=bash_timeout`，**`verifier=False`**，**`read_only=False`**），经 `BatchRunner` 执行，绝不绑定 `verifier=True` 阻塞同轮并发或混合调用。
3. **导出标准工具系统指引常量 `STANDARD_TOOL_GUIDANCE: str`**：
   - 融合 `dsh` 原生路由准则与 `dsh-tune` 并行批处理准则（英文精简段落，供宿主或视图任务直接拼入提示）：
     - 优先使用 `read_file`（而非 `cat/sed/head/tail`）、`glob_files`（而非 `find`）、`grep_files`（而非 `grep/rg`）检查代码；
     - 每次模型往返都有延迟：一旦明确下一步决策所需的多个独立读取/搜索（`read_file` / `glob_files` / `grep_files`），在同一条回复中并行发起调用；已知多个文件的确定性修改也可在同一条回复中发出 `patch_file`（无需手填 `expected_sha256`）；多个只读环境检查可合并进一条 `bash` 命令。

---

## 2. `agent/context_tools.py`：`read_file` 默认大窗口与行号辅助视图

1. **消除“漏传 `start_line` 掉回 4 KB 小窗口”陷阱**：
   - 当 `name == "read_file"` 且调用方**既未传 `offset`/`limit`，也未传 `start_line`/`end_line`** 时：
     - 若模型省略了显式旧式选择器（即原始入参未显式传 `context_id` 且未传 `offset`/`limit`，或单工作区直接调 `read_file(path=...)`），保持现有返回结构兼容性的同时，将默认单页读取上限放宽至 **`48_000` 字符**（避免普通源码文件被 4,000 字符腰斩；注意若 `tests/test_context_reader.py` 等存量测试对显式 `branch_id`/`context_id` 无分页调用断言了 `limit=4000`，则仅在原始入参省略 `branch_id` 与 `context_id` 时默认进入 `start_line=1, end_line=2000` 行模式，显式传了 `branch_id`/`context_id` 且无行号参数时保持原 `offset=0, limit=4000` 100% 兼容旧测试）。
   - 在行模式（`line_mode=True`，上限 `2000` 行 / `48_000` 字符）返回结果中：
     - 保留原有 `"text"`（纯源码行拼接，不破坏任何基于原文内容的断言）、`"sha256"`、`"start_line"`、`"end_line"`、`"total_lines"`、`"truncated"`、`"next_line"`；
     - 新增 `"numbered_lines"`（形如 `"1: ...\n2: ..."`，单行超 `2000` 字符截断标记）与 `"footer"`（如 `"(End of file - total 361 lines)"` 或 `"(Showing lines 1-2000 of 3500. Pass start_line=2001 to continue.)"`），方便模型直接引用精确行号而无需肉眼数行。

---

## 3. `agent/loop.py`：命令回显扩容与混合批次自动读写屏障（Parallel + Exclusive Barrier）

1. **放宽 `record_payload` 命令输出保留窗口**：
   - 将 `stdout_tail` 与 `stderr_tail` 的截断窗口从 `4096` 字节提升至 **`32768` 字节（32 KB）**；
   - 当原始 `stdout` 或 `stderr` 超过 `32768` 字节发生截断时，在 payload 中附带 `"stdout_truncated": True, "stdout_total_bytes": len(...)`（或对应 `stderr_*`），未超限时保持原字段简洁。
2. **混合工具批次自动分屏障调度（`_execute_tools` 零报错兼容混发，且保持存量并行单测不变）**：
   - 在 `Tool`（`agent/tools.py`）新增 `exclusive: bool = False`（并在 `ToolRegistry` 及 `SelectedTools / WorkspaceTools / ViewTools / ContextTools / IntegrationTools / RecordingTools` 暴露 `is_exclusive(name) -> bool`，默认 `False`，保持 `tests/test_loop.py` 中未标记 `exclusive` 的存量并发工具单测 100% 单次 `runner.run(specs)` 并发行为不变！）；
   - 在 `agent/toolpack.py` 中，将具有工作区副作用的 `patch_file` 与通用 `bash` 标记为 `exclusive=True`；
   - 在 `Agent._execute_tools` 中按顺序切分 `reply.tool_calls`：**连续的 `not registry.is_exclusive(name)` 调用合并为同一并行段**（一次 `await self.runner.run(segment_specs)` 并发执行），**标记了 `exclusive=True` 的调用各自作为独立独占屏障段**（`await self.runner.run([spec])` 顺序执行），最后合并全部 `TaskRecord` 生成统一的 `BatchReport(records=all_records)`。
   - **效果**：存量测试无感兼容；当模型同轮混发 `[read_file(a), read_file(b), patch_file(c), bash(d)]` 时，自动先并发读 `a,b`，再写 `c`，最后跑 `d`——零竞态、零报错！

---

## 4. 极简验证要求（不跑全量慢测试、不跑双臂 A/B）

1. **定向秒级单测**：
   - 在 `tests/test_folding_claims_and_teamwork.py` 新增单测验证：① `patch_file` 省略 `expected_sha256` 可直接唯一替换与创建覆盖，显式传错 `expected_sha256` 仍报错；② `read_file(path=...)` 默认走 2000 行模式并返回 `numbered_lines` 与 `footer`；③ 同轮混发 `[read_file, patch_file, bash]` 按屏障顺序成功执行且 `32 KB` 输出不丢失；
   - 仅运行关联单测文件（几秒内完成）：
     `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q tests/test_loop.py tests/test_context_reader.py tests/test_handoff.py tests/test_views.py tests/test_folding_claims_and_teamwork.py`
2. **单边 Steward 快速实网验证**：
   - 在 `benchmarks/selis23_pi_vs_steward.py` 增加 `--steward-only` 参数（跳过 `pi` 臂，只跑升级后的 Steward 单边处理 `selis#23`，使用 `include_bash=True` + `STANDARD_TOOL_GUIDANCE` + 免手填哈希 `patch_file`）；
   - 单边实跑 1 次 `--steward-only`，记录实际步数、并行调用次数、`read_file`/`patch_file`/`bash` 分布、缓存命中率、盲审结论与最终补丁 diff 到 `docs/stage-6.3-steward-verify.md`。
