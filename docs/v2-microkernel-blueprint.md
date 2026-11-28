# Steward v2 纯血微内核蓝图（~2,000 行减法重构规格）

> **唯一核心理念**：水面上给模型最朴素、零内部概念泄漏的标准编码环境（纯文本 6 工具 + 流式 SSE，体验与 `pi` / `dsh` 完全一致）；水面下由 Runtime 将每一次对话步进与完整工作区文件树原子绑定进单文件 SQLite 内容寻址增量快照图（`Bonsai` Snapshot DAG）——回滚、分叉、无盘盲审、前缀缓存对齐与过期事实提醒全部在水下按物理真值自动完成。
> **结构原则与边界**：在新建包目录 `steward/` 下实现纯血 v2 内核（复用现有 `agent_runtime/{process,batch,task_state}.py`）。**核心是“概念与层次做减法”，而非机械压行数**（自然清晰写下来预计在 2k–3k 行量级即可，**严禁为了凑行数压缩代码可读性或省略边界处理**）；保留旧 `agent/` 目录暂不删除以便对照，严禁修改 `pyproject.toml`、`agent_runtime/` 与 `/home/herenfor/test/epub-read` 原目录。

---

## 一、模块划分与职责边界（共 6 个核心模块，行数仅为量级参考）

| 文件 | 预算 | 单一职责 |
|---|---:|---|
| `steward/snapshots.py` | ~320 行 | SQLite `WAL` 内容寻址块（`artifact_blobs`）、32 步关键帧 + `Bonsai` 增量树（`artifact_trees`）、`stat` 缓存、`.stewardignore`、无盘 `read_text / list_files / tree_diff` 与毫秒级稀疏/全量 `materialize`。 |
| `steward/dag.py` | ~300 行 | 因果快照图底座 `Store`：`nodes(id, parent, messages, tree_id, supersedes, created_ms)`、`branches`、`folds`、`claims`、`receipts`、`inbox`；提供原子提交、一行代码 `fork(node_id, workspace, carry_history)`、水下 `Anchored Claim` 自动过期检测与步边界非阻塞 `inbox`。 |
| `steward/tools.py` | ~360 行 | 零泄漏纯文本 6 原语（`read`、`edit`、`write`、`glob`、`grep`、`bash`）+ 12 行精炼英文 `DEFAULT_SYSTEM_PROMPT`。全部同时支持物理 `workspace` 与无盘 `tree_id`（只读工具）；全部返回**干净纯文本字符串**（严禁包 JSON 状态信封，严禁向模型暴露任何哈希/UUID/图字段）。 |
| `steward/llm.py` | ~250 行 | 原生 **SSE 流式客户端（`stream=True` + `stream_options={"include_usage": True}`）**，支持增量拼装文本与 `tool_calls`、丢弃历史回传中的 `reasoning_content`、真实内容流停滞断连重试（忽略空 keepalive 心跳），以及水下 `append_only` 前缀与 `cached/uncached` 遥测。 |
| `steward/loop.py` | ~260 行 | 极简步进器 `step()` 与 `run_branch()`：步边界非阻塞消费 `inbox` 与过期 `Claim` 提醒；按 `exclusive` 切分**只读并发段 + 独占屏障段**；每步结束自动增量拍 `Bonsai` 快照；仅在超 `280 KB` 高水位且净省 `>= 32 KB` 时做**前缀钉死（`rowid ASC`）**静默折叠。 |
| `steward/workflows.py` | ~240 行 | 基于 `store.fork()` 的三大水下组合原语：`run_probe`（共享前缀只读探针，按需可选）、`blind_review`（`workspace=None, carry_history=False` 真·物理无盘盲审，仅给 `Issue + unified diff + read/glob/grep`）、`solve_with_review` 与 `speculative_race`。 |

---

## 二、水面表层契约（面向大模型 100% 零噪音）

1. **单一纯净 `DEFAULT_SYSTEM_PROMPT`（严禁出现任何图/胶囊/UUID/哈希术语）**：
   ```text
   You are a pragmatic software engineer working in the repository at the current working directory.
   - Use `read` (not shell cat/sed/head/tail) to inspect text files, `glob` (not find) to discover files by pattern, and `grep` (not shell grep/rg) to search file contents.
   - Prefer `edit` for targeted replacements and `write` for new files or full rewrites.
   - Use `bash` for running compilers, typechecks, tests, git status/diff, or CLI tools. Always check `[exit code: N]`.
   - Every tool round trip waits for a model call: emit independent `read`, `glob`, and `grep` calls together in the same reply as parallel tool calls; when making related edits across locations or files, emit them together in the same reply.
   - Fix the root cause cleanly with minimal, idiomatic code, run the relevant checks/tests to verify, and finish with a concise summary.
   ```
2. **标准 6 工具精确规格（返回值直接作为 `role="tool"` 的纯文本 `content`）**：
   - `read(file_path: str, offset: int = 1, limit: int = 2000)`（`exclusive=False`）：
     - 1-based 行号；默认并封顶 `2000` 行 / `50,000` 字节 / 单行 `2000` 字符；支持物理目录与 `workspace=None` 无盘快照；
     - 输出纯文本：`1: <line1>\n2: <line2>\n...\n\n(End of file - total N lines)` 或 `(Showing lines A-B of N. Use offset=C to continue.)`。
   - `edit(file_path: str, old_string: str, new_string: str, replace_all: bool = False)`（`exclusive=True`）：
     - 无任何哈希参数；`O_NOFOLLOW` 防符号链接穿越 + 保留文件权限与 CRLF 行尾 + 默认要求 `old_string` 精确唯一匹配（0 处报错未找到，多处报具体匹配数）；成功返回 `Updated <file_path>`。
   - `write(file_path: str, content: str)`（`exclusive=True`）：
     - 原子创建或替换普通文本文件（防符号链接与保护数据库文件）；成功返回 `Wrote <file_path> (<N> lines)`。
   - `glob(pattern: str = "*", path: str | None = None)`（`exclusive=False`）：
     - 支持 `{a,b}` 花括号、目录前缀、无斜杠基名与零或多层 `**/`，遵守 `.stewardignore`；支持物理目录与无盘快照；返回纯文本路径列表（上限 200 条）。
   - `grep(pattern: str, path: str | None = None, include: str | None = None, context: int = 0)`（`exclusive=False`）：
     - 正则搜索（非法正则返回清晰错误提示），支持 `include` glob 过滤与 `0..20` 上下文行，支持物理目录与无盘快照；返回 `path:line: text` 纯文本（上限 200 命中 / `32 KB`）。
   - `bash(command: str, timeout_ms: int = 120000)`（`exclusive=True`，可选注入自定义 `env` 与 `cwd=workspace`）：
     - 统一经 `agent_runtime.batch.BatchRunner`（`CommandSpec`）执行（`steward/` 内严禁直接 `subprocess`）；
     - 合并 `stdout`/`stderr` 纯文本：若超过 `32,768` 字节，保留**头部 `12 KB` + `\n...[truncated M bytes; full output at <spill_path>]...\n` + 尾部 `20 KB`**（将完整输出写入会话临时 spill 文件，绝不丢弃头部报错！），末尾固定附 `\n[exit code: <rc>]`。

---

## 三、水下微内核不变量

1. **每步原子快照与零 Git 时光机**：
   - 每次工具批次结束后自动调用 `snapshots.capture` 生成新 `tree_id`，与本轮 `[assistant_msg, *tool_msgs]` 一同写入不可变 `nodes` 行；
   - `store.fork(node_id, workspace=new_dir, carry_history=True)` 自动从 `node_id.tree_id` 物化干净目录并继承该点之前的消息链；`carry_history=False, workspace=None` 则建立零磁盘、零作者历史污染的纯净快照分支。
2. **真·物理无盘盲审（`workflows.blind_review`）**：
   - 基于 `store.fork(candidate_head, workspace=None, carry_history=False)` 启动只读分支，工具仅注册 `("read", "glob", "grep")`（直接查 SQLite 中的 `candidate_tree`），首条 `user` 消息仅含原始任务与 `snapshots.tree_diff(base_tree, candidate_tree)`；
   - 审查结束解析 `VERDICT: APPROVED | NEEDS_FIX`；`solve_with_review` 在作者产出非空 diff 时运行无盘盲审，仅在 `NEEDS_FIX` 时分叉修复。
3. **流式协议与缓存守恒**：
   - `OpenAIStreamClient` 默认走 SSE `stream: true`，请求中稳定排序 `tools` 且绝不在对话中途改写历史前缀；
   - 仅当投影消息字节 `>= 280_000` 且可净回收 `>= 32_000` 字节时写入 `folds`，按 `rowid ASC` 钉死历史折叠行，保证后续继续 `100% append_only`。

---

## 四、极简验收要求（快、准、省）

1. **结构整洁度检查**：统计并记录 `wc -l steward/*.py`（仅作客观体量观测，不设死板行数红线；优先保证代码清晰可读、注释到位、无死代码与套娃抽象）。
2. **秒级离线单测 `tests/test_v2_kernel.py`**（`< 2s` 跑完，禁止联网）：
   - 覆盖：① 6 工具纯文本读写搜、CRLF 保持、符号链接拦截、`bash` 头尾保留与 spill 落盘、并行+独占屏障顺序；② `Bonsai` 增量树体积缩减与 `store.fork` 代码+对话同步回滚分叉；③ `Anchored Claim` 文件改 1 字节自动产出过期提醒；④ 高水位 `folds` 跨代前缀钉死；⑤ 删掉作者物理目录后 `blind_review` 无盘读快照抓出缺陷并由 `fork` 修复闭环；⑥ SSE 流式增量解析（含分片 `tool_calls`、`usage` 提取与 `reasoning_content` 剥离）。
3. **单次单边实网冒烟验证（仅跑 `steward` v2 单边，不跑 `pi`、不跑全量旧测试）**：
   - 写一个极简脚本 `benchmarks/verify_v2_selis23.py`（支持 `--fake` 与实网单次运行），用全新 `steward` v2（`solve_with_review`：纯文本 6 工具 + SSE `stream=True` + 无盘盲审）在隔离解包的 `cc1c9e7` 上跑 1 次 `herenfor/selis#23`；
   - 如实记录总行数、实际步数、工具分布、token/cache 账单、盲审结论与最终补丁 diff 到 `docs/v2-verify-results.md`。
