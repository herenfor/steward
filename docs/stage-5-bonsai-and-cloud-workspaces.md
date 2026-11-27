# Stage 5 实施规格书：Bonsai 增量快照、抗膨胀存储与云就绪无盘工作区

> 总体路线见 [architecture-roadmap.md](architecture-roadmap.md)，前置能力见 [stage-4-implementation.md](stage-4-implementation.md)。
> **硬边界**：不改 `agent_runtime/`、`docs/runtime.md` 及 Stage 1～4 规格书；所有子进程执行仍经 `BatchRunner`；离线测试禁止联网；保持存量 548 项测试 100% 通过。

## 一、本阶段要解决的四个工程问题

1. **消灭大仓库全量目录树膨胀与全盘重扫**：当前 `snapshots.capture()` 每步全盘读取字节并存储完整目录 JSON，在数千文件长跑下会导致数百 MB 重复清单与每步数百毫秒 IO。需升级为 **关键帧 + Bonsai 增量变更集 + 近时强校验缓存**，并沉淀单步文件因果变更表。
2. **拦截日志/构建脏产物与大文件爆库，外置去重大消息**：构建目录、日志和超限大文件不得撑爆 SQLite；跨分支重复出现的大段消息/工具输出需透明压缩去重。
3. **打通云端 Scale-to-Zero 沙盒与无物理目录只读视图（`workspace=None`）**：支持从 SQLite 快照按需稀疏物化目录、支持子进程断电（`ACTIVE`/`UNKNOWN`）后对账并一键无损回滚脏目录，并允许纯只读调研/审查视图在不分配任何磁盘目录的情况下运行。
4. **启用常驻并发保护**：文件型 SQLite 默认开启 `WAL` 与 `busy_timeout`，消除前台高频读取与后台落盘的锁竞争。

---

## 二、具体设计与不变量

### 1. SQLite WAL、脏产物过滤与超限文件摘要（`agent/context.py`、`agent/artifacts.py`、`agent/snapshots.py`）
- **WAL 模式**：当 `ContextStore(path)` 连接真实文件路径（非 `:memory:`）时，自动设置 `PRAGMA journal_mode=WAL` 与 `PRAGMA busy_timeout=5000`（保留 `foreign_keys=ON`）。
- **过滤与 `.stewardignore`**：扩展默认排除集合（含 `.git`、`.venv`、`__pycache__`、`.pytest_cache`、`node_modules`、`.mypy_cache`、`.ruff_cache`、`dist`、`build`、`.tox`、`.nox`）；若工作区根存在常规文件 `.stewardignore`，按非空非 `#` 行的 `fnmatch` 规则过滤相对路径（`.stewardignore` 自身正常入库，拒绝符号链接）。
- **大文件防爆库（`MAX_BLOB_BYTES = 2 * 1024 * 1024`）**：超过 `2 MiB` 的常规文件流式计算 `sha256` 后，在树条目中记录 `{"path", "sha256", "size", "mode", "external": True}`，**不写入 `artifact_blobs`**。`tree_id` 仍完整覆盖其哈希变化（改动照常使旧 `Attestation` 失效）；对 `external=True` 条目调用 `snapshots.read_file` 或 `materialize` 时显式抛出 `ValueError`。

### 2. 关键帧 + Bonsai 增量树、`stat` 近时保护与路径因果索引（`agent/snapshots.py`、`agent/capsule.py`）
- **`tree_id` 真值不变**：`tree_id = digest(encode(sorted_entries))` 计算口径与此前逐字节一致。
- **关键帧 + 增量存储（`CHECKPOINT_INTERVAL = 32`）**：
  - 根节点、无父树节点、`handoff / recompose` 视图根，或距最近关键帧深度 `>= 32` 时，`artifact_trees.entries` 存完整条目列表 JSON `[...]`（与旧格式 100% 兼容）；
  - 深度 `< 32` 且存在父树时，存紧凑增量对象 `{"base": parent_tree_id, "depth": d, "upserts": [...], "deletes": [...]}`（无文件变化时直接复用父 `tree_id`，零新行）；
  - 新增 `snapshots.entries_for(store, tree_id) -> list[dict]` 透明还原完整有序条目（最多读取 1 个关键帧 + 31 步增量），`capsule.py` 与 `read_file` 统一改调该入口。
- **`stat` 缓存与 Racy-Clean 近时强校验**：
  - 维护 `workspace_stat_cache(workspace, path, dev, ino, size, mode, mtime_ns, ctime_ns, sha256, captured_ns, PRIMARY KEY(workspace, path))`；
  - 若文件元组一致、数据库中已有对应 `artifact_blobs`（或原为 `external`），且 `mtime_ns + 1_000_000_000 < captured_ns`（距上次快照超过 1 秒），直接复用 `sha256` 免重读文件内容；**凡处于 1 秒近时窗口内的文件一律强制重读字节校验哈希**，杜绝同秒等长改写漏检。
- **路径变更派生表与零磁盘比对**：
  - 表 `context_file_changes(context TEXT NOT NULL REFERENCES context_nodes(id), path TEXT NOT NULL, kind TEXT NOT NULL, old_sha256 TEXT, new_sha256 TEXT, PRIMARY KEY(context, path))`（`kind` 取 `'added' | 'modified' | 'deleted'`），在节点绑定 `tree_id` 的同一事务内相对 `parent` 树写入；
  - 新增 `store.tree_diff(base_tree_id, head_tree_id) -> list[dict]` 与 `store.file_history(path, *, head_id=None) -> list[dict]`（反查沿途或全库改动该路径的节点 ID、变更类型与前后哈希），纯 SQLite 完成，不依赖磁盘目录存在。

### 3. Context 大消息块透明压缩去重（`agent/context.py`）
- 表 `context_message_blobs(sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, content BLOB NOT NULL)`。
- 在 `_insert` 同一事务内：单条消息的字符串 `content` UTF-8 长度 `<= 4096` 字节时保持原样内联（兼容所有短消息直接查询）；`> 4096` 字节时按原始 UTF-8 `sha256` 去重存入 `zlib.compress` 压缩字节，行内替换为 `{"__blob__": sha256, "size": byte_len}`，`store.node()` 读取时透明解压还原，对外返回结构逐字不变。

### 4. 按需稀疏物化、崩溃脏盘回滚与无盘只读视图（`agent/snapshots.py`、`agent/views.py`、`agent/context_tools.py`）
- **稀疏物化与脏盘回滚**：
  - `snapshots.materialize(store, tree_id, target, *, paths=None, clean=False) -> list[str]`：将 `tree_id` 全量或仅按 `paths`（精确相对路径或目录前缀）物化到 `target`，校验路径越界与 `external` 限制，恢复文件权限位；`clean=True` 时清理目标中不在所选快照内的多余常规文件（遵守忽略集）；
  - `store.workspace_dirty(branch_id) -> list[dict]` 与 `store.restore_workspace(branch_id) -> list[str]`：对比当前物理工作目录与分支 `head` 节点 `tree_id` 的差异，支持在外部误改或 `ACTIVE / UNKNOWN` 异常中断后将磁盘目录一键恢复到最后一次已提交的干净快照（不自动篡改 `UNKNOWN` 分支状态或重放步骤）。
- **无物理目录只读视图（`workspace=None`）**：
  - `store.compose(task, workspace=None, *, base_context=None, sources=..., entries=..., inputs=..., tools=(), ...)`：当 `workspace is None` 时，`tools` 必须为空（仅允许内置只读视图工具及可选 `probe_enabled / trap_enabled`）；底层库列存空串 `""`，`Branch.workspace` 返回 `None`，目录重叠检查自动跳过空串；
  - 无盘视图绑定 `base_context`（省略时若 `entries` 非空默认取首个入口源节点，否则绑定空树 `[]`），`read_file(branch_id='current', path=...)` 与 `workspace_diff`（当存在 `tree_id` 时）直接走 SQLite 快照与 `tree_diff`，**全程 0 目录创建、0 磁盘拷贝**，即使原产生物理目录已被删除仍可正常推进只读视图与探针。

---

## 三、验收标准

1. **存量回归**：原有 548 项离线测试全部无修改通过。
2. **新增离线测试（`tests/test_bonsai_and_cloud_workspaces.py`）**：
   - **关键帧与增量一致性**：连续推进 `> 35` 步文件修改，验证第 1～31 步存增量、第 32 步自动落关键帧，任意历史节点的 `entries_for`、`read_file` 与 `tree_diff` 完全精确，注入事务异常时跨表原子回滚无悬空引用。
   - **近时强校验与过滤防爆**：验证 `> 1s` 未改文件命中缓存跳过字节读取，而同秒等长原地改写被强制重算捕获；验证 `.stewardignore` 与 `> 2 MiB` `external=True` 文件不进 `artifact_blobs` 且哈希改动仍能使 `Attestation` 转为 `STALE`。
   - **大消息压缩去重**：跨多分支写入重复 `> 4 KiB` 工具输出，验证 `context_message_blobs` 仅存 1 份压缩块且 `store.node() / history()` 逐字无损还原。
   - **云沙盒生命周期与无盘视图**：验证源物理目录彻底删除后，`workspace=None` 只读视图 + `ProbeFrame` 仍可零磁盘审阅代码与查 `file_history / tree_diff`；验证稀疏 `materialize(..., paths=...)` 冷启动检出，以及模拟 `ACTIVE` 中断写脏磁盘后 `restore_workspace` 一键无损回滚。
3. **基准演示入口（`examples/demo_bonsai_cloud.py`）**：构造“百文件仓库多步演进 + 物理沙盒销毁（Scale-to-zero）+ 无盘审查视图定位变更 + 新沙盒稀疏拉起修复验收”全链路演示，输出全量树 vs Bonsai 增量的表体积对比与耗时指标。
