# Steward Rust 内核契约 · Phase 18

Python 或 TS 宿主决定何时调用模型、运行工具、记录证据和折叠历史。Rust 同步执行状态转换，维护因果历史、认识论账本和 Bonsai 快照。对于相同的已存历史和树，投影、差异与重放顺序确定。节点和分支使用新生成的不透明字符串 ID，记录时间使用 Unix 毫秒；相同输入创建的快照树具有相同 ID。

## 工程边界

| Crate | 职责 | 直接依赖 |
| --- | --- | --- |
| `steward-kernel` | 状态机、`EventStore`、内存实现、共享投影、路径和 ignore 规则、SHA-256、行级 diff、ID | 标准库 |
| `steward-kernel-sqlite` | 原子写入、SQLite 读视图、账本、文件采集与恢复、内容寻址存储 | kernel、rusqlite、flate2 |
| `steward-kernel-bridge` | JSONL 编解码和 stdin/stdout 循环 | kernel、SQLite 适配器、serde、serde_json |

新事件种类由宿主命名，例如 `review.observation`。内核保留未知 `kind`、`version` 和原始字符串 `payload`。新存储后端可实现 `EventStore` 并直接复用投影规则。SQLite 使用外键、15 秒 `busy_timeout` 和内置 JSON 函数。可写会话和 blob 池分别按各自路径选择日志模式。确认位于本地 Linux 文件系统时默认使用 WAL，其余使用 DELETE。`STEWARD_SQLITE_JOURNAL` 可指定 `WAL`、`DELETE`、`TRUNCATE` 或 `MEMORY`，不区分大小写。`:memory:` 探针不受文件库日志配置影响。

## 因果图与视图

- 节点含 `id`、`parent`、有序 `events`、`workspace`、`supersedes` 和 `created_ms`。`workspace` 是可空的树引用，`supersedes` 是审计标记。分支含 `id`、`head`、head 节点的快照引用 `workspace`、物理目录 `workspace_root`、`system_prompt`、`state` 和 `created_ms`。
- `create_root` 从物理目录创建时先采集快照并绑定目录。显式树引用和空工作区都支持无盘创建。`append` 要求非空事件批次，在同一事务中读取当前 head、继承或覆盖工作区、插入节点并推进 head。可同时提交 `receipts`、`consume_inbox_ids` 和 `report_claim_ids`，三个数组省略时均为空。收据绑定新节点，截断规则与 `record_receipt` 相同，按输入顺序返回 `receipt_ids`。无收据时仅返回 `node`。消息和 claim 必须仍在本分支待处理，任一步失败则整个事务回滚。
- `fork` 始终继承源节点的快照。`carry_history=true` 将源节点设为 parent，默认继承最近包含源节点的分支提示词，并顺序复制截至该节点的 fold。`false` 创建无 parent、无历史 fold 的新根，仅使用显式传入的提示词。有 `workspace_dir` 时，目标须为新目录或已有空目录；物化或数据库插入失败会清理本次新建的目标目录。
- `branch_at` 返回最近创建且包含该节点的分支。`root_workspace` 沿 parent 链返回最早节点的树引用。分支状态初始为 `READY`。`READY` 可进入 `RUNNING`、`COMPLETE`、`FAILED`；`RUNNING` 可进入 `COMPLETE`、`FAILED`、`INCOMPLETE`；`INCOMPLETE` 可恢复为 `RUNNING`，也可收口为 `COMPLETE` 或 `FAILED`；`COMPLETE` 可在追加下一轮用户指令前回到 `READY`，但不得直接跳到 `RUNNING`；`FAILED` 是严格不可逆终态。重复设置当前状态幂等。
- `raw_chain` 按 root 到 head、节点内按事件序号还原原始链。SQLite 通过一条递归 CTE 联结事件。历史和分支查找最多沿父子关系遍历 100000 层；读取完整历史未能在上限内到达根节点时返回错误。`record_fold` 仅接受当前链上的 checkpoint 和非空白回执；fold 按整数 ID 追加。`projection` 在无可见 fold 时直接展开原始事件，否则保留截至最新可见 checkpoint 的第一条 `user_message`，仅输出该 fold 的原始 `fold_receipt`，最后展开 checkpoint 后的事件。`young_events` 返回同一尾段的 `(node_id,event)`，无 fold 时覆盖整条链。

## 认识论账本

`record_claim` 将 1–1000 个字符的非空白陈述绑定到当前 head，并记录每个规范化路径当时的 SHA-256。路径列表须非空，文件须存在于树中。`stale_claims` 比较当前树，返回有文件变更或删除且未报告的 claim。`mark_reported` 默认 `true`，在同一事务中标为已报告。传 `false` 时只读，返回 `reported=false`。宿主可先读取这些 claim 和 `pending_inbox`，再通过 `append` 一次性提交事件和对应 ID。claim ID 沿用内核的字符串，`report_claim_ids` 也接受整数并按十进制文本匹配。

`record_receipt` 存储宿主提供的命令、退出码、工作区和输出。缺省树引用取自指定节点。命令保留前 4000 个 Unicode 标量值，输出保留末尾 8192 个。`receipts` 按 ID 升序返回收据。省略 `limit` 或传 `null` 时返回分支的全部收据，指定数量时取最近的相应条数。空白 inbox 消息会在覆盖或写入前被拒绝。`enqueue_inbox` 的 `supersedes=true` 消费该分支此前的待处理消息。`consume_inbox` 按 ID 升序一次性取出并标记已消费。

## Bonsai 快照

路径使用规范化的相对 POSIX 表示。绝对路径和 `..` 会报错；采集跳过符号链接，根路径及恢复路径中发现符号链接时拒绝操作。默认排除 `.git`、`node_modules`、`target`、`__pycache__`、`.vite-temp`，以及数据库本身、SQLite 侧车和调用方的 `protected` 路径。先读取 `.gitignore` 再读取 `.stewardignore`，最后一条匹配规则决定结果。支持 `#` 注释、转义的开头标记、`!` 重包含、目录规则、锚定路径与 `*`、`?`、`**`。字符类支持 `[abc]`、`[a-z]`、`[!a-z]` 和 `[^a-z]`，匹配范围限于单个路径分量。未闭合的 `[` 解释为字面字符。已跟踪路径通过普通 ignore 规则后仍参与采集。

`STEWARD_STAT_CACHE` 默认 `auto`，仅在**工作区**挂载点确认为本地 Linux 文件系统时允许复用摘要，独立于数据库位置。网络、未知和非 Linux 文件系统默认逐文件流式重算 SHA-256。`on` 允许复用，`off` 强制重算。取值不区分大小写，非法值使采集失败。

缓存按工作区与路径记录 `dev`、`ino`、`size`、`mode`、`mtime_ns`、`ctime_ns`、`sha256` 和 `captured_ns`。允许复用时仍要求六项元数据相同、`mtime_ns + 1s < captured_ns` 且 blob 可用或条目为 external。采集比较打开文件前后的元数据并复扫文件列表，检测到变动会回滚本次捕获。文件不超过 2 MiB 时按内容散列保存，超过 4 KiB 的正文尝试 zlib 压缩。超过 2 MiB 的文件只存条目及 `external=true`。关闭复用时仍更新缓存中的来源路径。

树 ID 是完整条目数组的 SHA-256。条目按路径排序，字段按键排序，使用紧凑 UTF-8 JSON，普通条目省略 `external`。无变化复用原树；首棵树和深度达到 32 时存完整数组，中间存含 `base`、`depth`、`upserts`、`deletes` 的 JSON 对象。读取时从最近 keyframe 依次应用 delta。`changed_files` 返回排序后的增删改路径。文本差异保留三行上下文，改动间超过六行公共行时拆分 hunk。文件新增或删除用 `/dev/null` 表示缺失的一侧，零字节空文件增删也会生成 hunk。Myers 回溯的编辑距离上限为 1024，超过后使用有序公共行生成可应用的差异。二进制、external 及仅权限变动分别返回说明。

`materialize` 支持全量与路径前缀选择，逐文件在同目录写临时文件、设置权限、`fsync` 并原子替换。external 文件从缓存记录的来源读取，须匹配大小和 SHA-256。直接调用默认跳过无法恢复的 external 文件，返回实际写入的路径。`strict_external=true` 时此类文件会导致报错，先前已恢复的文件可能保留。指定物理目录的 `fork` 始终要求整棵树恢复完整，缺失时返回 `cannot materialize external file: <path>`，回滚本次创建的文件和目录，不创建分支。

### `merge_trees`：共同基树、提案树、结果树

`base_tree` 和各 slice 的 `tree_id` 均须存在；`slice` 是唯一的非负整数，输入顺序无关。空提案集返回基树。合并只读不可变快照，在一个事务内写入合成 blob 和按完整 keyframe 散列的结果树，不读取工作区、不更新 stat cache。`merged_files` 是相对基树的实际增删改路径，`approximate_files` 是使用有界回退对齐的路径，均按路径排序。

- 每条路径只考虑不同于基树的提案。没有提案则保留原条目；所有提案相同则直接采用（含删除）。不兼容的新增报 `add_add`，删除与修改并存报 `delete_modify`，均保留原状态。已有文件的 mode 与内容独立归约：同一维度只有一个非基值就采用；竞争权限报 `mode_conflict` 并保留基权限。竞争内容含 NUL 或 external 时报 `binary_conflict`；合成结果超过 2 MiB 时报 `blob_too_large`，两者仅回退内容。
- 文本按字节切行（保留换行）；Myers 编辑段按基树位置排序，闭足迹相交或接触即归入同一连通分量。仅比较该分量各写入者补齐未改基行后的完整字节。相同则采用，否则保留分量的基字节，不插冲突标记。`text_conflict` 的 `base_range`、`merged_range` 均为从零开始的半开行区间（同隙插入可为空）。`base_excerpt` 和各 `proposals[].excerpt` 为最多 4 KiB 的有损 UTF-8 预览，附原始 `base_byte_len` / `byte_len` 和 `base_truncated` / `truncated`。`approximate_alignment` 标示此文件是否使用过 Myers 回退。
- 结果中的文件不能同时是另一文件的目录。对每个最外层冲突文件前缀，整棵子树恢复为基树，替换该处的全部诊断为一个 `path_topology`；`proposals` 按 slice 列出该子树中变更的路径。合法的单方文件与目录转换不回退。

### 共享 blob 池与离线维护

`steward-kernel-bridge <session.db> --blob-pool <blobs.db>` 为新会话启用 `pool.v1`。池使用独立连接，不使用 `ATTACH`。采集和合并先提交缺少的 blob，再提交会话树与缓存。zlib 仅在压缩后更小时使用。旧会话仍使用内联存储，已标记 `pool.v1` 的会话则必须提供池路径。

`steward-kernel-bridge <session.db> [--blob-pool <blobs.db>] --read-only` 仅以只读方式打开已有会话及所需的池，跳过迁移和日志模式配置。无日志侧车的 WAL 库按静态文件读取，其他情况由 SQLite 正常加锁读取。允许查询及 `stale_claims(mark_reported=false)`。写入请求（含 `race_base` 和 `materialize`）返回 `store is opened read-only`。

以下命令向 stdout 输出单个 JSON 对象：

```text
steward-kernel-bridge --migrate-session <session.db> --blob-pool <blobs.db>
steward-kernel-bridge --inspect-session <session.db>
steward-kernel-bridge --prune-stat-cache <session.db>
steward-kernel-bridge --sweep-pool <blobs.db> --sessions-dir <sessions> [--dry-run]
steward-kernel-bridge --export-inline <session.db> --blob-pool <blobs.db> --out <new.db> [--active-branch <id>] [--workspace-exclusions <json>]
```

迁移前关闭目标会话的 bridge。清扫前停止所有共享此池的写入者，并确保 `<sessions>` 包含引用此池的全部会话。清扫保留所有树的引用（不仅是当前 head）。

- `--inspect-session` 通过内置 SQLite 返回 `blob_storage`、`inline_bytes`（池模式为 `null`）和文本列引用的去重排序 `legacy_logs`。检查和 `--sweep-pool --dry-run` 不改写输入库或创建输入侧车，未合并的日志在私有副本中读取。
- `--prune-stat-cache` 仅清理已消失的 `steward-race-*`、`steward-split-*` 临时工作区缓存，返回 `removed_rows`。迁移和导出的副本也执行此清理。
- `--export-inline` 在输出目录内的 `0600` 临时文件中内联并校验所有引用的 blob。`store_meta` 记录 `blob_storage=inline`、`exported_active_branch`（缺省取最近创建的分支）和可选的 `workspace_exclusions` JSON。关闭并同步后原子发布，不覆盖现有输出。external 文件仍需可验证的原始来源。

## JSONL 协议 v1

生产与宿主接入直接运行 `target/release/steward-kernel-bridge <sqlite-path>`，将 `<sqlite-path>` 替换为状态库路径。发布时执行一次 `cargo build --release -p steward-kernel-bridge` 即可生成该单文件程序。SQLite 已编入二进制，Linux 产物使用系统基础运行库。进程从 stdin 读取 UTF-8 JSON，每行一个请求，立即向 stdout 输出一行结果。省略可选字段或传 `null` 表示无值；可省略的数组 `protected`、`paths` 在省略时取 `[]`。注意 `record_claim.paths` 必填。

```jsonl
{"op":"ping"}
{"ok":true,"result":{"service":"steward-kernel","version":1}}
```

错误响应形如 `{"ok":false,"error":"…"}`。解析、字段校验或单个操作失败后可在同一进程继续发送请求。下表 `?` 表示可省略，结果列给出 `result` 的字段。

| op | 请求字段 | 结果 |
| --- | --- | --- |
| `ping` | — | `service, version` |
| `create_root` | `workspace_dir?` 或 `workspace_ref?`，`system_prompt?`；旧字段 `workspace` 若为已有目录则采集，否则作为树引用 | `branch` |
| `append` | `branch, events[], workspace?, supersedes?, receipts[{command,exit_code,workspace?,output}]?, consume_inbox_ids[]?, report_claim_ids[]?` | `node, receipt_ids[]?` |
| `fork` | `node, carry_history, workspace_dir?, system_prompt?` | `branch` |
| `fork_in_place` | `node, carry_history, workspace_root, system_prompt?` | `branch`，绑定已存在的非空物理工作区，不物化、不清空 |
| `branch` | `branch` | 分支对象 |
| `node` | `node` | 单个节点对象，结构同 `raw_chain.nodes[]` |
| `branch_at` | `node` | 分支对象 |
| `root_workspace` | `branch` | `workspace` |
| `raw_chain` | `branch` | `nodes[]` |
| `projection` | `branch` | `events[]` |
| `young_events` | `branch` | `events[]`，每项含 `node_id, event` |
| `set_state` | `branch, state` | `state` |
| `record_fold` | `branch, checkpoint_node, workspace?, receipt` | `fold_id` |
| `folds` | `branch` | `folds[]` |
| `record_claim` | `branch, text, paths[]` | `claim_id` |
| `stale_claims` | `branch, mark_reported?` | `claims[]`，含 `anchors[{path,sha256}]` |
| `record_receipt` | `branch, node, command, exit_code, workspace?, output` | `receipt_id` |
| `receipts` | `branch, limit?` | `receipts[]` |
| `enqueue_inbox` | `branch, content, supersedes`（布尔值） | `inbox_id` |
| `pending_inbox` | `branch` | `messages[]`，按 ID 升序返回未消费项，不修改状态 |
| `consume_inbox` | `branch` | `messages[]` |
| `capture` | `workspace_dir, base_tree_id?, protected[]?` | `tree_id` |
| `merge_trees` | `base_tree, slices[{slice,tree_id}]` | `tree_id, merged_files[], conflicts[], approximate_files[]`；冲突均含 `path, kind` |
| `workspace_files` | `workspace_dir, protected[]?` | `files[]`，与首次捕获同规则的物理目录扫描，按相对 POSIX 路径排序，不创建快照 |
| `database_files` | — | `files[]`，当前连接的磁盘库和预留的 `-wal`、`-shm`、`-journal` 绝对路径，内存库返回空数组 |
| `list_files` | `tree_id` | `files[]` |
| `entries` | `tree_id` | `entries[]`，含 `path, sha256, size, mode, external` |
| `read_text` | `tree_id, path` | `text`（UTF-8） |
| `read_bytes` | `tree_id, path, max_bytes?` | `data_b64, size, external`；外部或超限文件不返回内容 |
| `put_blob` / `read_blob` | `data_b64` / `sha256` | `sha256, size` / `data_b64, size`，读取时校验哈希 |
| `inspect_media` | `data_b64, crop?, max_edge?, frames?, start_sec?, end_sec?` | `blob_sha256, mime_type, width, height, orig_width, orig_height, format, color, byte_size`；动画另含 `frame_count, duration_sec, sampled_timestamps` |
| `compose_contact_sheet` | `frames[{path 或 data_b64, timestamp_sec?, label?}], max_edge?` | `blob_sha256, mime_type, width, height, frame_count, sampled_timestamps` |
| `inspect_audio` | `data_b64, format?`（`wav` 或 `s16le`）`，sample_rate?, channels?, start_sec?, end_sec?, offset_sec?` | `metrics, duration_sec, blob_sha256, mime_type, width, height` |
| `changed_files` | `base_tree?, head_tree?` | `files[]` |
| `file_diff` | `base_tree?, head_tree?, path` | `diff` |
| `tree_diff` | `base_tree?, head_tree?` | `diff` |
| `materialize` | `tree_id, target, paths[]?, strict_external?` | `paths[]`，已写入的相对路径 |
| `tree_stats` | — | `trees, tree_json_bytes, keyframes, deltas, keyframe_bytes, delta_bytes, blobs, blob_bytes, stored_bytes, cached_paths, cached_workspaces` |

事件含 `kind`、字符串 `payload`、整数 `created_ms` 和可省略的 `version`（默认 `1`）。比较类操作中，缺省树表示空树。`workspace` 在分支、节点和账本对象中编码为树 ID 字符串或 `null`。通过 `raw_chain` 调用可取得节点 ID，通过 `branch` 调用可取得当前 head。
