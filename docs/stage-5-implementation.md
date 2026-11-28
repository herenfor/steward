> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 5 实现与验收记录

实现依据为 [Stage 5 规格](stage-5-bonsai-and-cloud-workspaces.md)。

## 快照和文件因果

`tree_id` 仍取完整、有序条目数组的 SHA-256。根节点、交接及重组起点保留完整 JSON 数组。其他新树通常只写相对父树的新增、修改和删除，第 32 层落关键帧。同一内容复用原 ID。若根需要引用已用增量保存的树，该树原地转为完整数组，历史引用继续有效。`entries_for` 最多读取一个关键帧和 31 条增量。`read_file`、视图初始胶囊和无盘比较统一解析此格式。

捕获始终检查目录元数据。设备号、inode、大小、模式、mtime 和 ctime 均一致，且上次捕获时 mtime 已超过 1 秒时，可复用已存 blob 或外部文件的哈希。近时文件重新读取字节。默认构建和缓存目录以及根 `.stewardignore` 匹配项不参与文件树。超过 2 MiB 的文件只存流式哈希和元数据，仍参与凭证失效判定。尝试读取或物化该条目会显式报错。

`context_file_changes` 和快照绑定、消息、工作区元数据缓存共用节点提交事务。`tree_diff` 比较有序条目，`file_history(path, head_id=...)` 可沿父节点和来源引用查询，省略 head 时跨库查询。已有快照的旧库在创建索引时从 SQLite 回填。早于文件快照功能、没有树引用的节点没有可回填的文件历史。

新写入的单条消息在 UTF-8 长度超过 4096 B 时进入按哈希去重的 zlib 块表。`node()` 和 `history()` 还原原始文本。短消息继续内联。文件型 SQLite 连接启用 WAL、5000 ms 忙等待和外键检查。

## 无盘审查和工作区恢复

`compose(task, workspace=None, base_context=...)` 将已保存的树作为当前文件视图。省略 `base_context` 时使用首个入口来源的树，且在无入口时使用空树。无盘分支的 `Branch.workspace` 为 `None`，库中为空串。内置读取、探针、`workspace_diff` 和可选 `trap_blocked` 走同一个执行入口。允许读取的来源仍由上下文图控制。

`materialize(..., paths=[...])` 接受相对路径或目录前缀，恢复文件内容和权限。`clean=True` 清理目标目录中所选快照之外的非忽略常规文件。稀疏检出通常使用新目录和默认的 `clean=False`。若选中外部文件、目标路径越界或存在阻碍物化的符号链接，操作在写入前报错。

`workspace_dirty(branch_id)` 对照当前 head 报告脏盘差异，`restore_workspace(branch_id)` 恢复最后提交的文件树。对 `ACTIVE` 或 `UNKNOWN` 执行应由宿主确认旧执行进程已停止再恢复磁盘。恢复只操作文件，原游标结局和重放门禁继续生效。

## 离线验收

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/pytest -q
PYTHONPATH=. .venv/bin/python examples/demo_bonsai_cloud.py
```

最终全量 **561 passed in 65.38s**。原有 548 项测试全部通过，未修改存量测试。新增 13 项覆盖 37 次变更与逐版本读回、变更索引事务回滚、旧库回填、近时校验、外部文件凭证失效、大消息去重、无盘探针、稀疏检出、崩溃后脏盘恢复、路径边界、热交接关键帧以及 WAL 下的并发读取。模型均使用 FakeModel 或存量测试的替身传输。

## 基准实测

两组对同一份 160 文件的沙盒做相同的 40 次单文件修改，终点树 ID 一致。两组都启用相同的 stat 缓存、blob 去重和文件因果索引。控制组逐快照写完整树，Bonsai 组使用增量。

| 指标 | 全量树 | Bonsai |
|---|---:|---:|
| 文件树数量 | 41 | 41 |
| 关键帧 / 增量 | 41 / 0 | 2 / 39 |
| 树 JSON 大小 | 846,271 B | 50,810 B |
| `artifact_trees` SQLite 表页大小 | 868,352 B | 61,440 B |
| 生成快照耗时 | 0.154400 秒 | 0.157137 秒 |

树 JSON 减少 **94.00%**，表页减少 **92.92%**。表页来自 SQLite `dbstat`，不含索引、WAL 和其他表。生成快照耗时包括打开库与完成初始快照，以及 40 次写入和捕获。这次单样本显示存储体积下降，生成时间接近。

- 原沙盒销毁并重开数据库后，无盘审查在 **0.011400 秒**内从 41 条路径历史与新旧快照中定位 `src/rule.py`。
- 稀疏拉起在 **0.002199 秒**内建立新沙盒并物化 `src/rule.py` 和 `src/support.py`。修复及验收耗时 **0.070325 秒**，独立命令返回 `SUCCEEDED / DONE / 0`。
- 整个演示耗时 **0.400355 秒**，含建样本、两组存储对照、销毁、审查、拉起和独立验收。

## 审计状态

保护路径与基线 `76022d2` 一致。子进程仍经 `BatchRunner`，持久化使用标准 SQLite、JSON 与 zlib。全部改动保留在工作区，未执行 commit 或 push。
