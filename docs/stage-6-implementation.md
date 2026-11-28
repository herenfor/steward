> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 6 实现与验收记录

实现依据为 `docs/stage-6-folding-claims-and-teamwork.md`。未修改 `agent_runtime/`、`docs/runtime.md`、`docs/architecture-roadmap.md`、Stage 1 到 Stage 5 规格书或存量测试。

## 实现内容

- `agent/folding.py` 提供 `causal_ledger` 和 `fold_epoch`。折叠只写 `context_epoch_folds` 水位线，不修改原始节点。失败结果、过期文件读取和冗余命令输出被替换为可回读回执，原始 `context_nodes` 仍可逐字读取。assistant tool calls 与 tool call ids 保持一一配对。折叠首步使用 `epoch_fold`，后续步恢复 `steady_step`。
- `agent/claims.py` 提供文件和约束锚点卡片。卡片至少绑定一项文件或约束。文件哈希变化或任务级 `SUPERSEDES` 约束变化会自动将卡片标记为 `STALE`。没有卡片时胶囊结构保持旧格式。
- `agent/toolpack.py` 提供按需注册的 `patch_file`、`grep_files`、`glob_files`。工作区调用由 `WorkspaceTools` 绑定为 `TaskSpec` 并交给 `BatchRunner`。工具实现包含哈希锁、原子替换、权限保留、忽略集、二进制和超限文件过滤。
- `agent/teamwork.py` 提供图隔离无盘盲审、时光机负向分叉和硬验证赛马。盲审继承候选文件树但只把基线和契约放入 `sources`。候选上下文无法通过 `read_context` 或后续 source offer 到达。赛马按轮并发推进，验证器凭证决定胜者，未知状态不会被清理。
- `ContextStore` 增加 `record_claim`、`claim_status`、`claims_for`、`causal_ledger`、`fold_epoch`。`ContextWorkbench` 增加三个协作原语便捷入口。持久化使用 SQLite、JSON 和 zlib。

## 离线验证

执行命令如下。

```text
PYTHONDONTWRITEBYTECODE=1 .venv/bin/pytest -q
PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 .venv/bin/python examples/demo_epistemic_kernel.py
```

新增 `tests/test_folding_claims_and_teamwork.py` 只使用 FakeModel、替身传输和 BatchRunner，不联网。

## 演示指标

一次离线运行得到以下结果。

| 指标 | 实测值 |
|---|---:|
| 折叠前消息投影 | 21,712 B |
| 折叠后消息投影 | 5,383 B |
| 折叠减少 | 75.21% |
| 被覆盖失败步 | 2 |
| 折叠后阶段 | `epoch_fold` → `steady_step` → `steady_step` |
| 盲审候选历史读取 | 被拒绝 |
| 赛马轮数 / 实际步数 | 3 / 6 |
| 无提前停止对照步数 | 9 |
| 提前停止节省 | 3 步 |
| 独立验收 | `SUCCEEDED / DONE / 0` |
| 总耗时 | 0.156178 秒 |

演示先完成多步失败诊断和修复，再登记文件锚点。作者沙盒销毁后，盲审通过无盘快照定位缺陷。时光机从历史快照恢复干净目录，赛马选择通过验证器的哈希锁修复，败者停在 READY 并回收物理目录。旧声明在文件改变后自动变为 `STALE`。

## 最终审计

最终全量测试结果为 570 passed in 66.35s，其中存量 561 项原样通过，新增 9 项通过。所有改动保留在工作区，未执行 git commit 或 git push。
