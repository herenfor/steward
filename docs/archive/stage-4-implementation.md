> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 4 实现与验收记录

2026-11-27。实现范围以 [Stage 4 规格](stage-4-reactor-and-unification.md) 为准。

## 实现边界

- `agent/protocol_turn.py` 收拢模型观测、只读工具、单独提交校验和协议修复预算；提交校验通过 `BatchRunner` 的 `TaskSpec` 执行。`ContextWorkbench.decide`、`Dialogue.propose` 保留原参数、返回值、异常类型、反馈格式和 trace 事件名，存储提交仍在修复循环外。
- `compose(..., trap_enabled=True)` 显式开启父帧 `trap_blocked`，默认值为 `False`。旧库迁移默认关闭；关闭时工具声明保持原顺序及内容。`handoff` 省略开关时继承，显式 `False` 可关闭；`recompose` 自动继承原视图的 `trap_enabled` 与 `probe_enabled`。
- 挂起时，问题、选项与内核验证的证据剪报随步骤结果一同落盘，分支保持 `RUNNING`，执行阶段进入 `WAITING`，消耗一步预算。`Dialogue.snapshot()` 的 `blocked` 暴露阻塞项。`continue`、`recompose` 在应用事务内解除阻塞，不补充预算；最后一步触发挂起后，答复使任务按预算结束为 `INCOMPLETE`。
- `BoundaryReactor` 幂等收信，在步骤完整落盘后处理新意见；协调前排空活跃探针。`step_all()` 每任务最多推进一步，并发上限独立控制；`run()` 在完成、全部等待或不可推进时返回，避免空转。规划期间的新消息使旧提案失效，下一轮重新规划。
- 并行步骤中模型传输异常不会取消兄弟步骤：等待全部结果落盘后才抛出异常。`ACTIVE` / 未知执行结局不自动重放，不中断正在运行的子进程。
- `WorkspacePool` 为重组提供单调编号的不重叠目录，重开后识别已有目录；目录创建与失败回滚沿用原应用事务。反应堆锁仅协调当前实例，不引入跨进程多写入者或常驻网络服务。
- 未改 `agent_runtime/`、`docs/runtime.md`、任何已有 `docs/stage-*.md` 或架构路线图；未实现 Stage 5/6。所有命令执行仍经过 `BatchRunner`。

## 离线验收

最终代码全量执行：

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/pytest -q
```

结果：**548 passed in 65.22s**，原有 510 项全部保留，新增 38 项位于 `tests/test_reactor_and_traps.py`。新增测试以 FakeModel 驱动并禁止网络连接，覆盖：协议修复及耗尽、原生与纯 JSON 提交、默认 schema、旧库迁移、开关继承、挂起参数与父/子帧权限、剪报验证、事务回滚、末步预算、真实子进程运行时插话、探针正常返回与耗尽、未知结局不重放、多任务凭证隔离、目录分配回滚、限并发、传输失败等待兄弟步骤、规划期间再收信及完整长任务。

另以最终入口单独运行离线模式：

```bash
PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1 .venv/bin/python examples/demo_long_horizon_real.py --fake
```

结果：44 次模型请求（42 次执行、2 次对人规划），24 轮，0 次传输失败，0.530 秒。两个任务均通过独立验收，实际触发探针、公证剪报、主动挂起和一次局部 `SUPERSEDES` 重组。beta 的游标、head、文件树不变，凭证保持 `VALID`。FakeModel 未提供服务端用量，所有缓存比例保持缺失，不估算或补零。

离线现场：`/tmp/steward-long-horizon-7zkrzyxx/`，汇总为 `workflow.json`，另有 `contexts.db`、`trace.db`；标准输出在 `/tmp/steward-stage4-fake-output-final.txt`。

## 真实 OpenAI-compatible / deepseek-flash 实验

环境存在 `STEWARD_API_KEY`，已实际运行以下入口，使用仓库OpenAI 兼容接口 配置；密钥不写入记录：

```bash
PYTHONPATH=. .venv/bin/python examples/demo_long_horizon_real.py
```

最终成功现场：`/tmp/steward-long-horizon-r75qwypa/`；原始 `workflow.json`、`contexts.db`、`trace.db` 保留，标准输出在 `/tmp/steward-stage4-real-output-final.txt`。这些 `/tmp` 文件是本机实验现场，可能随系统清理消失；下表保留本轮关键指标。

总耗时 **165.237 秒**，28 轮、**54 次模型尝试**：48 次执行请求（40 次返回、8 次传输失败），另有 6 次对人规划请求。执行请求的四阶段及持续推进指标如下，未混入对人规划用量。比例按有效成对 input/cached token 总和加权：

| 阶段 | 请求数 | 有效用量对 / 缺失 | 本地可比较 / append_only | 输入 token | 已缓存 token | 非缓存 token | 缓存率 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `cold_init` | 2 | 2 / 0 | 0 / 0 | 4,515 | 256 | 4,259 | 5.67% |
| `recompose_boot` | 1 | 1 / 0 | 0 / 0 | 4,189 | 256 | 3,933 | 6.11% |
| `probe_enter` | 4 | 2 / 2 | 4 / 2 | 5,473 | 4,608 | 865 | 84.20% |
| `probe_return` | 2 | 2 / 0 | 2 / 2 | 6,292 | 4,608 | 1,684 | 73.24% |
| `steady_step` | 39 | 33 / 6 | 39 / 33 | 179,833 | 164,352 | 15,481 | **91.39%** |
| 执行请求合计 | 48 | 40 / 8 | 45 / 37 | 200,302 | 174,080 | 26,222 | **86.91%** |

`steady_step` 本地 `append_only` 比例为 84.62%；仅统计其中 31 个有效连续推进样本，服务端缓存率为 91.63%。上述请求数和本地比较包含失败后重复尝试；相同请求重试不等同于新增前缀，不把失败请求的缺失用量当成零。所有阶段有效用量对均无非法值；`legacy_unknown` 为 0 次。

实验曾出现 HTTP 失败或超时：最终成功运行中有 8 次执行模型失败，分布于 6 个宿主重试轮次（`transport_failures=6`，该字段计捕获异常的轮次，非底层失败请求总数）。demo 显式在安全边界重试，并从持久步骤事件补收已成功的兄弟结果；未重放已完成的写入或验证。对人协议还发生 1 次错误反馈后修正。更早两次运行在传输失败处退出，现场分别为 `/tmp/steward-long-horizon-kgg4ha12` 和 `/tmp/steward-long-horizon-aqsjr8y3`，不计入成功运行指标。

最终结果：

- alpha 触发 `trap_blocked`；用户将费率由 7 改为 11，只对 alpha 重组，产生 1 条 `SUPERSEDES` 边；新旧模块均按新需求验收。
- beta 继续使用费率 3；alpha 重组前后 `same_cursor`、`same_head`、`same_tree` 全为 `true`，其既有凭证仍为 `VALID`。
- 两个探针共返回 6 条公证剪报，挂起问题另含 1 条公证证据；均带 `kernel_verified`、原文范围及 SHA-256。
- alpha、beta 最终均为 `COMPLETE`，独立验收均为 `SUCCEEDED / DONE / returncode=0`。

本轮验证了并行推进、主动提问、用户新意见和局部交接的完整通路。**实测未达到长任务 98% 缓存目标**；本次是单次带传输失败和多次上下文边界的长序列，不能据此承诺服务端命中率或认定与其他框架相比更快。Stage 4 没有增加压缩、缓存伪造或 Stage 5 折叠机制。

## 审计状态

`git diff --check` 通过。保护清单中的 14 个文件逐一 SHA-256 对比一致；`agent/` 没有新增直接起子进程的入口，已有 `workspace.py` 的 `os.execvpe` 字符串仍作为交给 `BatchRunner` 的命令内容。工作区保留全部改动，未执行 `git commit` 或 `git push`。
