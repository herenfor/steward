# Steward v2

Steward 是一个长跑编码 Agent 的微内核：模型只面对 6 个纯文本工具，水面之下由确定性状态机维护快照、因果 DAG、证据隔离与可回滚分支。

## 核心理念

- 模型不写哈希、不拼 JSON 协议信封、不管理分支号；工具输入输出都是普通文本，错误以 `Error: ...` 返回。
- 工具只有 6 个：`read`、`edit`、`write`、`glob`、`grep`、`bash`。
- 每次工具批次后自动捕获不可变快照；快照、分支、折叠、认领、收据和 inbox 都由微内核维护。
- 模型看到的是“当前分支投影”，不是整个仓库历史；盲审与探针在无盘 fork 中运行，看不到作者历史。
- 失败、超时、取消和清理状态原样回填，不把不确定的副作用伪装成成功。

## 两层结构

```text
steward/          微内核：快照、DAG、工具、模型循环、工作流
agent_runtime/    进程执行底座：进程组、超时、取消、清理、BatchRunner
```

### `steward/` 模块职责

| 文件 | 职责 |
|---|---|
| `steward/__init__.py` | 公共出口：`Store`、`Tools`、`snapshots` 等 |
| `steward/snapshots.py` | 内容寻址 blob、Bonsai keyframe/delta、`.gitignore`/`.stewardignore` 过滤、已跟踪基线保护 |
| `steward/dag.py` | SQLite 因果 DAG：节点、分支、fold、claim、receipt、inbox；`fork` 物化或无盘分支 |
| `steward/tools.py` | 6 个纯文本工具；`bash` 经 `agent_runtime.batch`，输出 12 KB head + 20 KB tail |
| `steward/llm.py` | OpenAI 兼容 SSE、usage/cache 遥测、同轮 thinking replay、空闲看门狗 |
| `steward/loop.py` | 单步/分支循环：工具分段屏障、快照、收据、280 KB 折叠、步数提示 |
| `steward/workflows.py` | `run_probe`、`blind_review`、`solve_with_review`、`speculative_race` |

### `agent_runtime/` 模块职责

| 文件 | 职责 |
|---|---|
| `agent_runtime/batch.py` | `BatchRunner` 并发屏障、`CommandSpec` 子进程任务 |
| `agent_runtime/process.py` | 进程组生命周期、超时/取消、SIGTERM → SIGKILL 清理 |
| `agent_runtime/task_state.py` | `state` / `cleanup` / `returncode` 三字段状态机 |
| `agent_runtime/store.py` | SQLite 任务记录与恢复 |

## 关键机制

- **Bonsai 快照**：32 步 keyframe + delta 链；1 秒 racy stat cache；内容寻址 blob；超过 2 MiB 只存哈希。
- **忽略规则**：`.gitignore` 与 `.stewardignore` 按 last-match-wins 合并，支持 `!` 取反、前导 `/` 根锚定、末尾 `/` 仅目录和 `**`；已跟踪文件即使后来被规则命中仍保留。
- **因果 DAG**：`fork(node_id, workspace, carry_history)` 复制分支；`carry_history=False` 加 `workspace=None` 得到零磁盘盲审视图。
- **Thinking replay**：同一 user turn 内的 `reasoning_content` 随 assistant tool-call 消息回放；跨 turn 或折叠后剥离，避免旧推理污染前缀。
- **确定性折叠**：投影达到 280 KB 且可回收至少 32 KB 时折叠；收据按 rowid 固定，旧收据不改写。
- **工作流**：作者默认 60 步；盲审默认 8 步、单文件 diff 20 KB、总 diff 120 KB；修复默认 25 步；探针默认 6 步。
- **盲审收口**：盲审结束仍无 `VERDICT` 时，追加一条无工具 user 消息并做一次 `tools=None` 补全，强制落盘结论。
- **Bash 契约**：输出上限 32,768 字节，保留 12 KB head + 溢出提示 + 20 KB tail，末尾附 `[exit code: N]`。

## 一次运行里发生什么

1. `solve_with_review` 从基线节点 fork 作者分支，并把基线树物化到工作区。
2. 作者每步调用模型；工具批次按 `exclusive` 分段，经 `BatchRunner` 执行。
3. 批次后 `snapshots.capture` 生成新树，节点、收据和 inbox 在同一事务落盘。
4. 作者结束或步数耗尽后，`blind_review` 在无盘分支读取候选树与 unified diff。
5. `NEEDS_FIX` 时 fork 修复分支；否则最终树直接进入 L1。
6. L1 在物化副本上运行 cargo/tsc/vitest，并对比基线失败集合。

## 快速上手

```bash
# 全仓极速离线测试
.venv/bin/python -m pytest -q

# 端到端自检：作者 + 无盘盲审 + 分支回滚修复
.venv/bin/python benchmarks/verify_v2_selis23.py --fake
```

真实网络单边验证需要环境中提供 `STEWARD_API_KEY`（或 `OPENAI_API_KEY`）及可选 `STEWARD_BASE_URL`；脚本只从环境读取密钥，不写入日志、报告或 `bash` 子进程环境。

```bash
.venv/bin/python benchmarks/verify_v2_selis23.py
```

## 文档导航

- [v2 微内核蓝图](docs/v2-microkernel-blueprint.md)：当前实现边界与验收项。
- [selis#23 实测结果](docs/v2-verify-results.md)：当前 v2 单边验证记录。
- [执行层语义](docs/runtime.md)：`state` / `cleanup` / `returncode`、进程组与清理流程。
- [历史文档索引](docs/HISTORICAL.md)：v1 设计、实现与 benchmark 证据；仅作历史参考。

## 边界与现状

- 当前仓库只保留 `steward/` + `agent_runtime/` 双层结构；旧 v1 `agent/`、旧演示和旧双臂脚本已退役。
- `docs/v2-microkernel-blueprint.md` 中“保留旧 `agent/` 暂不删除”的过渡说明已被 v1 剥离取代；蓝图其余设计仍为当前依据。
- 运行时不依赖第三方库；模型客户端使用标准库 HTTP/SSE。
- `benchmarks/verify_v2_selis23.py` 是单边验证，不构成跨臂胜负结论；`benchmarks/results/` 保留历史 JSON。
- 验证过程不执行 `git commit` / `git push`；真实网络运行按需手动触发。
- `tools/mutate.py` 保留为执行层变异测试工具；`docs/` 下的规格文档由 `SHA256SUMS` 锁定。

## 许可证

Copyright 2026 herenfor. 本项目采用 [Apache License 2.0](LICENSE) 开源许可协议。
