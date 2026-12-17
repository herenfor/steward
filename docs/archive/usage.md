> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 模型、持久化与恢复

## 真实模型演示

从仓库根目录运行，密钥使用已有环境变量，不写入仓库或命令行参数：

```bash
OPENAI_BASE_URL=https://api.example.com/v1 OPENAI_MODEL=deepseek-flash \
  OPENAI_API_KEY_ENV=STEWARD_API_KEY PYTHONPATH=. .venv/bin/python examples/demo_real.py
```

入口打印 `run_id`，事件默认逐条写入 `steward.db`，可通过 `STEWARD_TRACE_DB` 换路径。
只有 `print_marker` 工具，执行固定 Python 命令；演示检查真实退出码、清理状态及 stdout。
模型没有调用工具、重复调用、未结束或命令未成功，入口都会失败。

```bash
.venv/bin/python -m agent.cli trace <run_id> --db steward.db
.venv/bin/python -m agent.cli trace <run_id> --db steward.db --metrics
```

CLI 只读数据库；无库返回 2，无该 run_id 返回 1。缺失完成事件显示 UNKNOWN，
不能根据“没看到失败”推断成功。
`--metrics` 输出 JSON 指标，包括 provider token、输入大小、来源读取与已知/缺失计数。
模型请求缺少 response 时也报告 UNKNOWN；指标口径及组合实验见 [输入与观测](context-observation.md)。

`OpenAICompatibleModel` 使用非流式 `/chat/completions`，也可连接 Ollama 的 `/v1`。
构造时传 `tools=registry.definitions()`；注册 `Tool` 时用 `parameters` 声明 JSON Schema。
HTTP 在线程中执行，有可配置的 socket 超时；不自动重试。
无效 JSON、截断、拒答、缺失结局、重复调用 ID 或非对象参数均报错。
循环测试只用 FakeModel；协议测试只使用手写响应和替身 HTTP 传输，不联网。

## 接入检查点

调用者负责提供相同的任务、工具定义、数据库路径及 run_id；一个 run_id 同时只运行一个 worker。
`Trace` 默认只在内存中，检查点也是显式启用：

```python
from agent.job import Job
from agent.loop import Agent
from agent.trace import SQLiteTrace
from agent_runtime.batch import BatchRunner

# model 和 tools 使用上面的适配器和注册表。
with SQLiteTrace("steward.db", "my-job") as trace, Job("steward.db", "my-job") as job:
    result = await Agent(model, tools, BatchRunner(1), trace=trace, job=job,
                         max_steps=50, max_retries=2).run("固定的任务描述")
```

## 恢复约定

| 检查点 | 含义 | 重启行为 |
|---|---|---|
| READY | 下一步尚未请求模型；前面的完整轮次已提交 | 从保存的步号及会话继续 |
| PREPARED | 已保存模型回复，工具尚未进入执行窗口 | 直接执行保存的调用，不再请求模型 |
| EXECUTING | 已进入执行窗口，但完整结果尚未提交 | 抛出 RecoveryRequired，不重放任何调用 |
| DONE | 最终回复已提交 | 直接返回保存的结果，不调用模型或工具 |

工具完成后先记录事件，再提交新会话和下一步号。外部副作用无法和 SQLite 检查点
原子提交；即使已有工具事件，只要检查点仍为 EXECUTING，仍保守报结局未知。
这也覆盖“命令完成后、下一检查点提交前”被杀的窗口，防止重复副作用。
本版没有自动核销未知状态、进程接管或多 worker 协调；不要直接删除检查点重试有副作用的任务。

达到 `max_steps` 返回 `done=False`，保留 READY；重启时可提高总步数上限。
同一 run_id 传入不同任务会报错。单会话原始消息和失败计数随检查点恢复。
自动保留最近 N 轮及摘要的旧策略已撤回；带非空旧 summary 或 prefix 的检查点会明确报错，
不会静默丢弃内容或重新执行。无压缩内容的旧检查点仍可读取。

重试由模型请求：相同工具名及规范化参数的失败，初次执行后默认最多再执行两次。
批量重试也受预算限制。不同参数算不同调用，总步数另由 `max_steps` 限制。
失败计数随单会话检查点保留，成功后清除此调用的失败计数。
RuntimeBug（包括异常组）直接抛出，不伪装成工具失败，不请求模型重试。

## 已验收边界

2026-11-27：全量离线测试 `208 passed in 58.34s`，原 FakeModel 演示仍通过。
最终代码真实联调 run_id 为 `4ba1a6cf980d450a8569c56e4115001d`，事件保存在本地
`steward.db`（运行产物，不提交）；工具结局 `SUCCEEDED / DONE / 0`，stdout 标记匹配，
模型第 2 步结束。该 run_id 的 CLI 时间线也已查询验证。

- 真实 openai-compatible / deepseek-flash：一次工具调用，结果回填后结束。
- 事件写入者真实 SIGKILL：逐条提交的事件保留，恢复时 seq 续号，run_id 隔离。
- 单会话消息不自动截断或生成摘要，工具调用和结果保持完整。
- READY 初始、PREPARED、工具完成后的 READY、DONE：逐一 SIGKILL，恢复后计数只增加一次。
- EXECUTING 及命令已完成但检查点未提交：SIGKILL 后拒绝重放。
- 执行层没有修改；所有工具仍只经过 BatchRunner。
