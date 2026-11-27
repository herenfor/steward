# 工程线交接：现状、目录、下一步清单

> 给接手这个仓库的 Agent。读完后按第五节清单推进；第四节是硬约束，别绕。

## 一、这是什么

一个**长跑 Agent 的执行骨架**：模型循环在上，可验证的工具执行层在下，中间用事件记录串起来。

```
agent/            模型循环：回复 → 工具调用 → 执行 → 结果回填
agent_runtime/    工具执行层：进程组、超时、取消、清理、状态落盘
```

`agent_runtime/` 是另一个学习仓库里按站点做出来并验收过的执行层（v0.1：117 个测试、48 个变异全部检出），这里原样搬过来，只保留执行层和它的验收测试。**不要重新发明它**：超时、取消、进程组清理、逃逸检测这些语义已经定好了，写在 `docs/runtime.md`。

## 二、现在能跑什么（已验证）

- 127 个测试全过：`test_batch` 72、`test_batch_commands` 13、`test_process` 32、`test_agent_loop` 5。
- `PYTHONPATH=. .venv/bin/python examples/demo.py` 用 FakeModel 跑三步：跑测试 → 写文件 → 结束，事件按顺序打印。
- 循环的行为：模型没有工具调用就结束；有工具调用就交给 `BatchRunner` 执行，把 `state/cleanup/returncode` 原样回填；超过 `max_steps` 返回未完成；调用没注册的工具直接报错。

## 三、目录

```
steward/
├── agent/
│   ├── model.py        Model 协议 + FakeModel（录好的回复）
│   ├── tools.py        工具注册表：工具名 + 参数 → CommandSpec
│   ├── trace.py        事件记录（现在只在内存里）
│   └── loop.py         Agent 循环、最大步数、结果回填
├── agent_runtime/
│   ├── task_state.py   状态机：6 条合法转换，终态不可改
│   ├── process.py      子进程执行器：进程组、SIGTERM→grace→SIGKILL、归属检查
│   ├── batch.py        并发批量运行：超时、取消、结果翻译
│   ├── store.py        SQLite 读写：STARTING → RUNNING → FINISH
│   └── schema.sql      任务表（手写）
├── tests/
│   ├── test_agent_loop.py      agent 循环的端到端测试（FakeModel）
│   ├── test_batch.py           并发与状态机
│   ├── test_batch_commands.py  子进程任务接入
│   ├── test_process.py         进程组、清理、逃逸、泄漏
│   └── test_store.py           落盘：每一行要和真实发生的事对得上
├── examples/demo.py    FakeModel 跑一遍循环
├── tools/mutate.py     变异测试：改坏一处代码，看测试能不能抓住
├── docs/runtime.md     执行层语义（三个字段、状态机、清理、已知局限）
├── docs/handoff.md     本文件
├── pyproject.toml      pytest 配置（pythonpath、10 秒超时）
└── requirements-dev.txt
```

## 四、硬约束

1. **agent 层不直接起子进程**。所有工具调用都走 `BatchRunner`；超时、取消、清理只有一份实现。
2. **不改 `agent_runtime/` 的语义**。确实要改，先改 `docs/runtime.md`，再跑全量测试和 `tools/mutate.py`。
3. **测试不联网**。模型一律用 `FakeModel`；真实模型的联调放在 `examples/`，不进测试。
4. **新行为必须有测试**。断言要能说出「这个测试防的是哪种错误实现」。
5. 环境：Python 3.14，`.venv/bin/python -m pytest`。单次读写控制在 100 行以内。
6. 提交信息用英文一句话，不加 AI 署名；只 `git add -- <具体文件>`。

## 五、清单（按优先级，做完一项勾一项）

### M1 真实模型适配器

- 改：`agent/model.py` 加一个实现 `complete(messages) -> ModelReply` 的类（本地 Ollama 或 OpenAI 兼容接口）。
- 验收：`examples/demo_real.py` 用真实模型跑通一次工具调用；测试仍只用 `FakeModel`。
- 注意：**解析失败要报错，不能静默当成「没有工具调用」**——那会让循环以为任务完成了。

### M2 事件落盘

- 改：`agent/trace.py` 加 SQLite 后端；表 `events(run_id, seq, kind, payload, at)`。
- 验收：跑到一半 `kill -9`，重启后能按 `run_id` 读出完整事件；测试用临时库。
- 注意：每写一条就 commit；`seq` 由 trace 自己分配，别依赖数据库自增（恢复时要能续上）。

### M3 工具结果结构化

- 改：`agent/loop.py` 的 `format_report`，给模型结构化结果（`task_id/state/cleanup/returncode/stdout 尾部`）。
- 验收：模型能区分「命令失败」和「清理未完成」；测试断言两种情况的输入不同。

### M4 会话与上下文压缩

- 改：新增 `agent/session.py`：消息历史 + 压缩策略（保留最近 N 步 + 早期摘要）。
- 验收：跑 50 步后上下文长度有上限；测试断言模型收到的消息条数不随步数无限增长。

### M5 Job / Step 检查点与恢复

- 改：新增 `agent/job.py`：步骤边界写检查点，启动时读检查点决定从哪一步继续。
- 验收：在每一个步骤边界 kill，重启后从该步继续；有副作用的步骤不重复执行（用文件计数验证）。
- 注意：这是整个项目最有价值的一项，也是「不虚报成功」的落点。

### M6 失败处理与重试

- 改：`agent/loop.py`：工具失败给模型看；Runtime 自身 bug（`RuntimeBug`）直接终止，不重试。
- 验收：Runtime bug 不会被当成工具失败吞掉；重试次数有上限。

### M7 可观测性

- 改：新增 `agent/cli.py`：`python -m agent.cli trace <run_id>` 打印时间线。
- 验收：一条命令能看出每一步的耗时、结局、清理情况。

### M8 权限与审批（可选，harness 核心）

- 改：工具注册时声明风险等级；危险工具执行前需要人工确认。
- 验收：未确认的危险工具不执行，且事件里留痕。

## 六、待用户决定

- 模型来源：本地 Ollama / 云端 API / 两者都要。
- 演示任务选什么（现在 demo 是「跑测试 → 写文件」）。
- 要不要 Web UI。
- 要不要公开这个仓库。

## 七、已知问题

- 一次性跑全量测试时卡住过一次，分文件跑正常（`test_process.py` 约 33 秒）。没定位，先记着。
- `pyproject.toml` 没有 `[build-system]`，装不了包，只能 `pythonpath` 跑。
- 事件只在内存里：agent 进程一死，进度全丢（M2 解决）。
- 只有 `CommandSpec` 落盘，协程工具不写库。
- 上下文不做压缩，长对话会一直变长（M4 解决）。
