# steward

一个**长跑 Agent 的执行骨架**：模型循环在上，可验证的工具执行层在下，中间用事件记录串起来。

目标不是再包一层 LangChain，而是回答一个问题：**Agent 调用的工具不管怎么结束（超时、被取消、留下后台进程、逃逸出进程组），报告给模型的必须是实话；现场要收拾干净，收拾不干净要如实说出来。**

## 两层

```
agent/            模型循环：回复 → 工具调用 → 执行 → 结果回填
agent_runtime/    工具执行层：进程组、超时、取消、清理、状态记录
```

- `agent/` 只做编排，**不自己起子进程**；所有工具调用都经过 `BatchRunner`。
- `agent_runtime/` 的语义（`state` / `cleanup` / `returncode`）原样带回给模型，agent 层不重新解释。

## 快速上手

```bash
python3 -m venv --without-pip .venv
python3 -m pip --python .venv/bin/python install -r requirements-dev.txt
.venv/bin/python -m pytest                    # 127 个测试
PYTHONPATH=. .venv/bin/python examples/demo.py  # 用 FakeModel 跑一遍循环，打印事件
```

## 目录

| 路径 | 内容 |
|---|---|
| `agent/model.py` | 模型接口 + `FakeModel`（录好的回复，测试用） |
| `agent/tools.py` | 工具注册表：工具名 + 参数 → `CommandSpec` |
| `agent/loop.py` | Agent 循环、最大步数、结果回填 |
| `agent/trace.py` | 事件记录（现在在内存里，下一步写 SQLite） |
| `agent_runtime/` | 执行层：状态机、子进程执行器、并发批量运行、SQLite 落盘 |
| `tests/` | 执行层验收测试 + agent 循环的端到端测试 |
| `tools/mutate.py` | 变异测试：改坏一处代码，看测试能不能抓住 |
| `docs/runtime.md` | 执行层的语义：三个字段、状态机、清理流程、已知局限 |
| [docs/handoff.md](docs/handoff.md) | 交接：现状、目录、下一步清单（接手先读） |

## 已知边界

- 事件记录只在内存里：**agent 进程被杀，进度全丢**。这是下一步要补的。
- 只有 `CommandSpec` 落盘，协程工具不写库。
- 单进程、单 worker：没有任务队列、重试、租约、预算。
- 上下文不做压缩，长对话会一直变长。

## 来源

`agent_runtime/` 与 `tests/` 的绝大部分来自另一个学习仓库（`personal-agent-runtime`），
在那里按站点一步步做出来并验收过：v0.1 的 117 个测试、48 个变异全部检出。
这里只保留执行层和它的验收测试，学习用的实验脚本、站点记录、设计过程都不带过来。
