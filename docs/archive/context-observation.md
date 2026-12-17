> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# ContextPacket 与请求观测

本文记录观测初版的基线和输入显式化。该版 Packet 保留原有输入内容、顺序及工具协议；
没有新增最近 N 轮、自动摘要、预算裁剪或动态视图调度。
最终离线回归：352 passed in 58.70s；原有两个离线演示通过。执行层与其语义文档未修改。
后续组合视图已增加 stable_prefix_v1 布局、前缀差异和 provider 缓存统计，见 [缓存编译](context-cache.md)。
下文的 preserve_all_v1 及用量数据保留为历史基线；最新工程验收见 [工程交接](handoff.md)。

## 每轮输入

`ContextPacket` 是请求期间的不可变快照，由消息、每条消息的来源、工具定义及真实执行状态组成。
`compile()` 返回新的消息对象，内容和顺序保持原样；它不替代持久化上下文图，也不创建私有分支 Session。

- 视图/分支引用对应当前 head。
- 显式初始证据记录节点 ID、版本、字符偏移、请求上限、实际长度、下一页位置及片段哈希。
- 自身过程对应原节点 ID 和节点内消息位置，包括任务、全部既有读取结果、失败结果和工具调用配对。
- 单会话记录消息位置；决策轮次记录 decision ID 和调用内位置。未提交决策的过程仍未实现跨进程恢复。
- 阶段只记录已有执行状态；不推断待办、事实或新的硬约束。任务正文中的约束完整保留。

Packet manifest 记录角色、来源、UTF-8 JSON 字节数及 SHA-256，不记录消息或工具定义正文。
`policy=preserve_all_v1`、`omitted=[]`，表示这一版没有裁剪。任务、工具结果和证据仍随每轮请求发送。

## 请求、用量与工具观测

`Agent.run`、`Agent.step` 和收敛模型调用都通过相同观测入口：

1. 调用模型前提交 `model_request`，包含唯一 request ID、逻辑步骤、Packet manifest 和请求体字节数。
2. 收到回复或捕获异常后提交匹配的 `model_response`，记录耗时、结局和 provider usage。
3. 传输重试产生新的 request ID，但保留相同逻辑步骤。库仍不隐式重试。
4. 进程被杀而没有 response 的请求显示 UNKNOWN，不能算成零费用或没有发生。

OpenAI 兼容适配器保留 provider 的 input/output/total、缓存输入和推理 token 计数（若返回）。
缺失、部分缺失或非法计数分别标记 unavailable / partial / invalid，不用字符数估算 token，
也不自行补算 provider 未返回的 total。非法 usage 不会丢弃合法模型回复；协议错误若带 usage 仍可计量。
并行请求的用量随回复返回，不使用共享的 last_usage 字段。

消息和工具定义的字节数使用明确的 UTF-8 JSON 编码；适配器还记录实际序列化请求体大小，
包含工具定义和请求参数。其他模型若不暴露请求体构造方法，该项为 null。
这两种字节口径有区别，均不是 token 数，也不是模型上下文上限。

`tool_request` 记录名字、参数哈希、任务 ID 及既有失败次数；决策可信工具也记录实际结局。
成功的显式读取产生 `context_read`，绑定执行/决策、工具任务 ID、来源、页位置及当时的内容哈希。
读取失败由工具结局反映；不会记录一次并未成功的证据读取。初始证据的装载记录在 Packet 来源中。
文件哈希只标识读取时版本；本轮尚未保存完整文件快照，也未实现旧验收自动失效。

新观测事件不保存提示正文、工具参数正文、响应正文、任意 provider 扩展字段或异常文本。
原有详细 trace 与上下文库仍保存模型回复和工具结果，不应把它们视为脱敏日志；常规指标使用 metadata 汇总。

## 查看指标

```bash
.venv/bin/python -m agent.cli trace views --db /path/to/trace.db
.venv/bin/python -m agent.cli trace views --db /path/to/trace.db --metrics
PYTHONPATH=. .venv/bin/python examples/demo_views_real.py
```

CLI 只读数据库。示例在新目录保存 trace、上下文、产物及 `metrics.json`，旧实验现场不覆盖。
汇总包含每项 token 的已知总和、已报告/不可用请求数、请求与工具重试、来源版本、输入大小及验收结果。
只有 provider 报告的计数进入 token 汇总；缺失值不会变成 0。费用和 token 估算暂时为 null。
历史 trace 没有新观测事件时，`observation_status=unavailable`，不能当作实际未调用模型。

相同完整消息重复发送的字节数按消息哈希统计；相同来源页面的重复读取单独统计。
两者不是同一件事。重复消息字节不等于可节省 token，汇总也不推断缓存优惠或费用。
`returned` 只说明模型正常返回；最终正确性来自独立验收事件，不能从模型声称完成推导。

## 首份测量基线（2026-11-27）

现场：`/tmp/steward-views-real-j2mz3fkd`，trace run `views`，报告为现场的 `metrics.json`。
沿用已有订单、账户、配送、途中提供税务的固定视图任务；模型自行取证并写入最终结果。

| 指标 | 实测 |
|---|---|
| 模型请求 | 11 次，全部返回；无重试、无缺失 response |
| Provider input / output / total tokens | 31,691 / 1,022 / 32,713，11 次均返回完整基础计数 |
| 缓存输入 / 推理 tokens | Provider 报告缓存输入为 0；推理计数未提供 |
| 模型请求耗时合计 | 38.86 秒；不是完整任务墙钟时间 |
| 每轮消息 JSON 字节数 | 首轮 1,635，末轮/最大 11,456，累计 79,731 |
| 之前发送过的相同完整消息 | 累计 61,463 字节 |
| 实际请求体字节数 | 累计 101,841，包含工具声明及请求参数 |
| 显式来源读取 | 6 次，重复相同页 0 次；另有每轮显式装载的订单初始证据 |
| 工具请求及结局 | 13 次，全部 SUCCEEDED；工具失败重试 0 次 |
| 独立验收 | 118.65 CNY，检查 SUCCEEDED / DONE / 0；报告记录产物哈希 |

旧现场 `/tmp/steward-views-real-a_cub6e6` 没有 provider usage，不能追补或据此宣称本轮成本下降。
这份基线说明来源未重复读取时，请求仍会反复发送已有消息；下一步应验证显式输入选择。
单次实验不证明性能优势，也不能把相同消息字节直接换算成可节省 token 或费用。
