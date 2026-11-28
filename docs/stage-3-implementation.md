> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 3：调用栈探针与分阶段缓存观测

实现沿用 `step()`、`advance()` 和 `BatchRunner`。范围与不变量见 [Stage 3 规格](stage-3-probe-frames.md)。

## 启用和推进

`compose` 和 `handoff` 显式传入 `probe_enabled=True` 后，父视图与探针子帧声明完全相同的工具 schema。默认关闭，旧视图保持原工具列表。
父帧单独调用 `spawn_probe(goal, tools=[], max_steps=6)` 进入单层子帧。子帧默认可以列出、接入和读取来源，并调用 `return_probe`。额外工具仅限父视图已选择的验证器。
越权写入、嵌套探针、混批调用或无效引用会收到工具错误，模型可以在预算内修正。

调用方保留组合根 ID 或父游标 ID，每步先用 `active_head` 解析当前栈顶，再交给现有工作台推进。

```python
await workbench.step(store.active_head(parent_context_id))
```

直接推进停在 `PROBING` 的旧父 head 会得到 `ContextNotReady`。探针读取父工作目录，普通视图仍各自使用独立目录。
`context_probes` 保存父游标、锚点、工具范围、调用 ID 和返回节点。旧库中工作目录唯一约束在迁移事务内移除，普通视图仍在绑定时校验目录归属。

压栈和弹栈在现有 `complete_step` 事务中完成。首个子帧请求复用父请求前缀，再追加与调用 ID 匹配的入口提示。
`return_probe` 接收最多 1,000 字符的结论和至少一条已接入证据的消息或快照文件引用。弹栈时父轨迹从锚点起只追加一条与 `spawn_probe` 匹配的结果。
子帧正文保存在上下文图中，返回节点的 `sources` 指向 `probe_head_id`，调用方可以沿该引用回读。
子帧步数计入父任务总预算。子帧耗尽时自动返回 `INCOMPLETE`，父游标按剩余预算恢复 `READY` 或结束。执行窗口中断沿用 `ACTIVE` / `UNKNOWN` 恢复边界，未知结局由调用方处理。

## 缓存观测

`ContextPacket` 记录四个阶段的请求标签。首次进入根视图为 `cold_init`，交接或重组首轮为 `recompose_boot`，调用栈边界分别为 `probe_enter` 和 `probe_return`，帧内连续推进为 `steady_step`。旧记录保留为 `legacy_unknown`。
`summarize()` 的 `regime_cache` 报告请求数、本地有效比较数、`append_only` 比例及服务端用量。优先比较同一执行的上轮请求，首轮可匹配工具声明及配置一致的跨执行最佳前缀。
服务端比例按成对有效输入 token 加权，缺失与无效数据分别计数。本地前缀连续性由请求内容决定，实际缓存命中以服务端上报为准。

## 验证

全量离线 **508 passed in 64.74s**，包括原有 478 项和新增 30 项。探针用例覆盖压栈与弹栈前缀、原文回读、权限和证据校验、预算、提交回滚、旧库、传输重试、实际 SIGKILL 和 FakeModel 双臂闭环。

```bash
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider --tb=short
```

真实实验使用现有 NearToken `deepseek-flash` 配置。双臂都声明探针工具，读取同一组 6 份来源（15,160 字节），在同一父视图依次实现 `settlement.py` 和 `summary.py`。两阶段分别检查，再运行独立最终验收。离线可通过 `model_factory` 注入 FakeModel。

```bash
PYTHONPATH=. .venv/bin/python examples/demo_probe_real.py
```

2026-11-27 复测，两组均通过独立验收（`SUCCEEDED / DONE / 0`），且均无工具失败或传输重试。

| 指标 | 平铺组 | 探针组 |
|---|---:|---:|
| 步数 / 请求数 | 5 / 5 | 9 / 9 |
| 来源读取次数 | 6 | 12 |
| 总耗时（秒） | 22.342 | 34.667 |
| 输入 / 缓存 / 非缓存 token | 34,577 / 26,624 / 7,953 | 55,061 / 39,680 / 15,381 |
| 总缓存比例 | 77.00% | 72.07% |
| `steady_step` 缓存比例 | 78.06%（4 次） | 72.28%（6 次） |
| 第二阶段父请求消息字节 | 26,682 / 28,621 | 29,236 / 30,962 |
| 第二阶段父请求输入 token | 8,379 / 8,839 | 9,219 / 9,655 |

探针进入、返回各一次，本地均为 `append_only`，服务端命中率分别为 **80.79% / 72.61%**。返回父帧首轮为 5,031 消息字节、2,468 输入 token，其中 1,792 已缓存。
子帧探索正文已折叠，返回结论符合长度限制并带回六个原文引用。模型随后在父帧把六份来源全部重读一遍，实际第二阶段请求体积和总非缓存输入均高于平铺组。短任务的两轮结果不足以判断长任务 `steady_step` 的 98% 目标。

初测也通过双臂独立验收。平铺组用 5 步、6 次请求，发生一次传输重试。探针组用 19 步、19 次请求，工具错误中 7 次将内置读工具列为额外验证器，2 次结论超长。进入与返回缓存率为 94.10% / 85.35%，父帧同样重读六份来源。复测前澄清了工具描述与示例指引，保留原有权限和证据校验。

原始汇总保存在 `/tmp/steward-probe-real-n6ntl9ku/comparison.json`（初测）和 `/tmp/steward-probe-real-yxk_wwtx/comparison.json`（复测）。每臂目录还包含 `workflow.json`、`contexts.db` 和 `trace.db`。

## Stage 3.1：按行内核公证剪报与消除父帧重读（2026-11-27 实测闭环）

拆查上述复测库发现：父模型之所以重读六份原文，是因为 `VIEW_INSTRUCTIONS` 要求核实原文，而 `return_probe` 原先仅返回裸节点 ID（随后测试字符 `offset/limit` 时又发现模型心算字符数及 28 字节 JSON 包装偏移会导致句中截断，触发模型主动补读）。

针对性补齐两项机制（离线回归增至 **510 passed**）：
1. **`return_probe` 支持 `start_line / end_line`（及干净正文 `offset / limit`）内核公证剪报**：由内核直接从不可变节点/文件快照截取完整行，附 `kernel_verified=true`、`kernel_excerpt` 与 `excerpt_sha256`。
2. **同帧窗口防重复膨胀**：当前活跃栈帧已包含完全相同片段时，重复读取直接返回 `already_in_current_frame=true`；文件修改或请求新范围仍正常返回全文。

最新真实 DS 双臂实测现场：`/tmp/steward-probe-real-__bfy46h/comparison.json`（双臂独立验收均 `SUCCEEDED / DONE / 0`）：

| 指标 | 平铺组 (`flat`) | 探针组 (`probe`，含按行公证剪报) |
|---|---:|---:|
| 来源读取次数 (`source_reads`) | 6 | **6（父帧重读降至 0 次）** |
| 子帧峰值消息字节 → 弹栈后父帧首轮字节 | — | **28,686 → 8,457（弹栈即削减 70.5%）** |
| 第二阶段父请求消息字节 | 27,792 / 29,957 | **11,191 / 12,650（窗口缩减 58%~60%）** |
| 第二阶段父请求输入 token | 8,764 / 9,290 | **4,296 / 4,662（减少 50%+，Step 9 缓存率 95.3%）** |
| 本地 `append_only` 比例（`probe_enter / probe_return / steady_step`） | — / — / 85.7% | **100% / 100% / 100%** |
| 输入 / 缓存 / 非缓存 token 总计 | 45,682 / 37,120 / 8,562 | 50,019 / 39,168 / 10,851 |

结论：开启与返回探针固定增加 2 次控制步（一次性约 2.3K 非缓存 token 开销），换取探针返回后**后续所有步骤活跃窗口减半以上且保持高前缀缓存命中**；后续步骤越长，探针折叠的净收益越大。
