> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 2：任务隔离与确定性热交接

按 [Stage 2 规格](stage-2-warm-capsule.md) 实施；没有修改 `agent_runtime/` 或 `docs/runtime.md`，
没有新增执行循环、旁路表、LLM 交接摘要、ProbeFrame 或 Stage 4 调度机制。

## 多任务需求版本

Dialogue 的 continue/recompose 只替代同一线程中最近一次真正作用于同名任务的修订，
查找会跨过其他任务及 wait。只有 recompose 同时替代旧任务根；wait 不写替代边。

凭证采集仅纳入当前任务实际应用且在其图内可达的修订，候选或已接入的其他任务历史不会自动成为本任务要求。
同一任务的交接游标通过已有 context_handoffs 关联，不另建任务索引。
一条用户原话可以同时服务多个任务，因此 raw intent 上的替代边必须结合已有应用记录判断作用范围；
凭证状态统一通过 store.attestation_status 查询，不能仅用全局 SQL EXISTS(target) 推断失效。
首次 continue 虽无上一修订可替代，新增的有效任务需求若不在旧凭证中，仍返回 constraint_superseded，
防止缺少替代边时把更新前的检查冒充新要求验收。

ContinuationState 的 goals/constraints/progress/pending/verification 均接受 ContextSelection 或 FileSelection；
新增 negative，同样保存原始证据引用。文件必须在来源节点快照中，所有引用必须在源任务图内可达。
缺文件、越权、越界会在转移之前拒绝。旧交接配置缺少 negative 时按空字段比较，保持重复交接幂等。

## stable_prefix_v2

新组合视图保持四段顺序：固定规则、显式 inputs、初始胶囊、本视图原生轨迹。
ContextPacket 将胶囊来源标为 stage_capsule，策略标为 stable_prefix_v2。
胶囊包含原身份信息、workspace_tree_id、按路径排序的前 20 个文件的路径/大小/SHA256，
以及文件总数和截断标记；handoff/recompose 还包含状态引用和前驱各工具最新凭证状态。
超过 20 个文件仍可用既有 read_handoff 分页，非交接视图不声明该工具。

胶囊由 agent/capsule.py 在视图创建事务中确定性编译，保存到现有 context_views.capsule 列。
交接时先复制并捕获根文件树、写入交接记录，再冻结胶囊；任何一步失败均回滚，删除本次目标目录。
无需新增表。编译只使用初始文件树与创建时账本状态，不调用模型。
执行请求直接读取冻结字节，不重新读取活动 head、实时目录或变化后的替代边。
因此实施后文件变动、后续验收及用户修订不会改写本视图 Slot 0/1/2。
胶囊记录的是初始现场；实时读取仍使用 read_file(branch_id="current", ...)。

旧库新增可空 capsule 列，已有视图不回填、不改变其 v1 固定规则或消息布局；
新视图自动使用 v2。有意投影无快照旧根时 tree_id 为 None，不凭实时目录捏造历史文件清单。

## 同题实验入口

```bash
PYTHONPATH=. .venv/bin/python examples/demo_warm_handoff_real.py
```

与 demo_handoff_real 复用同一个实施驱动及完全相同的 handoff_problem 发票契约、四阶段和固定检查。
热交接启用 check_stage 的 verifier 标记和 required_verifiers。
每个视图 inputs 首项均为同一合同；随后显式选择已经完成的上游模块文件，最后放当前阶段说明。
不生成交接摘要；原预算和完整步骤边界恢复机制保持不变。

workflow.json 保存阶段步数、模型尝试、首次成功写入轮数、失败读取数、前缀诊断、provider 缓存和独立最终验收。
首次写入沿用旧示例口径：成功 write_module 调用；没有写入则为 null，不能把已有文件当作本阶段写入。
prefix_diagnostics 比较必须满足同一工具声明和模型配置：首个交接新增 read_handoff，
后续三个交接视图工具声明相同，可共享固定规则及合同两条消息。
缺失 provider usage 保持缺失，不估算缓存。

## 离线验收

全量 **478 passed in 64.18s**：原有 461 项与新增 17 项，均离线。
命令：`PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q -p no:cacheprovider --tb=short`。
受限沙箱的线程退出问题沿用 Stage 1 记录，完整测试经权限工具在正常执行环境运行。
仅同步两条存量 manifest 的 origin 名称断言，保留原消息、哈希、来源和工具协议验证。

tests/test_warm_capsule.py 覆盖 A/B 交错修订、共享原话与交接后的任务身份隔离、wait 不失效，
胶囊冻结/重开/最新凭证/截断分页、六类状态文件引用、旧库兼容及创建事务失败。
FakeModel 四阶段闭环共 8 步：每阶段首轮写入、次轮检查；零摸底读取，独立验收成功，
连续步骤 append_only，三个接手视图准确共享规则和合同前缀。

## 2026-11-27 真实 DS 对照

两组均使用现有 neartoken / deepseek-flash 配置、同题四阶段和固定独立检查，无模型传输重试。
热交接现场 `/tmp/steward-warm-handoff-real-log12i3j`；当前控制组 `/tmp/steward-handoff-real-3jdwvmy1`。
各自保存 contexts.db、trace.db、workflow.json；汇总记录 `/tmp/steward-stage2-comparison.json`。

| 指标 | 历史 v1 基线 | 当前控制组 | 热交接组 |
|---|---:|---:|---:|
| 总步骤 / 实际请求 | 20 / 23 | 16 / 16 | 10 / 10 |
| 各阶段步骤 | 历史记录见任务接续文档 | 3 / 4 / 5 / 4 | 2 / 4 / 2 / 2 |
| 三次交接后首次成功写入轮数 | 4 / 4 / 5 | 3 / 3 / 3 | 2 / 1 / null |
| write_module 调用数 | 历史记录见任务接续文档 | 4 | 5 |
| 失败读取 | 3 | 1 | 0 |
| 总耗时（秒） | 未在此比较 | 43.647 | 35.683 |
| provider input / cached | 未在此比较 | 57,183 / 40,192 | 38,873 / 20,224 |
| 非缓存输入 | 未在此比较 | 16,991 | 18,649 |
| 总缓存比例 / 后续请求比例 | 未在此比较 | 70.29% / 76.68% | 52.03% / 73.51% |
| 独立最终验收 | 通过 | SUCCEEDED / DONE / 0 | SUCCEEDED / DONE / 0 |

当前控制组仍使用旧 inputs 方式、未启用必选验证器，但内核已投射 v2 文件清单；
它不是重跑的 v1 控制组。历史 v1 数据来自此前实验，不做严格同期因果比较。
两组连续步骤前缀诊断分别为 12/6 次 append_only，没有视图内胶囊改写。

热交接组 pricing 首轮仍读取了合同与 parser，随后重复写 pricing 两次；
render 阶段同时写了 render 和 pipeline。末阶段根快照已存在 pipeline.py，因此该阶段未再写文件，
首次写入记为 null，不能解读成三次交接都已证明 1～2 轮完成首次写入。
末阶段一次读取与验证器同批调用被拒绝，模型收到反馈后单独运行检查通过；失败读取仍为 0。

这次热交接减少了请求和摸底读取，但预挂载增大了首次输入，非缓存输入反而略增。
缓存比例是兼容网关本次上报的 usage；这是短任务，不用于判断长任务 98% 目标。
两个单次样本及提前实现行为均限制了结论，尚不能证明稳定的速度或质量优势。
