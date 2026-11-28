> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# 以 context 为中心组织协作

本文记录共同基线上的分支、决策和接续流程。它是可用的协作方式之一。
新的 [上下文组合核心](context-core.md) 支持跨根来源、运行中接入和局部组合，不要求先完成此流程。

## 已确定的设计

持久存在的是上下文与工作产物；模型和执行器按需推进不同上下文。
同一基线可以分叉出调查、实现或验证任务。每个分支保存自己的过程和产物，
收敛时由一个 agent 查看相关原始上下文、代码差异和验证结果，决定继续、
再分叉或向人提问。分支之间没有互相说服的循环，也不自动投票选结论。

完整查看权通过可回读的原始记录实现；无需一次把所有分支历史塞进模型窗口。
未采纳的方向仍保留。决策及来源引用落盘；不再另存整包审阅上下文快照。

2026-11-27 按用户要求先做减法：撤回旧框架的自动继承、私有会话副本、N 轮加摘要、
全量历史读取和收敛摘要改写。后续在原始引用之上增加显式视图组合，仍不引入摘要或自动压缩策略。

## 第一版实际范围

- `ContextStore`：SQLite 不可变消息节点，分支引用共同祖先，只追加新增消息。
- `ContextWorkbench`：多个轻量分支共享一个 `Agent`、模型和 `BatchRunner`；有并行上限。
- `step(context_id)`：每次只推进一轮模型判断及其工具批次，返回新节点、分支状态及累计步数。
  调用者决定哪个分支先走；执行实例不持有续跑所需的私有状态。
- 分支工作目录从同一基线复制，分别执行实现和测试；工具调用 ID 带分支命名空间。
- 分支直接读写上下文图，不创建 Session 副本；请求模型时只装载当前分支自己的消息和基线引用。
- 分支原始消息逐条提交，执行请求在工具运行前留存；没有自动截断、摘要或祖先历史拼接。
- 分支复用已有 `read_context` 入口显式读取祖先；收敛方还可读文件和 diff，均经过 BatchRunner。
- `read_context` 只返回指定节点自己的消息、parent / sources 引用及分页信息，不自动展开整条历史。
- 一次收敛只提交一个决策；同一基线及来源快照的重复请求直接读取已提交结果。
- 决策允许 `continue / fork / ask_user`；记录理由、问题及任务，保留原始分支引用，不生成新 context 摘要。
  `fork` 必须带后续任务，任务可以包含实现；`ask_user` 必须带问题。
- 收敛用 `submit_decision` 显式提交，亦接受严格的纯 JSON 决策；协议错误回填给同一个模型上下文修正。
  原始证据不清空，分支不重跑，合法决策才落盘；修正次数及模型总轮数均有限制。
- 支持任意数量来源，已验证 3 / 4 / 7 个分支真正并发及嵌套收敛；并行上限只是资源预算。
- `continue_from` 为已提交的 continue 决策准备整合目录，并让该节点直接进入原有 step 入口。
  接续保留原始来源，通过显式文件采纳、冲突处理和联合测试继续工作，不生成交接摘要。

`COMPLETE` 只表示分支模型停止，不能证明实现成功。收敛方需要检查原始工具结局和验证依据。
进入工具阶段后的失败或取消记 UNKNOWN 并抛出原异常；未知结局只能转人工核对。
明确捕获到模型传输失败且尚未追加工具意图时，保留 READY 并抛出 ModelTransportError，供调用者显式重试。
进程直接被杀后，分支可能仍为 RUNNING：只有执行游标为 READY 的完整步骤边界允许续跑。
ACTIVE 表示本轮正在执行或曾被中断，不能自动重放，也不能自动视为完成。

## 离线演示

2026-11-27：多分支接续整合实现后全量测试 `302 passed in 58.39s`；下面的离线演示已运行通过。

```bash
PYTHONPATH=. .venv/bin/python examples/demo_context.py
```

两条分支各自写入并验证一个模块，然后由一个 FakeModel 收敛角色读取两边上下文与 diff，
决定继续整合。所有模型响应均录制，工具命令真实执行；示例目录在结束时清理。
自动化测试另用跨进程文件握手证明两个实现命令确实并行，串行执行会超时。
单步测试覆盖分支交替推进、换执行实例和重开数据库、预算不重置、重复领取及两种真实 SIGKILL 边界。
收敛测试覆盖格式与字段错误反馈、保留证据、补交不重跑实现、预算耗尽不提交、重复提交复用，
以及 RuntimeBug / 取消 / 传输 / 存储错误原样传播。
接续测试覆盖 N 方并发、跨实例/数据库续跑、嵌套来源回读、文件冲突、哈希保护、目录准备失败回滚，
以及四部分局部检查通过、联合失败、修复后四项联合测试通过。

## 小型真实模型实验（2026-11-27）

```bash
PYTHONPATH=. .venv/bin/python examples/demo_context_steps_real.py
```

使用现有 neartoken / `deepseek-flash` 和环境变量 `NEARTOKEN_API_KEY`。
只暴露两个固定实现及验证命令，模型文本不作为代码执行；每轮关闭库并创建新的执行实例。
实验目录启动时打印，原始节点、产物与 SQLite trace 均保留；测试套件仍不联网。

- 首次在两边工具检查完成后遇到模型接口超时；未完成的分支标 UNKNOWN，没有自动重放。
- 独立复验中，两条分支各推进三轮并停止，各实现只执行一次，检查返回码分别为 0 和 1。
  工作目录仍分离，基线未改；这验证了真实模型下的单步切换与执行实例替换。
- 收敛阶段及一次只读复查均未提交决策。复查 trace 显示模型回读了基线、分支节点、diff 和源码，
  识别出保留下划线的实现违反契约，但返回了解释文字加 Markdown JSON 代码块，未遵守纯 JSON 协议。
  严格解析如实拒收；没有悄悄提取代码块或把错误响应记成完成。

第二次实验现场为 `/tmp/steward-step-real-c8ig1mp2`，其中 `trace.db` 的 `review-only` run
保留了格式错误的原始收敛回复。首次超时现场为 `/tmp/steward-step-real-ukg6bet2`。
以上是改动前的失败记录，促成了下面的错误反馈机制；没有通过提取代码块来放宽校验。

本轮改动后的完整实验已通过，现场为 `/tmp/steward-step-real-2ao0fvh1`：
两条真实模型分支各推进三轮，执行实例逐轮更换；两个检查分别返回 0 和 1，各实现执行一次。
收敛角色读取证据和产物后调用 `submit_decision`，选择符合契约的 normalize 分支，决策及来源引用成功提交。

另运行故障注入实验，明确区分脚本部分与真实模型修正：

```bash
PYTHONPATH=. .venv/bin/python examples/demo_decision_repair_real.py
```

脚本生成两份真实文件及验证结果，并重放一次「解释文字 + Markdown JSON」的无效回复。
框架拒收并反馈具体错误；随后由真实 DS 模型读取这条反馈，修正后通过 `submit_decision` 提交。
现场为 `/tmp/steward-repair-real-u6vywern`：1 次真实修正调用、1 次错误反馈、1 条持久化决策，
分支 head 未变化，两个实现没有重跑，重复收敛直接复用已提交结果。
这些实验验证了小型闭环与错误反馈机制，不构成协作质量、耗时或成本优势的统计证据。

### 四分支实现、收敛接续与联合修复

```bash
PYTHONPATH=. .venv/bin/python examples/demo_integration_real.py
# 接续已保存的实验：
PYTHONPATH=. .venv/bin/python examples/demo_integration_real.py --resume /path/to/evidence
```

四个 DS 分支实际生成 parser.py、totals.py、render.py 和 test_pipeline.py，分别做局部检查。
计算分支按任务探索 value-key 替代接口，与已确认的 amount-key 契约存在有意保留的差异；
验证分支在隔离目录只能检查语法，不能把局部检查通过当作联合功能通过。
收敛者读取原始来源，提交 continue，接续 context 再查阅来源节点、源码和验证结果，并显式采纳四个文件。
模型生成源码和修正内容；宿主未预先给出最终整合补丁。

最终现场：`/tmp/steward-integration-real-cechc1g_`，trace run 为 four-way。
4 个分支均 COMPLETE，原始模块各写入一次；接续用 14 步完成查证、采纳、联合失败、定位、修正和复验。
DS 生成了 16 项测试：首次联合运行失败，4 个错误为 KeyError: 'value'；修正 totals.py 后 16 项全过。
独立哈希核对确认 parser.py、render.py、test_pipeline.py 与原始来源完全一致，只有 totals.py 被修改。
checks.jsonl 保留先失败、后通过的两次结果；共同基线为空且未修改，四个原始分支 head 保持不变。

过程遇到模型接口超时：一个早期现场 `/tmp/steward-integration-real-0fonhvdp` 保留旧 UNKNOWN 结局，未重放。
区分模型传输边界后，正式现场在一个分支模型请求失败时显式重试过一次；收敛请求也超时过，
从保留现场只读重新收敛，没有重新生成四个分支。接续第 10 轮请求失败时再次在 READY 边界显式重试，
未重做已提交工具。库仍抛出传输错误，不自行隐藏重试；实验封装最多重试两次。

离线另以跨进程握手验证 3 / 4 / 7 路真正同时执行，以及二次分叉、收敛后仍能回读第一轮原始来源。
这些检查验证结构不依赖两分支，也验证了接口冲突的整合闭环；仍未测量并行收益或决策质量分布。

## API 入口

```python
from agent.context import ContextStore
from agent.collaboration import ContextWorkbench

with ContextStore("contexts.db") as store:
    # baseline 是调用者准备并保持不变的目录快照。
    base = store.create([{"role": "user", "content": "目标、约束及已确认的事实"}], baseline)
    assignments = ["实现解析器", "实现计算器", "实现渲染器", "编写联合测试"]
    branches = [store.fork(base, task, branches_directory / str(i)) for i, task in enumerate(assignments)]
    # executor 为现有 Agent，不能同时绑定单会话 Job。
    workbench = ContextWorkbench(store, executor, max_parallel=4)
    await workbench.implement(branches)
    outcome = await workbench.decide(base, branches)
```

默认沿用共享模型；也可为 `decide` 传一个不同配置的模型。
OpenAI 兼容适配器在收敛阶段创建轻量工具配置视图，不修改并行执行器的工具声明。

### 收敛协议错误与修正

```python
outcome = await workbench.decide(base, branches, max_steps=10, max_repairs=2)
```

模型可调用 `submit_decision(action, reason, question, tasks)`，必须单独提交，不能与读取混为一批。
提交验证仍通过 BatchRunner 的可信 TaskSpec 执行，验证通过后才写入决策及来源。
纯 JSON 文本仍可提交，但额外说明、Markdown 围栏、重复 JSON 字段、非法字段和动作都会被拒收。

拒收后保留当前调用内已读的证据与原始回复，并回填 `decision_protocol_error`、具体原因、
`decision_submitted=false` 和是否还可修正。合法的工具信封按调用 ID 回填 tool 消息；
损坏的信封或适配器解析错误用普通反馈消息呈现，避免把非法工具协议再次发给模型。
读取工具参数或权限错误继续作为工具 FAILED 结果回填。模型可以继续查证，但框架不自动重读或重跑实现。

`max_repairs=2` 允许初次拒收后最多两次补交，第三次拒收抛 `DecisionRepairLimitExceeded`；
`max_repairs=0` 禁用修正机会。`max_steps` 限制全部模型轮次，含读取和修正，耗尽则报 decision budget。
两个上限耗尽都不提交决策，不改分支 head，也不会生成一个虚假的成功结局。
这与工具执行的 `max_retries` 是不同的预算。

UNKNOWN 分支仍要求 `ask_user`，错误的继续决定会被反馈纠正，不能借补交绕过。
只处理预期的 ModelResponseError；RuntimeBug、异常组、取消、HTTP 故障和存储错误仍向上传播，
不会要求模型修复执行层或数据库。trace 记录原始回复及调用参数、具体反馈和最终决策，不存整包审阅快照。

### 手动交替推进

```python
heads = [store.branch(branch).head_id for branch in branches]
for index, head in enumerate(heads):
    result = await workbench.step(head)  # 每个 context 各走一轮，顺序由调用者选择。
    heads[index] = result.context_id
# RUNNING 表示还有后续步骤；下一轮使用刚返回的新节点。
# 也可 asyncio.gather(...) 同时推进多个不同分支，仍遵守 max_parallel。
```

当前入口接受分支、已绑定接续或组合视图的最新 head；未绑定的节点和旧 head 不能直接执行。
`RUNNING / COMPLETE / INCOMPLETE` 分别表示可继续、模型停止、预算耗尽。
`ContextStepResult.done` 只在 COMPLETE 时为真；返回的 report 是本轮工具结果，不另存消息副本。
`implement()` 保留为批量便利入口，内部反复调用 step，单轮结束即释放并行名额。
`Agent.run()` 仅负责单会话；底层单步入口是 `Agent.step(store, context_id)`。

`context_execution` 只保存执行游标、失败计数、预算和 phase，不复制消息历史。
任务只在第一轮写入一次。首次推进时固定步数和重试预算；换 Agent、模型、runner 或重新打开数据库
不会重置预算。调用方仍需提供同一套工具语义；不支持通过换执行实例续跑一份旧 Job。

领取步骤先持久化 ACTIVE；工具请求在执行前提交，工具结果、失败计数及 READY 游标原子提交。
READY 边界可换执行实例续跑，副作用不会再次执行。同一 head 的并发或过期请求抛出
`ContextNotReady`，不会触发另一轮模型或工具执行。这里的互斥不是多 worker 租约。
工具执行阶段的异常或取消标 UNKNOWN 并原样抛出；SIGKILL 遗留的 ACTIVE 无法自行证明安全，
核对后可显式 `store.finish(branch_id, "UNKNOWN")`，交由收敛入口向人提问。
旧版 RUNNING 分支没有执行游标，也不会被当作 READY 自动迁移或重放。

ModelTransportError 在 model.complete 尚未交回回复时可释放当前步骤为 READY，前提是 head 仍与
领取步骤时一致（即没有追加工具意图）。库不自动重试；调用者需读取最新 head 后显式再 step。
步骤编号、任务消息和失败预算不重置。来自工具阶段的同类型错误也不能走这条恢复路径。
实验的显式重试封装在 examples/explicit_model_retry.py；收敛传输失败可有限次重新做只读收敛，
已完成实现不会再跑；未提交的收敛读记录可能重读。

### 从收敛节点接续整合

```python
if outcome.action == "continue":
    head = workbench.continue_from(outcome.context_id, "整合原始来源并运行联合测试", joined_workspace)
    while True:
        result = await workbench.step(head)
        if result.state != "RUNNING":
            break
        head = result.context_id
```

首次返回值就是决策节点本身，不复制决策或分支消息。工作目录从共同基线复制，所有文件采纳均需显式调用。
同一决策只绑定一个轻量执行游标；重复准备相同任务/目录返回最新 head，不重置预算，不重新复制目录。
改变绑定参数会拒绝。ask_user / fork 不能借此跳过人工决定或新的分支工作。
内部复用已有执行游标和预算表，并以 context_continuations 记录唯一绑定，不创建新的 Agent 或 Session。

接续的系统引用带 source_context_ids；read_context 显式读取决策和原始来源，read_file / workspace_diff
可用 context_id 选择图内来源目录，也兼容原 branch_id 参数，两种选择器必须且只能给一种。
read_file(branch_id='current', path=...) 读取整合目录并返回 sha256；分页读取的哈希仍对应整个文件。
嵌套收敛沿 parent/sources 仍可读取更早来源的文件，不依赖中间人重写摘要。

adopt_file(context_id, path) 采纳一个来源文件，结果记录来源 ID 和内容哈希。若目标已等于来源则不重复写；
若目标已经偏离共同基线则报冲突，不能由到达顺序决定覆盖谁。write_file(path, content, expected_sha256)
用于显式修改或解决冲突：哈希必须匹配当前文件；新文件要求 null。工具只操作范围内相对路径，
拒绝越界、符号链接及无关来源。采纳、修改、查证和联合测试都通过 BatchRunner。
目前采纳按完整文件进行，删除、重命名和文本块合并由调用者提供的可信工具处理。

`outcome.context_id` 是带来源引用的决策节点，不是改写后的上下文文本。
人工答复或下一轮证据用 `store.advance(outcome.context_id, messages)` 形成新版本。
整合后的文件基线可通过 `workspace=` 显式指定，再从该版本分叉。
旧上下文与未采纳分支保持可达。

## 明确尚未实现的部分

- 已支持显式接续、文件采纳及联合验证；不自动合并所有变更，不自动派发下一轮分支。
- `fork` 的上下文引用只存一份；文件目录目前使用 copytree，尚未接入 Git worktree 或写时复制。
  复制跳过 `.git / .venv / __pycache__ / .pytest_cache`，工具复用现有 Python 环境。
- 基线由调用者保持不变，工作目录分开不等于权限沙箱；可信工具仍可访问绝对路径或符号链接目标。
- 本版是单进程调度；可从分支完整步骤边界恢复，不提供多 worker 租约、执行窗口自动恢复或未知结果核销。
  原单会话 Job 的安全边界恢复保留，但不与分支检查点混用。
- 协议修正保留当前 decide 调用的证据；未提交的收敛轮次暂不支持跨进程恢复。
  显式重新调用只会重新收敛，不重跑已停止的实现分支；已提交结果仍直接复用。
- 原始节点和旧数据库里的历史审阅快照保留，本轮不删除旧数据；新决策不再创建审阅快照副本。
- 旧决策中强制生成的 context 文本字段已退出协议，旧格式缓存不会被静默转换。
- 单会话 Session 仅用于原始消息和 Job 检查点；旧摘要恢复必须显式迁移。分支不使用此路径。

当前已有单步推进及显式组合核心；自动选择证据与调度仍需后续设计和实验。
接口调用仍需传入当前请求所需的消息，本轮不声称消除了 API 层的 token 重传或共享了模型内部状态。
