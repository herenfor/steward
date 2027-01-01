# <img src="docs/assets/steward-mascot.svg" alt="" width="42" height="42" align="absmiddle" /> Steward

[English](README.md) | **简体中文**

> **All Context You Need; All Attention You Need.**
> 面向长程软件工程的**因果快照编码微内核**（Causal Snapshot Coding Microkernel）
> `v2.14.0` · `Apache-2.0` · `Python >= 3.12（零第三方依赖）` · `Rust Bonsai + SQLite` · `ACP v1`

**Steward** 将模型可见的工具面永久固定为 **6 个纯文本工具**（`read`、`edit`、`write`、`glob`、`grep`、`bash`），不向提示词堆叠子代理派单、轮询或数十个动态编排工具。快照隔离、Byte-0 前缀缓存钉死、`8 KiB` 无损日志落盘（`spill`）、因果世界线分裂合并（`Split-Fold`）、双水位上下文折叠、零先验盲审、投机竞速（`race`）与三树安全回滚，全部由底层 **Rust 静态内核 + Python 标准库调度层** 确定性接管。

---

## 核心设计速览

| 维度 | 微内核机制 |
| :--- | :--- |
| **固定 6 工具面与并发合批** | `read` / `edit` / `write` / `glob` / `grep` / `bash`；支持只读工具单轮并发（约 `3` 工具/步）、`outline=True` 符号大纲、重复读去重、跨文件原子补丁与零依赖多模态 `read`。 |
| **Bonsai 快照与三树安全 `undo`** | 每轮批次落盘内容寻址快照树（`1,638` 文件无盘 `grep` 仅 `25.5 ms`）；`steward undo` 按三树（`B, M, P`）仅逆转作者改动，不覆盖编辑器并发保存，并由外部写前意图屏障 `S = (T, E)` 阻断残缺回滚。 |
| **`8 KiB` 无损 Spill 输出预算** | `bash` 与路由工具在 `8 KiB`（`2K 头 + 6K 尾`）内严格预留 `[exit code: N]`，完整日志落盘 `spill/*.log` 供并发 `grep`/`read` 定向调阅；`Tools.bash_hint` 仅追加独立上下文提示，绝不篡改物理回执。 |
| **因果并行（`Split-Fold` & `race`）** | `STEWARD_SPLIT` 原地派生 Byte-0 同构世界线，经 Rust `merge_trees` 执行 K-路 Myers 行级合并（零 `<<<<<<<` 脏标记）；`steward race --recon -n 3` 共享无盘探路后并行竞速，仅发布首个通过 `--check` 的增量。 |
| **双水位迟滞折叠（`180K / 250K`）** | 在 `[180K, 250K)` 自然边界折叠为四段式因果回执（`:handoff` 交接 + Bonsai 增量 + 去重命令收据 + SHA-256 `CLAIM`），全程保持 `append_only_rate = 1.0`。 |
| **零先验无盘盲审（`--review`）** | 收敛后派生零作者历史、`workspace=None` 的只读分支审计 `tree_diff` 与验证证据包，命中 `NEEDS_FIX` 自动分叉返修。 |
| **外置知识挂载、Pack 与 Skill** | 只读挂载 `--read-dir`、无盘查册 `STEWARD_PROBE`、声明式领域包 `--pack`、只读技能包 `steward skill` 与主干限定外写 `--write-dir`，零新增模型工具且不污染快照库。 |
| **Byte-0 外围扩展（MCP / ACP）** | `stdio` 与 Streamable HTTP MCP + OAuth 2.1 金库固定折叠为 `mcp_list` / `mcp_call`；进程内 `RoutedTools(..., split_writes=True)` 提供固定读写分离元工具；内置零网络阻塞 `steward acp` v1 服务。 |

---

## 30 秒安装（Linux / macOS / WSL2）

需要 **Python 3.12+** 与 **Bash**，无需检出源码、无需 Rust 工具链、零 PyPI 运行时依赖（[预构建发行版](https://github.com/herenfor/steward/releases)支持 Linux `x86_64`/`aarch64` 与 macOS `arm64`/`x86_64`；**Windows 用户请在 WSL2 内安装运行 Linux 版**）：

```bash
# 方式 1：一键校验安装（自动匹配平台并按 SHA256SUMS 验签，默认装入 ~/.local/bin）
curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh

# 方式 2：离线归档包（可选 --prefix DIR 或 --skill antigravity|claude|codex|all）
tar -xzf steward-*.tar.gz && ./steward-*/install.sh

# 方式 3：离线 Python Wheel（虚拟环境内）
python -m pip install --no-index --no-deps ./steward-*.whl

# 离线自检（校验 POSIX 能力、Python、Bash 与静态内核桥，不打印任何密钥）
steward doctor --output json
```

*(若直接从源码仓库运行，请先执行 `cargo build --release -p steward-kernel-bridge`，并用 `./bin/steward` 替代 `steward`；跨系统共享目录时可通过 `STEWARD_KERNEL_BIN` 指定对应平台桥接程序。)*

---

## 快速上手

### 1. 配置模型池与一键接入上层 Harness

原生支持 OpenAI `chat` / `responses`、Anthropic `messages`（`/v1/messages`）与 Google `gemini`（`:streamGenerateContent`）四大协议：

```bash
# 交互式一键向导：自动发现本地网关（如 Magpie）/ Sign in with ChatGPT 官方授权，并接入 Claude Code、Codex、DSH、Antigravity
steward connect

# 或显式通过命令行配置（支持 --api chat|responses|anthropic|gemini 及对应域名自动推断）
steward config --profile work \
  --base-url https://api.openai.com/v1 \
  --api-key "$STEWARD_API_KEY" \
  --set-default

# 打开纯标准库方向键 TUI：自动探测上游模型与原生协议标签（[responses] / [anthropic] / [gemini]）并勾选白名单
steward config --profile work --discover
steward config --show
```

### 2. 常用工作流

```bash
# 单任务执行 + 硬验证门禁 + 零先验盲审
steward run --cwd /path/to/repo --check "pytest -q" --review "修复分页越界并补充回归测试"

# 跨模块重构：开启因果世界线分裂（主干先落盘公共接口，再并行合流子模块）
steward run --cwd /path/to/repo --split --max-worldlines 4 --check "pytest -q" "同步扩展核心协议、CLI 与测试"

# 疑难问题攻坚：先共享无盘探路，再开 3 路隔离候选并行竞速
steward race --cwd /path/to/repo --recon -n 3 --check "cargo test --workspace" "消除通道关闭偶发死锁"

# 挂载领域包（--pack）、只读技能包（steward skill）或外部 MCP 服务（steward mcp）
steward run --cwd /path/to/repo --pack /opt/packs/sta-tcl "更新时序约束并通过校验"
steward skill list --cwd /repo --discover-external --output json   # steward.skills.v1
steward skill add docs /opt/skills/docs && steward run --cwd /repo --skill docs "核对示例"  # 或 --no-skills
steward mcp add docs --url https://mcp.example.com/mcp && steward mcp login docs --no-browser
steward run --cwd /path/to/repo --mcp docs "核对远端 Schema 并更新客户端"

# 状态巡检 / 快照差异 / 三树安全回滚 / 孤儿进程收割 / 离线 HTML 轨迹
steward status --cwd /path/to/repo
steward diff   --cwd /path/to/repo
steward undo   --cwd /path/to/repo
steward reap   --session <id> --output json                        # steward.reap.v1
steward trace  --cwd /path/to/repo --html /tmp/steward-trace.html
```

### 3. 接入编辑器与 ACP 宿主（`steward acp`）

在 **Zed**、**Steward Desk**、**`ds-bot`** 等支持 Agent Client Protocol v1 的宿主中配置 stdio 命令：

```json
{ "name": "Steward", "command": "steward", "args": ["acp"] }
```

- **动态热插拔与双向协商**：`_steward/reconfigure` 可在主干安全点热更新挂载、技能、MCP 与折叠窗口（推送 `steward_capabilities_update`），不改动 Byte-0 前缀；Desk 宿主可协商 `ask_host`（反向 `_steward/ask_host`）与 `steward_milestone`（`steward.milestone.v1`）。
- **进程围栏与硬抢占**：崩溃后可用 `steward reap`（`steward.reap.v1`）清剿残留进程组；活跃 ACP 会话支持带内 `_steward/reap` 即刻终止子进程并可选回滚。
- **远端 `ssh -T`、共享 NFS 与本地因果头**：SSH 接入需禁用伪终端（`ssh -T`）并保持 `stdout` 纯净；共享网络盘环境可将 `STEWARD_STORE_DIR` 指向节点本地盘以启用 `WAL` 并发；本地回环代理自动附带 `X-Steward-Session` 等亲和路由头（外网默认关闭，显式设 `STEWARD_CAUSAL_HEADERS=1` 开启）。

### 4. 作为上层 Harness 的执行内核（`steward connect` / `steward mcp-serve`）

只需一条 `steward connect` 即可将 Steward 以原生 Plugin / 40 分钟长超时 stdio MCP + 快捷指令形态挂载进 **Antigravity (`agy`)**、**Claude Code (`cc`)**、**Codex (`codex`)** 与 **DeepSeek Harness (`dsh`)**：平时由主 Agent 负责对话与小改，遇到跨模块重构（`steward_run` / `/steward`）、疑难 Bug 竞速（`steward_race` / `/steward-race`）或提交前零历史盲审（`steward_review` / `/steward-review`）时一键下沉给 Steward 隔离执行，不撑爆主会话上下文。详见 **[多宿主接入与推荐使用指南](docs/harness-integration.zh.md)**。

---

## 实测表现摘要

- **极小静态足迹**：strip 后静态 `musl` 桥仅 **`3.25 MB`** + Python 标准库层 **`~580 KB`**（`0` 第三方依赖）；空载 `steward acp` 物理内存 **`20.5 MB`**，`10` 并发会话合计 **`35.3 MB`**（摊薄 `3.53 MB`/会话）；`1,638` 文件快照建库 `16.9 ms`、无盘 `grep` **`25.5 ms`**。

| 实证维度（均保留完整成败样本） | 核心结果 | 详细报告 |
| :--- | :--- | :--- |
| **内核 `OverlayFS` 与 `O(1)` 流式大日志（`v2.14.0`）** | `100k` 文件 `cat` **`0.62s`**（较公开 `LayerFS` `23.8s` 快 **`38.4×`**），`MultiLib-C` `C1a`/`C8` ABI 安全 **`5/5`**（对比 `.lww` `0/5`）；`60k` 文件 `node_modules` `K=4` 派生 **`0.74 ms`**（快 **`1,654×`**）；`120 MiB` 大日志深翻页快 **`2,362×`**（`4.7 ms`，峰值堆 `< 0.45 MB`）；`10` 会话 `40` 分支总物理内存仅 **`229 MB` PSS**。 | [OverlayFS 与大日志专题](docs/overlayfs-and-logstream-study.zh.md) |
| **同模型自举 vs 单流 Shell Agent** | 同一 Responses 模型下，3 次自举（含 3 次盲审 + 2 次返修，21 文件）总等效计费 **`1,441K`**，低于单次无盲审 `Codex CLI` 实现（`1,547K`），单轮合批达 `3.0+` 工具/请求。 | [基准账单](docs/benchmarks.md) |
| **开源 Python PR 纯基座盲测（Issue #5）** | `@Gu995` 同模型盲测 `pallets/click` 与 `Textualize/rich` 真实 PR：耗时 **`-30.5%`**、总输入 **`-51.9%`**、计费 **`-38.5%`**；`rich` 延迟导入达标 **`9/9`**（对照组 `600s` 超时仅 `2/9`）。 | [工具输出与跨底座专题](docs/tool-output-and-harness-study.zh.md) |
| **`8 KiB` + Spill vs `~50 KB` 线缆压测** | 本机 `732` 次 Spill 中 **`91.9%` 无需回查**，中段报错 `20/20`（`100%`）经 `read`/`grep` 闭环；第三方线缆解包证实 `50 KB` 预算在 `55.9 KB` 中段故障上**省 `0` 步**，却令定位上下文膨胀 **`3.39×`**、峰值膨胀 **`1.96×`**。 | [工具输出与跨底座专题](docs/tool-output-and-harness-study.zh.md) |
| **工业 EDA 与千步级长程重构（Issue #2）** | 65nm CMOS 全流程 `6/6` 签核（`450.3s` vs 自由 Shell `1,200.8s` 超时，吞吐降 **`85.9%`**）；CentOS 7.7 千步重构 `50` 文件（`1,064` 步，缓存命中 **`97.45%`**，`0` 崩溃）。 | [基准账单](docs/benchmarks.md) |
| **`15.4B` 跨底座生态与 v2.8 系统实证** | Steward 单工具输入重放仅 **`41.1K`**（单工具循环底座 `147K–257K`）；公开仓 `28` 条盲审阳性精确率 **`28/28`**；Rust `diff_batch` 加速 **`18.3×`**。 | [v2.8.0 实证研究](docs/empirical-study-v2.8.zh.md) · [3051c4d 评测](docs/benchmark-cross-harness-3051c4d.md) |

---

## 目录结构与离线测试

```text
crates/
  steward-kernel/         纯语义内核：因果模型、忽略规则、Myers K-路行级 Diff/Merge、SHA-256
  steward-kernel-sqlite/  存储引擎：Bonsai 关键帧/增量树、merge_trees 拓扑修复、Zlib Blob、SQLite 账本
  steward-kernel-bridge/  常驻 JSONL 管道桥接进程
steward/                  零第三方依赖 Python >= 3.12 微内核（tools / llm / loop / worldline / packs / mcp / auth / workflows / cli / acp）
agent_runtime/            确定性进程组隔离、SIGTERM -> SIGKILL 清理契约与并发屏障
```

```bash
cargo test
.venv/bin/python -m pytest -W error -q
```

---

## 文档导航

- **上手与机器契约**：[多宿主接入与推荐使用指南（`docs/harness-integration.zh.md`）](docs/harness-integration.zh.md) · [交互式离线操作手册（`docs/manual.html`）](docs/manual.html) · [Agent 零漂移机器契约（`llms.txt`）](llms.txt) · [完整文档索引（`docs/README.md`）](docs/README.md)
- **实证研究专题**：[v2.14.0 内核 OverlayFS、流式大日志与跨文件系统专题](docs/overlayfs-and-logstream-study.zh.md)（[EN](docs/overlayfs-and-logstream-study.md)） · [v2.9.0 工具输出预算、Spill 检索与跨底座专题](docs/tool-output-and-harness-study.zh.md)（[EN](docs/tool-output-and-harness-study.md)） · [v2.8.0 系统实证研究](docs/empirical-study-v2.8.zh.md)（[EN](docs/empirical-study-v2.8.md)） · [基准汇总](docs/benchmarks.md) · [跨底座 9 组受控评测](docs/benchmark-cross-harness-3051c4d.md)
- **架构与协议规范**：[开发手记](docs/engineering-notes.md) · [ACP v1 协议契约](docs/acp-contract.md)（[宿主集成](docs/acp-integration.md)） · [MCP 与 OAuth 2.1 契约](docs/mcp-and-auth-contract.md) · [Domain Pack 契约](docs/domain-pack-contract.md) · [Rust 内核契约](docs/rust-kernel-contract.md) · [执行层语义](docs/runtime.md)

## 许可证

Copyright 2026 herenfor. 基于 [Apache License 2.0](LICENSE) 开源发布。
