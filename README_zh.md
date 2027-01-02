# <img src="docs/assets/steward-mascot.svg" alt="" width="40" height="40" align="absmiddle" /> Steward

[English](README.md) | **简体中文**

> **All Context You Need; All Attention You Need.**
> 面向长程编码、巨型日志排障与多模态迭代的**因果快照执行微内核**
> `v2.16.0` · `Apache-2.0` · `Python >= 3.12（零第三方依赖）` · `Rust Bonsai + SQLite` · `ACP v1`

**Steward** 向模型永久只暴露 **6 个纯文本工具**（`read`、`edit`、`write`、`glob`、`grep`、`bash`），把快照隔离、前缀缓存钉死（Byte-0）、大日志落盘分流、多模态图片滞回淘汰、并行世界线合并、零历史盲审与并发安全回滚全部下沉给 **静态 Rust 引擎 + Python 标准库调度层** 确定性处理。

---

## 1. 安装与快速上手

支持 **Linux `x86_64`/`aarch64`**、**macOS `arm64`/`x86_64`** 与 **WSL2**（仅需 Python 3.12+ 与 Bash，零 PyPI 依赖）：

```bash
# 一键验签安装（默认装入 ~/.local/bin；离线包与 Wheel 见 GitHub Releases）
curl -fsSL https://github.com/herenfor/steward/releases/latest/download/install.sh | sh
steward doctor --output json
```

*(源码运行请先执行 `cargo build --release -p steward-kernel-bridge`，再用 `./bin/steward` 调用。)*

### 方式 A：挂载进现有 Agent CLI（推荐）

一条命令将 Steward 作为隔离执行内核接入 **Claude Code**、**Codex**、**DSH** 与 **Antigravity**（详见 [多宿主接入指南](docs/harness-integration.zh.md)）：

```bash
steward connect
```

### 方式 B：独立命令行执行

原生直连 OpenAI `chat`/`responses`、Anthropic `messages` 与 Google `gemini` 四大协议：

```bash
# 1. 配置网关或官方模型池（或运行 steward config --profile work --discover 交互勾选）
steward config --profile work --base-url https://api.openai.com/v1 --api-key "$STEWARD_API_KEY" --set-default

# 2. 单任务执行 + 硬验证门禁 + 零先验盲审
steward run --cwd /path/to/repo --check "pytest -q" --review "修复分页越界并补充回归测试"

# 3. 重型跨模块重构（按需开启并行世界线）或疑难 Bug 多路竞速
steward run  --cwd /path/to/repo --split --check "cargo test" "同步重构协议层与存储层"
steward race --cwd /path/to/repo --recon -n 3 --check "cargo test" "消除通道关闭死锁"

# 4. 查看快照差异 / 不伤编辑器并发保存的三树安全回滚
steward diff --cwd /path/to/repo
steward undo --cwd /path/to/repo
```

### 方式 C：编辑器 ACP v1 服务

在 Zed 等支持 Agent Client Protocol v1 的宿主中配置：`{ "command": "steward", "args": ["acp"] }`（协议细节见 [ACP v1 契约](docs/acp-contract.md)）。

---

## 2. 核心设计要点

- **干净上下文与前缀缓存钉死**：固定 6 工具面（`mcp_list`/`mcp_call` 统一折叠外部扩展，Byte-0 零漂移）；超 `8 KiB` 输出无损落盘 `spill/*.log`；原生 `read(..., crop=...)` 与 `8 -> 4` 图片批量滞回淘汰抑制多模态膨胀；`180K / 250K` 双水位因果折叠自动滤除试错死胡同。
- **内核级 `OverlayFS` 与并发安全回滚**：每批次生成内容寻址 Bonsai 快照树（`1,638` 文件无盘 `grep` 仅 `25.5 ms`）；`steward undo` 基于三树比对仅逆转模型改动，不覆盖用户并发保存。
- **按需因果并发与零历史盲审**：面对重编译或大型多子系统任务，可按需开启 `--split` 世界线（经 Rust `merge_trees` 执行 K-路无冲突合并）或 `steward race` 多候选竞速；收敛后由 `--review` 派生零历史只读分支独立审计。
- **仓外知识包与零污染交付（Off-Bonsai）**：`--read-dir`、`--pack` 与 `steward skill` 只读挂载外部规范与声明式工具；`STEWARD_ARTIFACT_DIR` 将 `.glb`、`.png` 等二进制交付物隔离在源码仓与快照库之外。

---

## 3. 实测基准摘要（完整数据归档于 [`docs/benchmarks/`](docs/benchmarks/README.md)）

静态 `musl` 桥仅 **`3.25 MB`** · 空载 `steward acp` 物理内存 **`20.5 MB` PSS**（`10` 并发会话合计 `35.3 MB`）· 零第三方运行时依赖。

| 实测专题（最新优先，保留全部正反样本） | 核心实测结果 | 详细报告 |
| :--- | :--- | :--- |
| **`v2.16` · 800K 多模态 3D 建模与 33MB 仿真日志** | 同 `deepseek-flash` 对决无头 `DSH`：百分制双盲成品持平（`97.4` vs `97.6`），长程视觉末轮上下文压低 **`2.7×`**（`129K` vs `348K`），峰值物理内存省 **`3.3×`**（**`132 MiB`** vs `440 MiB` PSS），源码仓 `0` 二进制污染。 | [3D 与大日志报告](docs/benchmarks/multimodal-3d-and-simlog-study.zh.md) |
| **`v2.14` · 内核 `OverlayFS` 与 `120 MiB` 流式大日志** | `100k` 文件读取快 **`38.4×`**（`0.62s` vs `LayerFS` `23.8s`）；`60k` 文件 `node_modules` 4 路派生 **`0.74 ms`**；`120 MiB` 深日志翻页 **`4.7 ms`**（堆增 `< 0.45 MB`）。 | [OverlayFS 与流式日志](docs/benchmarks/overlayfs-and-logstream-study.zh.md) |
| **`v2.9` · 开源 Python PR 盲测与 `8 KiB` Spill 取证** | `click` / `rich` 同模型盲测耗时 **`-30.5%`**、计费 **`-38.5%`**；`732` 次 Spill 中 **`91.9%`** 无需回读，线缆取证证实 `50 KB` 内联预算省 `0` 步却令上下文膨胀 **`3.39×`**。 | [输出预算与跨底座](docs/benchmarks/tool-output-and-harness-study.zh.md) |
| **`v2.8` · `15.4B` 生产遥测与零历史盲审** | 单工具输入重放仅 **`41.1K`**（单工具循环底座 `147K–257K`）；公开仓 `28` 条盲审阳性精确率 **`28/28`**。 | [v2.8 系统实证](docs/benchmarks/empirical-study-v2.8.zh.md) |
| **工业 65nm EDA 签核与千步长程重构** | 65nm CMOS 全流程 `6/6` 签核省 **`85.9%`** Token；CentOS 7.7 `1,064` 步重构 `50` 文件缓存命中 **`97.45%`**，`0` 崩溃。 | [综合基准汇总](docs/benchmarks/benchmarks.md) |

---

## 4. 文档与代码结构

- **使用与协议文档（[`docs/`](docs/README.md)）**：[多宿主接入指南](docs/harness-integration.zh.md) · [离线交互手册](docs/manual.html) · [架构设计手记](docs/engineering-notes.md) · [Domain Pack 契约](docs/domain-pack-contract.md) · [ACP v1 契约](docs/acp-contract.md) · [MCP 与认证契约](docs/mcp-and-auth-contract.md) · [Rust 内核契约](docs/rust-kernel-contract.md) · [执行层语义](docs/runtime.md) · [Agent 机器契约 (`llms.txt`)](llms.txt)
- **实测基准归档（[`docs/benchmarks/`](docs/benchmarks/README.md)）**：全部跨底座跑分、文件系统压测与历史原始记录统一存放于 [`docs/benchmarks/`](docs/benchmarks/README.md)。

```text
crates/         Rust 静态内核（因果模型、Myers K-路合并、Bonsai 增量树、SQLite 账本与 JSONL 桥）
steward/        Python >= 3.12 零依赖调度层（tools / loop / context / worldline / packs / mcp / acp / cli）
agent_runtime/  确定性进程组隔离、信号收割围栏与并发屏障
```

## 许可证

Copyright 2026 herenfor. 基于 [Apache License 2.0](LICENSE) 开源发布。
