# 多宿主接入与推荐使用指南（Claude Code / Codex / DSH / Antigravity）

[English](harness-integration.md) · [返回文档索引](README.md)

Steward 既可以作为独立终端编码微内核直接运行，也非常适合作为 **Claude Code (`cc`)**、**OpenAI Codex (`codex`)**、**DeepSeek Harness (`dsh`)** 与 **Google Antigravity (`agy`)** 等上层交互式 Harness 的**隔离上下文执行内核**——由上层主 Agent 负责对话澄清、界面操作与高层编排，把容易撑爆上下文的多模块重构、疑难 Bug 竞速与零先验盲审下沉给 Steward 闭环完成。

---

## 一、一分钟一键接入（`steward connect`）

安装好 Steward 二进制后，只需运行一条命令即可完成**合规模型源配置**与**四家宿主自动挂载**：

```bash
# 1. 交互式向导（自动探测模型源 + 方向键多选勾选本机已安装的 Harness）
steward connect

# 2. 非交互式：使用 OpenAI 官方 Sign in with ChatGPT 独立授权并挂载全部已检测宿主
steward connect --login chatgpt --harness all

# 3. 自动接入本机在线的 Magpie 网关（127.0.0.1:3425）并挂载指定宿主
steward connect --import-source magpie --harness claude,codex,dsh,antigravity

# 4. 查看各宿主当前挂载状态与可用合规凭据源（全程脱敏，不输出任何密钥）
steward connect --output json

# 5. 一键干净卸载（仅移除 Steward 写入的条目与标记文件，100% 保留用户原有配置）
steward connect --uninstall --harness all
```

### 原生协议与模型源合规说明

Steward 内核现已原生支持四大模型线协议（均保持 0 第三方依赖与 `100% Append-Only` 前缀缓存守恒）：

| 协议 (`--api`) | 原生端点形态 | 典型直连或网关配置方式 |
| :--- | :--- | :--- |
| `chat` | `/v1/chat/completions` | `steward config --base-url https://api.deepseek.com/v1 --api-key "$DEEPSEEK_API_KEY"` |
| `responses` | `/v1/responses` | `steward connect --login chatgpt` 或 `steward config --base-url https://api.openai.com/v1 --api responses` |
| `anthropic` | `/v1/messages` | `steward config --base-url https://api.anthropic.com --api-key "$ANTHROPIC_API_KEY"`（自动识别域名与 `cache_control` 断点） |
| `gemini` | `/v1beta/models/{model}:streamGenerateContent` | `steward config --base-url https://generativelanguage.googleapis.com --api-key "$GEMINI_API_KEY"` |

> **合规红线说明**：
> - **OpenAI ChatGPT 订阅**：通过 OpenAI 官方面向本地开源 Agent 开放的 **Sign in with ChatGPT (`dynamic_agent_client`)** 签发 Steward 专属 `client_id` 与令牌对（存于 `0600` `<state_dir>/auth.json`），**绝不读取或旋转 `~/.codex/auth.json` 的 `refresh_token`**，因此不会把本机 Codex CLI 顶下线。
> - **Anthropic / Google Gemini**：严格遵守厂商服务条款，**绝不抓取** Claude Code（`~/.claude/.credentials.json` / `sk-ant-oat*`）或 Gemini / Antigravity 的消费级内部 OAuth 凭据，仅支持标准 API Key 或用户自配的合规网关（如本机 Magpie、DeepSeek Anthropic 兼容端点等）。

---

## 二、四家宿主挂载形态与操作入口

`steward connect` 针对各宿主的沙箱、超时与插件规范做了专门适配，挂载后无需手工改配置：

1. **Google Antigravity (`agy`)**
   - **挂载位置**：`~/.gemini/config/plugins/steward/`（一体式原生 Plugin 包：含 `plugin.json`、`mcp_config.json`、`assets/logo.svg` 与实体拷贝的 `skills/steward/SKILL.md`，自动清理旧散装软链防重）。
   - **操作方式**：装完默认直接启用（无需填变量或重启客户端），可在侧边栏 **Customizations / Plugins** 页面一键开关；对话时直接用自然语言说“用 Steward 处理/盲审/竞速”即可触发内置 MCP 工具。
2. **Claude Code (`cc`)**
   - **挂载位置**：`~/.claude.json`（或 `$CLAUDE_CONFIG_DIR/.claude.json`）注入 `"timeout": 2400000`（40 分钟）的 `steward` stdio MCP 服务 + `~/.claude/skills/steward/SKILL.md` + `~/.claude/commands/` 下的 3 个快捷指令。
   - **操作方式**：自然语言触发，或直接在输入框敲 **`/steward`**、**`/steward-race`**、**`/steward-review`** 确定性触发。
3. **OpenAI Codex (`codex`)**
   - **挂载位置**：`${CODEX_HOME:-~/.codex}/config.toml` 写入 `[mcp_servers.steward]`（显式设置 `tool_timeout_sec = 2400.0`，**由宿主在断网命令沙箱外拉起**，彻底解决 Codex 默认沙箱禁外网及 60 秒 MCP 默认超时问题）+ `skills/steward/SKILL.md` + `prompts/` 下的 3 个快捷模板。
   - **操作方式**：自然语言触发，或使用 **`/prompts:steward`**、**`/prompts:steward-race`**、**`/prompts:steward-review`**。
4. **DeepSeek Harness (`dsh` / `DS Bot`)**
   - **挂载位置**：全局 `${DSH_HOME:-~/.dsh}/skills/steward/SKILL.md` + 零内部 RC API 耦合的声明式插件 `dsh-plugin-steward`（本机有 `dsh` + `pnpm` 时自动注册到插件面板；无 `pnpm` 的纯桌面或离线环境自动平滑降级到带 `# steward` 标记的 `cordis.patch.yml` MCP 条目）。`DS Bot` 亦可直接通过 `steward acp` 会话协议连接。


---

## 三、推荐使用方式：上层主 Agent 与 Steward 内核的黄金分工

把 Steward 接入上层 Harness 的最大收益，不是“多一个同质化 Agent”，而是**把主会话宝贵的上下文窗口从几十个文件的机械检索与反复试错日志里解放出来**：

| 任务类型 | 推荐执行者 | 为什么这样分工最省钱、最快 |
| :--- | :--- | :--- |
| 需求澄清、网页/UI 交互、1～2 个文件的几行小改 | **上层主 Agent 直接做** | 零进程切换开销，交互反馈最快 |
| **跨多模块重构 / 新特性开发（5～50+ 文件）** | **委派 Steward（`steward_run` / `/steward`）** | Steward 在独立窗口内自动做并行只读合批与因果世界线分裂（`split=true`），主会话只收几百字验证摘要，**主上下文零膨胀** |
| **需查阅大体积 SDK / 芯片 EDA 手册 / 私有文档** | **委派 Steward（`read_dirs` / `packs`）** | 外部文档走 Off-Bonsai 只读挂载 + 无盘 `STEWARD_PROBE` 检索后直接蒸发，不塞进主会话上下文 |
| **偶发/疑难 Bug（复现条件明确，根因不确定）** | **委派 Steward（`steward_race` / `/steward-race`）** | 共享 1 次无盘探路后并行拉起 2～4 个隔离工作树竞速不同假设，只有首个跑绿 `checks` 的胜出补丁落盘（物理奥卡姆剃刀） |
| **提交代码 / 发 PR 前的独立质量把关** | **委派 Steward（`steward_review` / `/steward-review`）** | 不管代码是主 Agent 写的还是人手写的，由**完全没看过先前对话历史**的零先验只读 Steward 做盲审，专门抓作者思维定势漏掉的边界回归 |
| **尝试失败想撤回，但期间自己在编辑器里也改了文件** | **委派 Steward（`steward_manage(action="undo")`）** | 基于 Bonsai 因果三树做差量回滚，只撤回 Steward 动过的块，**不会像 `git checkout .` 那样误删你自己顺手保存的修改** |

### 五类可直接复用的推荐提示词模板

1. **跨模块重构（在 AGY / CC / Codex / DSH 对话中直接说）**：
   > “调用 Steward（或 `/steward`）重构 `src/exporter/` 下的 JSON、CSV、Markdown 三个导出器以适配新的 `StreamWriter` 接口，开启 `split` 与 `review`，验证门禁传 `pytest -q tests/test_exporter.py`。”
2. **携带外部大文档 / 规范开发**：
   > “让 Steward 挂载 `/opt/vendor/sdk-docs` 作为 `read_dirs`，在 `drivers/dma.py` 实现环形缓冲封装并通过 `pytest -q tests/test_dma.py`。”
3. **疑难 Bug 多路竞速（`/steward-race`）**：
   > “用 `steward_race` 开 3 个候选修复 `tests/test_pool.py::test_close_race` 的偶发死锁，门禁设为 `pytest -q tests/test_pool.py -k test_close_race`。”
4. **提交前零历史盲审（`/steward-review`）**：
   > “在提交前调 `steward_review` 对当前未提交的 `git diff` 做一次零历史盲审，重点检查并发锁顺序、异常清理和向后兼容性。”
5. **无损撤回（Undo）**：
   > “刚才那版实现方向不对，调 `steward_manage` 执行 `undo` 撤回 Steward 的修改（保留我自己刚改的配置文件）。”

### 三条高效省钱铁律（最佳实践）

1. **有测试就一定要给 `checks`**：Steward 的核心优势是物理命令回执锁（`VerificationContract`）——给了精确 `checks`，模型在当前快照树跑绿之前无法提前宣称完成。
2. **一次给清“目标 + 边界不变量 + 验收命令”，别碎步喂**：把一个完整子任务一次性交给 Steward 在隔离窗口内跑完（其内部享有 `97%+` 的前缀缓存命中率），比在主会话里分 10 轮来回指挥省得多。
3. **拿到 `verified: true` 后不反刍**：内置 `SKILL.md` 与 MCP 返回头已默认提醒上层主 Agent——只要 `state == "COMPLETE"` 且 `verified == true`，直接信任 `files_changed` 与交付摘要推进下一步，无需再把几十个已验证文件重新读回主会话。
