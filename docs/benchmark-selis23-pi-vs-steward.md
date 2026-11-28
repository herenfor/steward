# 实网开放式全仓基准规格：`pi` vs `Steward`（`herenfor/selis#23`）

> **定位**：在真实 1,638 文件跨栈开源仓库 `/home/herenfor/test/epub-read`（`herenfor/selis` 基线提交 `cc1c9e7`，Rust + Tauri 2 + TypeScript + React + Android/Linux/Windows 多平台配置）上，用官方原装极简现代编码 Agent **`pi`（`@mariozechner/pi-coding-agent`）** 与 **Steward 微内核**做工具能力完全对齐的同题实测，目标任务为真实未解决开源 Issue **`herenfor/selis#23`**。
> **硬边界**：严禁修改 `/home/herenfor/test/epub-read` 原目录或查阅其非 `cc1c9e7` 分支；严禁修改 `steward` 的 `pyproject.toml`、`agent_runtime/`、`docs/runtime.md`、`docs/architecture-roadmap.md`、`docs/stage-1..6.md` 及 Stage 1–6 存量 570 项离线测试；`pi` 安装在完全隔离的临时目录 `/tmp/steward-pi-env` 中；不要执行 `git commit` 或 `git push`。

---

## 一、Steward 通用现代底座拉齐（不针对任何题目特化）

1. **`agent/context_tools.py`（`read_file` 行读取对齐现代 Harness 尺度）**：
   - 保持无 `start_line/end_line` 时原有的 `offset/limit` 字符分页契约 100% 不变（兼容存量 570 项测试）；
   - 当进入行模式（传了 `start_line` 或 `end_line`）时：
     - 若省略 `end_line`，默认 `end_line = start_line + 1999`；
     - 单次跨度自动截断上限从 `250` 行提升至 **`2000` 行**（`end_line = min(end_line, start_line + 1999)`）；
     - 单次返回字符上限从 `12_000` 提升至 **`48_000`** 字符（对齐 `pi` 约 50 KB / 2,000 行与现代 IDE Harness 尺度）；
     - 返回 `sha256`、`total_lines`、`start_line`、`end_line`、`truncated`、`next_line` 语义保持不变；同步更新 `tests/test_folding_claims_and_teamwork.py` 中与旧 `250` 行截断相关的 Stage 6.1/6.2 单测并补齐 `2000 行 / 48 KB` 截断断言。
2. **通用 `BatchRunner` Shell 工具（零仓库定制）**：
   - 在基准宿主注册完全通用的 `bash(command: str)` 工具（`argv = lambda args: ["bash", "-lc", str(args["command"])]`，`timeout = 180.0`，`verifier = True`，经由 `Steward` 自研 `BatchRunner` 执行器调度，严禁在 `agent/` 中直接起子进程）；
   - 通过受控 `env`（注入 `PATH` 含 `/home/herenfor/test/rust-toolchain/bin` 与当前 `node/pnpm` 路径，以及独立隔离的 `CARGO_TARGET_DIR` 缓存目录）使 Rust `cargo test` 与前端 `tsc`/`vitest` 在两臂工作区中开箱即用。

---

## 二、100% 工具对等与公平记账设计

1. **隔离工作区与共享只读依赖**：
   - 两臂均从 `git -C /home/herenfor/test/epub-read archive cc1c9e7` 解包到独立干净目录（无 `.git`）；
   - 复用只读 `node_modules` 软链农场（含可写 `.vite-temp`）及预热后的隔离 `CARGO_TARGET_DIR`（复制或独立配置，严禁写回原仓库 `/home/herenfor/test/epub-read`）；
   - 两臂工作区各自用隔离的 `CARGO_TARGET_DIR`（如 `/tmp/<run>/cargo-target-pi` 与 `/tmp/<run>/cargo-target-steward`，或先预热基线后各自编译，确保互不锁死 `Cargo.lock` 且不污染原目录）。
2. **同源透明 HTTP 计费代理（消除协议与统计口径误差）**：
   - 在基准脚本内启动本地只读记账代理 `http://127.0.0.1:<port>/v1 -> https://neartoken.cc/v1`；
   - **`pi`（Arm P）** 通过临时 `PI_CODING_AGENT_DIR=/tmp/<run>/pi-agent` 内的 `models.json`（`"api": "openai-completions"`, `"baseUrl": "http://127.0.0.1:<port>/v1"`, `"id": "deepseek-flash"`）接入代理；
   - **`Steward`（Arm S）** 的 `OpenAICompatibleModel` 指向完全相同的代理地址；
   - 代理为两臂分别精确统计每次请求的 `calls`、`request_bytes`、`prompt_tokens`、`cached_tokens`、`uncached_tokens`、`completion_tokens`、单步最大 `prompt_tokens`、总耗时与流式/非流式状态（注意：`pi` 默认使用 SSE `stream: true`，代理必须同时支持透传 SSE 并从末尾 `usage` chunk 提取真实 token 统计，或在 `models.json` / 代理中确保 `stream_options: {"include_usage": true}` 被发送以拿到 100% 真实 usage！）。
3. **完全一致的零剧透 Issue 输入**：
   - 两臂收到逐字相同的 `herenfor/selis#23` 原始 Issue 文本（严禁附加任何源码路径、文件名、配置键名或实现方案提示）：
     > GitHub Issue #23: [问题] Windows 版启动时窗口闪烁，疑似记忆窗口尺寸调整导致
     > 版本号：0.4.9；平台：Windows（安装版 / installer），Windows 11 26h2。
     > 发生了什么：在 Windows 上启动应用时，窗口会出现短暂闪烁。推测该问题由“记忆窗口”功能在启动阶段调整窗口尺寸引起。
     > 复现步骤：1. 启动应用 2. 调整窗口大小 3. 重启应用并观察。
     > 期望的结果：启动过程中窗口不应出现明显闪烁。出现频率：每次都会。
     > 请在当前仓库中全面理解相关架构并定位根本原因，给出完整、安全且兼容各平台的修复方案，补充或更新必要的自动化测试，并运行相关编译、类型检查与自动化测试验证修改。
   - 仅额外提供中性的本地工具链说明（`node_modules` 位于 `../node_modules`，`cargo` 已在 `PATH` 中，前端构建/测试可用 `node ../node_modules/...`，Rust 测试可用 `cargo test --manifest-path src-tauri/Cargo.toml --lib`）。
4. **两臂对齐配置**：
   - **Arm P（原装 `pi`）**：使用 `/tmp/steward-pi-env` 安装的官方未修改 `@mariozechner/pi-coding-agent`，运行 `pi --print --mode json --no-session --tools read,edit,write,grep,find,bash`（外加超时熔断如 `900s`），保留完整 JSONL 事件流与代理记账记录；
   - **Arm S（`Steward` 微内核）**：注册 `glob_files`、`grep_files`、`patch_file`、`bash`（自研 `BatchRunner`）与内置 `read_file`（`2000 行 / 48 KB`），开启 `probe_enabled=True`、`required_verifiers=()`（不强制用探针；通用提示自然告知可同轮并行调用只读工具，并可用 `spawn_probe(max_steps=10)` 隔离跨目录宽泛调研）；
     - 作者安全上限 `max_steps=50`；沿用 Stage 6.2 缓存经济学高水位 `maybe_fold` 门禁（`total_bytes >= 240_000`、`reclaimable_bytes >= 32_000`、`not head_has_fresh_attestation`、`cooldown >= 12` 步）；
     - 因开放式全仓 Issue 无全覆盖隐藏裁判，作者产出非空文件 diff 后，销毁作者物理目录，启动无盘图隔离 **`compose_blind_review`**（`max_steps=8`，仅传入原始 Issue 与 `baseline_context_id`，请审查员独立核查根因是否彻底、首启/异常兜底、跨平台配置与权限一致性、状态竞态与测试完备性）；若返回 `VERDICT: NEEDS_FIX` 则从 `final_head` 启动 **`time_travel_fork`**（`max_steps=25`）定点修补，否则直接采纳作者树。

---

## 三、完赛后统一客观验收与交付物

1. **L1 机器硬验证（两臂独立复制目录对称运行）**：
   - Rust 后端：`cargo test --manifest-path src-tauri/Cargo.toml --lib`（全量库单测通过数与失败数）；
   - 前端类型检查：`node ../node_modules/typescript/bin/tsc --noEmit`；
   - 前端测试：`node ../node_modules/vitest/vitest.mjs run src/appBootstrap.test.ts` 及两臂各自新增/改动的全部 `*.test.ts(x)` 文件；
   - 配置合法性：`src-tauri/tauri*.conf.json` 与 `src-tauri/capabilities/*.json` 全部 JSON 解析合法。
2. **完整产物留档（供后续 L2 跨栈人工盲评）**：
   - 交付 `benchmarks/selis23_pi_vs_steward.py`（支持 `--fake` 离线自检与 `--runs N` 实网运行）；
   - 将完整原始 JSON（含两臂完整 `git diff`、所有修改文件清单、L1 验证输出、本地代理逐请求 token/cache 记录、Steward `regime_cache` / `Bonsai` 增量字节 / `blind_review` 结论与修复记录）写入 `benchmarks/results/selis23-*.json`；
   - 客观如实生成 `docs/benchmark-selis23-results.md`（不美化数据，完整呈现两臂最终 diff 与 L1/L3 指标，供人工做 L2 跨平台架构暗雷对比）。
