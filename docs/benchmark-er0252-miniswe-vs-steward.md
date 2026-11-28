# 实网基准规格：`mini-swe-agent` vs `Steward`（`epub-read` ER-0252 真实缺陷）

> **定位**：采用普林斯顿 SWE-bench 团队官方发布的极简行业基准 **`mini-swe-agent`（`minisweagent`）** 作为公开对照组，在真实 1,638 文件开源项目 `/home/herenfor/test/epub-read`（纯净未修复快照 `cc1c9e7`）上，使用同一模型 `neartoken / deepseek-flash` 与 **Steward 微内核**做严格同题实测。
> **硬边界**：严禁修改 `/home/herenfor/test/epub-read` 原目录或查看 `fix/dock-collapse-spread-flash` 分支；严禁修改 `steward` 的 `pyproject.toml`、`agent_runtime/`、`docs/runtime.md`、`docs/architecture-roadmap.md`、`docs/stage-*.md` 及存量 570 项测试；`mini-swe-agent` 安装在独立临时环境 `/tmp/steward-miniswe-venv` 中。

## 一、实验公平性与反泄漏红线（重点规避已知坑）

1. **零剧透同题输入**：
   - 源码统一由 `git -C /home/herenfor/test/epub-read archive cc1c9e7` 解包至 `/tmp/<run>/baseline`（无 `.git` 目录）；父目录软链 `/tmp/<run>/node_modules -> /home/herenfor/test/epub-read/node_modules`。
   - 两臂核心问题描述完全一致（纯产品交互契约，**严禁**出现 `useReaderForeground`、`requestDockCollapse`、`autoCollapsed`、`dockExiting`、`singlePageLock`、`320ms`、`100ms`、`search` 等任何代码标识符或内部定时常量剧透；且盲审与修复分支也**只能**引用同一段 `PROBLEM`，严禁给 Arm B 盲审塞额外提示）：
     > 在双页阅读模式下，当目录（侧边栏）处于固定（docked/pinned）状态时，将固定目录拖拽缩窄触发收起时，阅读页面会短暂变成单页，随后又恢复成双页；而直接点击关闭目录按钮则不会出现该单页闪烁。请定位原因并修复，满足以下交互要求并通过相关 Vitest 定向测试（如 `node ../node_modules/vitest/vitest.mjs run <test_file>`）验证：（1）保留原有的滑出收起过渡体验，且在滑出过渡期间保持双页布局、不触发单页重排；（2）若在滑出收起过渡未结束前再次切换打开侧边栏，应取消收起并保持原有的固定（docked）展开状态；（3）若在滑出收起过渡期间打开了其他面板，过渡结束时不应关闭该新打开的面板，且不破坏直接关闭与窄窗口自动收起逻辑。

2. **严禁提前泄露隐藏考卷**：
   - 在 Arm A 与 Arm B 运行结束**之前**，绝不可在任何工作区或 `/tmp/<run>` 内生成 `er0252.oracle.test.ts`！必须等两臂全部完赛后，将各自的产出目录复制到独立的 `oracle-check-a` / `oracle-check-b` 目录再写入并执行隐藏裁判。

3. **解决协议兼容与统一计费**：
   - 为 `minisweagent`（`DefaultAgent`）注入一个轻量 `Model` 适配器，底层直接发送与 `Steward` `OpenAICompatibleModel` 完全一致的标准 `POST {BASE_URL}/chat/completions`（`{"model": MODEL, "messages": messages, "stream": False}`，附带相同的瞬态网络错误有限重试），彻底避开 LiteLLM / OpenAI SDK 私有字段不兼容问题，并精确记录每次请求的字节数、`prompt_tokens`、`cached_tokens`、`completion_tokens`。

## 二、两臂贴合真实生产的配置（放开防死循环安全上限，自然完赛比质量与总账单）

> **设计原则**：`mini-swe-agent` 的单步是任意复杂的串联 Shell 脚本，而 `Steward` 的单步是细粒度受控内核事务（单独探针控制、单独验证器证明门禁、独立无盘盲审）。评测不应设严苛低步数把正常工作的系统半途掐死，而应设置充裕的防死循环安全熔断上限（Safety Ceiling），让两套框架按各自原生范式**自然完赛停表**，客观对比**完赛正确率、实际消耗的总 `prompt_tokens` / `uncached_tokens`、总请求字节、耗时与变更收敛度**。

- **Arm A（公开基线：`mini-swe-agent`）**：
  - 使用 `/tmp/steward-miniswe-venv` 中官方原装 `minisweagent` 的 `DefaultAgent` 与本地受限工作目录环境（`cwd=arm_a`，防死循环安全上限 `step_limit=60`，让其自然完赛提交而不再半途触发 `LimitsExceeded`）。
- **Arm B（实验组：`Steward` 微内核，Stage 6.2 Agentic Tool ABI，详见 `docs/stage-6.2-agentic-tool-abi.md`）**：
  - **工具注册**：复用内置支持按行截断翻页与默认 `"current"` 工作区的 `read_file`（严禁重复注册同名工具），注册 `register_standard_tools`（`glob_files`、`grep_files`、`patch_file`）与 `run_vitest(test_file)`（`verifier=True`）。
  - **零人工手铐的通用工程流水线（缓存感知折叠 + 风险触发式盲审）**：
    1. **作者视图（安全上限 `max_steps=45`）**：创建 1,638 文件组合视图（`probe_enabled=True, required_verifiers=("run_vitest",)`）。采用**跨仓库通用的自然工程系统提示**——**严禁**强迫模型第 1 步必须盲开探针或限定死板步数！自然告知模型可用 `glob_files` / `grep_files` / `read_file(start_line..end_line)` / `patch_file` / `run_vitest` 定位修复缺陷，同时说明 `spawn_probe`（建议 `max_steps=10..12`）作为可选工具用于将宽泛只读调研隔离在临时栈帧中；一旦修改并通过 `run_vitest` 拿到 `VALID Attestation` 即直接输出简短总结完赛。
    2. **缓存经济学折叠门禁（`maybe_fold`，严禁低水位连环破缓存与遮蔽新鲜测试回执）**：
       - `--fake` 自检模式：最多折叠 1 次（`if fake and not fold_epochs and not budget["head_has_fresh_attestation"]`，或在专门折叠测试步触发 1 次），确保自检覆盖折叠链路；
       - 实网运行模式：调用 `budget = store.fold_budget(branch.head_id)`，**必须同时满足以下四项条件**才允许执行 `store.fold_epoch(branch.head_id)`：
         ① `not budget["head_has_fresh_attestation"]`（严禁在 `run_vitest` 刚跑完、模型尚未看到通过结果的那一跳立刻把测试输出折叠掉！）；
         ② `budget["total_bytes"] >= 240_000`（投影上下文接近约 `65k+` tokens 水位线才值得付破缓存代价；常规 `50k` 以内直接吃 `95%+` Prefix KV-Cache）；
         ③ `budget["reclaimable_bytes"] >= 32_000`（新增可净回收废料至少 `32 KB`，绝不为几百字节小报错击穿数万 token 缓存）；
         ④ 距离上一次 `fold_epoch` 至少间隔 `12` 步（`used_steps - last_fold_step >= 12`）。
    3. **采集指标**：采集 `SQLiteTrace`（`agent.metrics.summarize`）、`store.causal_ledger` 以及 1,638 文件仓下 `artifact_trees` 关键帧字节 vs Bonsai 增量行字节；
    4. **冲突/风险门禁触发式无盘盲审与时光机修复（Risk-Gated Blind Review）**：销毁作者物理目录后，按真实生产风险门禁决定是否拉起盲审：
       - 若作者无任何文件改动（`not author_files`）：跳过盲审与修复；
       - 若实网模式下作者已**干净收敛完赛**——即同时满足 `author_state == "COMPLETE"`、终点树持有至少一枚 `VALID` 验证器凭证（`run_vitest`）、未触碰任何测试/构建配置文件（路径不含 `test`/`spec` 且非 `package.json`/`tsconfig.json`/`vite.config.*`）、且修改文件数 `<= 3`：**直接免审采纳作者最终树（`skipped=True`，0 盲审步数）**；
       - 仅当存在**风险或异常信号**（如作者触顶 `INCOMPLETE` 未自然收尾、缺少 `VALID` 验证凭证、触碰了测试/配置文件、改动面 `> 3` 个文件，或 `--fake` 全链路自检模式）时，才按需启动 `workspace=None` 图隔离 `compose_blind_review`（安全上限 `max_steps=6`，记录 `trigger_reason`，仅嵌入原始 `{problem}` 与 `{baseline_context_id}`）；且仅当盲审返回 `VERDICT: NEEDS_FIX` 时从候选 `final_head` 启动 `time_travel_fork` 修复分支（安全上限 `max_steps=25`）。

## 三、外部独立隐藏裁判与交付物

1. **完赛后双层独立验收**：
   - 原版回归：`cc1c9e7` 原版 `src/ui/useReaderForeground.test.ts` 7 项全过；
   - 隐藏行为裁判 `er0252.oracle.test.ts`（**严禁断言 `dockExiting` 等私有新增字段名**，仅用 `vi.useFakeTimers()` 断言公开状态契约：① 拖拽收起 `0..320ms` 期间 `singlePageLock === false`、`isDockedSidebar === true`、`isDockedSidebarVisible === false` 且 `App.tsx` 仍向 `Sidebar` 传递滑出态，`320ms` 后 `isDockedSidebar === false`；② `100ms` 中途 `handleToggleSidebar("left")` 重开能取消退出并在 `320ms` 后保持 `docked` 可见；③ 滑出期间 `openPanel("search")` 在 `320ms` 后不被误关）。
2. **交付文件**：
   - `benchmarks/er0252_miniswe_vs_steward.py`（支持 `--fake` 离线自检与 `--runs N` 实网运行）；
   - 运行至少 1 轮真实 `deepseek-flash` A/B 测试，将完整原始指标与结论如实写入 `docs/benchmark-er0252-results.md`（客观记录胜负，严禁美化数据）；
   - 确认 `PYTHONDONTWRITEBYTECODE=1 .venv/bin/pytest -q` 存量 570 项测试 100% 通过；不要执行 `git commit` 或 `git push`。
