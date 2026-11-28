> **历史文档（v1）**：本文描述已退役的 `agent/` 架构、旧演示入口或旧 `ContextStore` API，仅保留设计与实验记录；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# Stage 6.3 Steward 单边实网验证

- 运行：`20261128-034908-1`；模式：`real`；基线提交：`cc1c9e7`；基线文件数：1638
- 模型：`deepseek-flash`；BASE_URL：`https://neartoken.cc`；代理预检：HTTP 200
- 原始 JSON：[`benchmarks/results/selis23-steward-only-20261128-034908-1.json`](../benchmarks/results/selis23-steward-only-20261128-034908-1.json)
- 总耗时：670.172s；代理侧模型耗时：513.442s
- 结论先行：Stage 6.3 内核机制已通过定向离线测试与 `--fake --steward-only` 自检；本次单边实网作者 **50/50 步 `INCOMPLETE`、0 文件变更**，盲审因无 diff 跳过，修复未启动。不能据此宣称 `selis#23` 修复成功。

## 1. 本次使用的升级能力

- `register_standard_tools(..., include_bash=True)`：`bash` 为通用非验证工具，`exclusive=True`，经 `BatchRunner` 执行。
- `patch_file`：schema 只要求 `path`，`expected_sha256` 可选；Runtime 自动计算并返回 `old_sha256` / `new_sha256`。
- `STANDARD_TOOL_GUIDANCE` 已拼入作者任务提示，要求优先 `read_file` / `glob_files` / `grep_files`，并鼓励同轮并行只读调用。
- `read_file(path=...)` 省略选择器时默认 `start_line=1, end_line=2000`，返回 `numbered_lines` 与 `footer`。
- `Agent._execute_tools` 按 `is_exclusive` 自动切分并行段与独占屏障；命令输出尾部保留 32 KB。

## 2. 作者结果

| 指标 | 值 |
|---|---:|
| 作者状态 | `INCOMPLETE` |
| 作者步数 | 50 / 50 |
| 工具轮次 | 50 |
| 多工具轮次 | 42 |
| 工具调用总数 | 92 |
| 并行段数（>1 个只读调用） | 1 |
| 独占屏障段数 | 85 |
| 最大并行段 | 2 |
| 变更文件数 | 0 |
| 盲审 | 跳过（`no author file changes`） |
| 修复 | 未使用 |

工具分布：

```json
{
  "bash": 85,
  "read_file": 4,
  "grep_files": 3,
  "patch_file": 0
}
```

关键观察：

- 作者 42 个轮次发出多个工具调用，但其中 85 次是 `bash` 独占屏障；真正的并行只发生在第 3 步的两个 `read_file`（最大并行段 2）。
- 4 次 `read_file` 中有 2 次是裸调用 `read_file(path=...)`，实际返回了 `numbered_lines` 与 `footer`：
  - `src-tauri/src/window_state.rs`：`(End of file - total 361 lines)`；
  - `src-tauri/tauri.conf.json`：`(End of file - total 57 lines)`。
- 另一次显式行范围 `src-tauri/src/lib.rs` 440–480 也返回了 `(Showing lines 440-480 of 964. Pass start_line=481 to continue.)`。
- 模型仍把 `bash` 当作主要检索工具，命令包括 `ls`、`cat`、`find`、`grep`、`sed`，并探索了 `~/.cargo`、`/tmp/taurisrc` 等仓库外路径；`STANDARD_TOOL_GUIDANCE` 没有改变其路由习惯。
- 全程没有调用 `patch_file`，因此没有候选补丁，也没有触发盲审与修复链路。
- Probe 未使用；`fold_epochs=0`；`attestations=[]`；`causal_ledger.file_changes=[]`。

## 3. 成本与缓存

| 指标 | 值 |
|---|---:|
| 代理请求数 | 54 |
| 成功请求 | 50 |
| 传输错误 | 4（由客户端重试吸收，未中断运行） |
| 请求字节 | 9,956,987 |
| 响应字节 | 812,416 |
| prompt_tokens | 2,653,575 |
| cached_tokens | 2,553,600 |
| uncached_tokens | 99,975 |
| completion_tokens | 183,179 |
| 单步最大 prompt_tokens | 94,221 |
| provider cache 命中率 | 96.23% |
| continuation 命中率 | 96.37% |

`regime_cache` 摘要：

- `cold_init`：1 次请求，命中 6.15%。
- `steady_step`：49 次请求，append-only 49/49 = 1.0，provider 命中 96.37%，continuation 命中 96.45%。
- `epoch_fold` / `probe_enter` / `probe_return` / `recompose_boot`：均为 0 次。

## 4. L1 机器验收

| 检查 | 结果 |
|---|---|
| `cargo test --manifest-path src-tauri/Cargo.toml --lib` | rc=101；451 passed / 3 failed |
| `tsc --noEmit` | rc=0 |
| Vitest `src/appBootstrap.test.ts` | 4 passed / 0 failed |
| `src-tauri/tauri*.conf.json` + `capabilities/*.json` | 12/12 可解析 |
| L1 `pass` | `false` |

3 个失败均为 `cc1c9e7` 基线自带失败，与本轮改动无关：

- `library_names_keep_the_original_file_name_and_stay_windows_safe`
- `bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input`
- `archive_version_probe_rejects_future_and_old_combinations_early`

本轮没有新增 Rust 测试，也没有新增编译失败；`cargo` 的 451 个通过数与基线一致。

## 5. 最终补丁 diff

作者与修复阶段均未产生文件变更，最终 diff 为空：

```diff
(empty)
```

## 6. 解释与局限

- 本次验证说明 Stage 6.3 的运行时机制本身可用：裸 `read_file` 大窗口、`numbered_lines` / `footer`、混合批次屏障和 32 KB 输出保留均已由定向单测与本次实跑覆盖。
- 但本次模型行为没有改善：它把通用 `bash` 当作主要探索工具，50 步内没有形成补丁。这是模型路由/收敛问题，不是内核崩溃或代理故障。
- 单边验证没有 pi 对照，不能给出跨臂胜负；只有 1 次实网运行，模型输出存在随机性，不能据此推断未运行轮次。
- L1 只证明机器可编译/类型检查/测试/配置合法，不证明 Windows 首启闪烁的修复语义正确；本次甚至没有候选 diff，因此没有可做 L2 人工盲评的补丁。
- 该 Issue 没有隐藏裁判；本文件只记录实际发生的结果，不对修复质量做美化。

## 7. 边界核验

- 本任务未写入 `/home/herenfor/test/epub-read`；该目录最终 `git status` 为空。最终检查时其 `HEAD` 已被外部推进到 `8aa2f33`（reflog 显示 03:19–03:45 的 checkout/merge/commit，不是本任务所为）；本任务所有读取均通过 `git archive cc1c9e7` 解包，基线仍是 `cc1c9e7`。
- 未修改 `pyproject.toml`、`agent_runtime/`、`docs/runtime.md`、`docs/architecture-roadmap.md` 或任何锁定规格。
- 未执行 `git commit` / `git push`。
