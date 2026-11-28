# Steward v2 单边验证结果（selis#23）

- 运行：`20261128-v2-real-5`；模式：`real`；基线：`cc1c9e7`；基线文件数：1638
- 模型：`deepseek-flash`；BASE_URL：`https://neartoken.cc/v1`
- 运行目录：`/tmp/steward-v2-runs/20261128-v2-real-5`
- 原始 JSON：[`/home/herenfor/projects/steward/benchmarks/results/selis23-steward-v2-20261128-v2-real-5.json`](../benchmarks/results/selis23-steward-v2-20261128-v2-real-5.json)
- 总耗时：437.899s

## 0. 本轮修复

- `steward/snapshots.py`：同时读取 `.gitignore` 与 `.stewardignore`（后者在后），支持 `!` 取反、前导 `/` 根锚定、末尾 `/` 仅目录、`**` 跨目录通配，按 last-match-wins 匹配路径及祖先目录；`capture(..., base_tree_id=...)` 对基线树中已跟踪且磁盘仍为常规文件的路径保留跟踪，仅过滤新增未跟踪文件。新增 `file_diff()` 供盲审逐文件取 diff。
- `steward/workflows.py`：盲审用户消息顶部输出 `Changed files (N): ...` 全量清单；单文件 diff 上限 20 KB，总 diff 上限 120 KB；`run_branch` 结束仍无 `VERDICT` 时追加一条无工具收口 user 消息，并调用一次 `tools=None` 补全，写入节点、标记 `COMPLETE` 后解析结论。
- `steward/loop.py`：可写分支保留 60% 无编辑催促；所有 `max_steps >= 3` 分支增加收尾倒计时（`max_steps <= 12` 为 2 步，否则 5 步），只读分支提示 “finish inspection and output your final verdict/answer without further tool calls”。
- `benchmarks/verify_v2_selis23.py`：cargo 缓存根改到 `/tmp/steward-v2-runs/`；本次 `/tmp` 共享 tmpfs 已 99% 满，cargo-home/target/tmp 通过临时工作区缓存落盘，L1 后自动删除，仓库根目录不再出现 `cargo-*`。
- 离线验证：`pytest -q tests/test_v2_kernel.py` 12 passed / 0.44s；`--fake` 0.552s，9 项检查全 true。
- `.gitignore` 关键用例已覆盖：`src-tauri/gen/schemas/*.json` 被忽略，`src-tauri/gen/android/**` 保留；根 `/docs` 只命中顶层 `docs`，不误伤 `pkg/docs`。

## 1. 模块行数与规格校验

| 文件 | 行数 |
|---|---:|
| `steward/__init__.py` | 52 |
| `steward/dag.py` | 525 |
| `steward/llm.py` | 487 |
| `steward/loop.py` | 327 |
| `steward/snapshots.py` | 732 |
| `steward/tools.py` | 788 |
| `steward/workflows.py` | 447 |
| **合计** | **3358** |

`sha256sum -c /home/herenfor/projects/steward-specs/SHA256SUMS`：**全部 OK**（rc=0）

```text
docs/architecture-roadmap.md: OK
docs/stage-1-truth-and-snapshots.md: OK
docs/stage-2-warm-capsule.md: OK
docs/stage-3-probe-frames.md: OK
docs/stage-4-reactor-and-unification.md: OK
docs/stage-5-bonsai-and-cloud-workspaces.md: OK
docs/stage-6-folding-claims-and-teamwork.md: OK
docs/stage-6.2-agentic-tool-abi.md: OK
docs/stage-6.3-frictionless-ergonomics.md: OK
docs/benchmark-er0252-miniswe-vs-steward.md: OK
docs/benchmark-selis23-pi-vs-steward.md: OK
docs/v2-microkernel-blueprint.md: OK
```

## 2. `--fake` 离线自检

- 耗时：0.552s；作者步数：5；盲审步数：2；修复步数：4
- 盲审结论：`NEEDS_FIX`；修复状态：`COMPLETE`
- 检查项：`{"review_verdict_needs_fix": true, "review_was_diskless": true, "author_directory_destroyed": true, "repair_used": true, "repair_completed": true, "final_contains_repaired": true, "final_diff_nonempty": true, "author_used_six_tools": true, "all_checks_pass": true}`
- 自检最终 diff：

```diff
--- base/src/app.py
+++ head/src/app.py
@@ -1,2 +1,2 @@
 def greet():
-    return "hello"
+    return "hello repaired"
--- /dev/null
+++ head/tests/test_app.py
@@ -0,0 +1,5 @@
+from src.app import greet
+
+
+def test_greet():
+    assert greet() == "hello world"

```

## 3. 实网运行

| 指标 | 值 |
|---|---:|
| 作者状态 | `INCOMPLETE` |
| 作者步数 | 50 |
| 盲审状态 | `COMPLETE` |
| 盲审步数 | 8 |
| 修复状态 | `None` |
| 修复步数 | 0 |
| 变更文件数 | 5 |
| 最终树 | `391af2fbd35a6227c23248d7e98b19f8032bd7fc1cb9722196b7796fa4837817` |
| 预热门 | rc=101; 450 passed / 4 failed; baseline failures=4; window_state=5/0; pass=True |
| 快照存储 | trees=4, keyframes=1, deltas=3, blobs=1640, blob_raw_bytes=21680652 |

- 预热门说明：baseline failed set recorded for new_failures comparison; CARGO_HOME is a writable shared copy under /tmp.
- L1 说明：cargo L1 uses the sandbox-prepared writable CARGO_HOME; baseline failures are excluded from new_failures.
- 变更文件（5，均为代码/配置；**不含** `src-tauri/gen/schemas/*.json`）：`src-tauri/src/lib.rs`、`src-tauri/src/window_state.rs`、`src-tauri/tauri.ai.conf.json`、`src-tauri/tauri.android.conf.json`、`src-tauri/tauri.conf.json`。
- 作者在第 50 步仍调用 `cargo test ... | tail -6`，步数耗尽后为 `INCOMPLETE`；最终树仍包含上述 5 个文件，盲审 `APPROVED`，L1 `new_failures=0`。本轮“快照过滤 + 盲审收口”目标已达成，但作者收尾仍是下一轮可改进项（建议 `author_max_steps=60`，或在测试通过后强制总结）。

工具调用分布：

| 阶段 | read | edit | write | glob | grep | bash | 合计 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 作者 | 6 | 7 | 0 | 2 | 7 | 54 | 76 |
| 盲审 | 7 | 0 | 0 | 4 | 5 | 0 | 16 |
| 修复 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

## 4. Token / 缓存账单

| 指标 | 值 |
|---|---:|
| 请求数 | 58 |
| prompt_tokens | 2125607 |
| cached_tokens | 2004992 |
| uncached_tokens | 120615 |
| completion_tokens | 30671 |
| cache 命中率 | 0.9433 |
| append_only 比率 | 0.9821 |
| 平均前缀一致率 | 0.9826 |

| 阶段 | 请求 | prompt | cached | uncached | completion | 耗时(ms) |
|---|---:|---:|---:|---:|---:|---:|
| author | 50 | 2024316 | 1924864 | 99452 | 24142 | 324531.337 |
| review | 8 | 101291 | 80128 | 21163 | 6529 | 52118.719 |
| repair | 0 | 0 | 0 | 0 | 0 | 0 |

## 5. 盲审与修复

- 盲审结论：`APPROVED`
- 盲审理由：— the hidden-window-then-`show()` flow with unconditional show and the redundant-resize skip directly removes the Windows resize-after-paint flicker, keeps all platforms (including Android via config) displaying a window, and is backed by focused unit tests for the new `startup_size` logic.
- 盲审在第 8 步直接给出结论，未触发 `tools=None` 兜底；第 7 步只读倒计时提示已生效（最后一条 tool 消息带 `[steward: 1 step(s) remaining — finish inspection ...]`）。兜底代码仍保留，用于模型在最后一步继续调工具的情况。
- 修复是否启动：False
- 修复是否采用：False

## 6. L1 机器验收

| 检查 | 结果 |
|---|---|
| cargo test | rc=101; 453 passed / 4 failed; baseline failures=4; new failures=0 |
| window_state targeted | rc=0; 8 passed / 0 failed |
| tsc --noEmit | rc=0; pass |
| vitest src/appBootstrap.test.ts | rc=0; 4 passed / 0 failed |
| JSON configs | 12/12 parseable |
| L1 pass | True |

## 7. 最终补丁 diff

```diff
--- base/src-tauri/src/lib.rs
+++ head/src-tauri/src/lib.rs
@@ -588,7 +588,7 @@
                 }
             }
             #[cfg(desktop)]
-            window_state::restore(app.handle());
+            window_state::restore_and_show(app.handle());
             #[cfg(feature = "ai")]
             reader_tools::start(app.handle());
             let _ = save_file::cleanup_stale_staging(app.handle());
--- base/src-tauri/src/window_state.rs
+++ head/src-tauri/src/window_state.rs
@@ -37,24 +37,56 @@
     height: u32,
 }

-/// Restore the saved size before the event loop starts, then centre the window.
+/// Apply the remembered size while the window is still hidden, then show it.
+///
+/// The main window is declared with `visible: false` for exactly this reason:
+/// geometry is only applied once, before the first frame is presented. Changing
+/// the size of an already visible window made Windows first paint the
+/// configured 1080x760 window and then jump to the remembered size, which the
+/// user sees as a flicker on every launch.
 ///
 /// There is intentionally no saved position to restore. Centring avoids
 /// resizing from a stale corner when the previous monitor is no longer present.
-pub(crate) fn restore(app: &AppHandle) {
+///
+/// `show()` must stay unconditional: a missing, unreadable or outdated store is
+/// a normal state, and it must never leave the application without a window.
+pub(crate) fn restore_and_show(app: &AppHandle) {
     let Some(window) = app.get_webview_window("main") else {
         return;
     };
-    let Some(saved) = read_saved_size(app) else {
-        return;
-    };
-    let size = clamp_dimensions(saved, current_work_area_limit(&window));
-    if window
-        .set_size(LogicalSize::new(size.width, size.height))
-        .is_ok()
-    {
-        let _ = window.center();
-    }
+    let size = startup_size(
+        read_saved_size(app),
+        current_work_area_limit(&window),
+        current_size(&window),
+    );
+    if let Some(size) = size {
+        // The window is not visible yet, so resizing and recentring cannot be
+        // observed. Resizing keeps the top-left corner, so the window has to be
+        // centred again afterwards.
+        if window
+            .set_size(LogicalSize::new(size.width, size.height))
+            .is_ok()
+        {
+            let _ = window.center();
+        }
+    }
+    let _ = window.show();
+}
+
+/// The size to apply at startup, or `None` to keep the configured size.
+fn startup_size(
+    saved: Option<Dimensions>,
+    limit: Option<Dimensions>,
+    current: Option<Dimensions>,
+) -> Option<Dimensions> {
+    let saved = saved?;
+    let size = clamp_dimensions(saved, limit);
+    // Re-applying the size the window was created with would still emit a
+    // resize and relayout the webview on every launch, so skip it.
+    if current == Some(size) {
+        return None;
+    }
+    Some(size)
 }

 /// Track normal sizes and flush when the main window closes or the app exits.
@@ -186,6 +218,11 @@
         .map(|root| root.join(STORE_FILE))
 }

+fn current_size(window: &WebviewWindow) -> Option<Dimensions> {
+    let scale = window.scale_factor().ok()?;
+    logical_size_from_physical(window.inner_size().ok()?, scale)
+}
+
 fn current_work_area_limit(window: &WebviewWindow) -> Option<Dimensions> {
     let monitor = window
         .current_monitor()
@@ -327,14 +364,98 @@
     }

     #[test]
-    fn work_area_uses_logical_pixels_and_rejects_bad_scale_factors() {
-        assert_eq!(
-            logical_work_area_limit(PhysicalSize::new(1920, 1040), 1.5),
+    fn missing_or_invalid_saved_size_keeps_the_configured_size() {
+        // Every branch that returns `None` must still end in `show()`, so the
+        // window is created with the configured size instead of staying hidden.
+        let configured = Some(Dimensions {
+            width: 1080,
+            height: 760,
+        });
+        assert_eq!(startup_size(None, None, configured), None);
+        assert_eq!(
+            startup_size(
+                decode_saved_size(r#"{"schemaVersion":9,"width":900,"height":700}"#),
+                None,
+                configured
+            ),
+            None
+        );
+    }
+
+    #[test]
+    fn startup_skips_the_resize_when_the_window_already_has_that_size() {
+        let saved = Some(Dimensions {
+            width: 1200,
+            height: 800,
+        });
+        assert_eq!(startup_size(saved, None, saved), None);
+        assert_eq!(
+            startup_size(
+                saved,
+                Some(Dimensions {
+                    width: 1920,
+                    height: 1080
+                }),
+                Some(Dimensions {
+                    width: 1280,
+                    height: 900
+                })
+            ),
+            Some(Dimensions {
+                width: 1200,
+                height: 800
+            })
+        );
+    }
+
+    #[test]
+    fn startup_applies_the_saved_size_clamped_to_the_work_area() {
+        assert_eq!(
+            startup_size(
+                Some(Dimensions {
+                    width: 2400,
+                    height: 1500
+                }),
+                Some(Dimensions {
+                    width: 1280,
+                    height: 693
+                }),
+                Some(Dimensions {
+                    width: 1080,
+                    height: 760
+                })
+            ),
             Some(Dimensions {
                 width: 1280,
                 height: 693
             })
         );
+        // An unknown work area (no monitor reported) still respects the limits.
+        assert_eq!(
+            startup_size(
+                Some(Dimensions {
+                    width: 10,
+                    height: 10
+                }),
+                None,
+                None
+            ),
+            Some(Dimensions {
+                width: MIN_WIDTH,
+                height: MIN_HEIGHT
+            })
+        );
+    }
+
+    #[test]
+    fn work_area_uses_logical_pixels_and_rejects_bad_scale_factors() {
+        assert_eq!(
+            logical_work_area_limit(PhysicalSize::new(1920, 1040), 1.5),
+            Some(Dimensions {
+                width: 1280,
+                height: 693
+            })
+        );
         assert_eq!(
             logical_work_area_limit(PhysicalSize::new(1920, 1040), 0.0),
             None
--- base/src-tauri/tauri.ai.conf.json
+++ head/src-tauri/tauri.ai.conf.json
@@ -15,7 +15,8 @@
         "minWidth": 640,
         "minHeight": 480,
         "center": true,
-        "decorations": false
+        "decorations": false,
+        "visible": false
       }
     ]
   }
--- base/src-tauri/tauri.android.conf.json
+++ head/src-tauri/tauri.android.conf.json
@@ -5,7 +5,8 @@
     "windows": [
       {
         "label": "main",
-        "title": "SeLis"
+        "title": "SeLis",
+        "visible": true
       }
     ]
   },
--- base/src-tauri/tauri.conf.json
+++ head/src-tauri/tauri.conf.json
@@ -18,7 +18,8 @@
         "minWidth": 640,
         "minHeight": 480,
         "center": true,
-        "decorations": false
+        "decorations": false,
+        "visible": false
       }
     ],
     "security": {

```

- 生成产物（本轮已由 `.gitignore` 过滤，未进入变更清单）：(none)

## 8. 边界与局限

- 本任务未修改 `pyproject.toml`、`agent_runtime/` 或已锁定规格文件；v1 `agent/` 已退役。所有读取均通过 `git -C /home/herenfor/test/epub-read archive cc1c9e7`。
- 未执行 `git commit` / `git push`；未运行旧版全量慢速 pytest；未运行 `pi` 双臂对比。
- 这是单次单边实网运行，模型输出存在随机性，不能据此推断跨臂胜负或未运行轮次。
- L1 的 cargo 测试在基线树和最终树上分别执行：baseline failures=4, new failures=0。baseline failures 与沙箱环境/基线有关，不作为候选回归；new_failures 为空表示候选没有引入新的 Rust 测试失败。window_state 定向测试与 tsc/vitest/configs 一并记录。
- 本轮预热门基线失败 4 个：`linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe`、`linked_library::library_location::tests::location_move_unifies_named_legacy_export_staging_and_missing_drive`、`linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input`、`save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early`。其中 `library_location...` 是相对上一轮多出的基线失败，仍属于基线/环境差异，不是本次候选引入。
- 盲审是无盘、无作者历史的只读视图；它只能看到候选树与 unified diff，不证明修复语义一定正确。
