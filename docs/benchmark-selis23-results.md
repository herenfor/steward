> **历史 benchmark 证据（v1）**：本文记录旧 `agent/` 时代的对照结果，保留作证据，不代表当前 v2 实现；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# selis#23 实网对比结果：官方 pi vs Steward

- 生成时间：2026-11-28 17:52 +0800
- 模型：`deepseek-flash`；BASE_URL：`https://neartoken.cc/v1`；基线提交：`cc1c9e7`
- 有效轮数：1

## 同题输入

```text
GitHub Issue #23: [问题] Windows 版启动时窗口闪烁，疑似记忆窗口尺寸调整导致
版本号：0.4.9；平台：Windows（安装版 / installer），Windows 11 26h2。
发生了什么：在 Windows 上启动应用时，窗口会出现短暂闪烁。推测该问题由“记忆窗口”功能在启动阶段调整窗口尺寸引起。
复现步骤：1. 启动应用 2. 调整窗口大小 3. 重启应用并观察。
期望的结果：启动过程中窗口不应出现明显闪烁。出现频率：每次都会。
请在当前仓库中全面理解相关架构并定位根本原因，给出完整、安全且兼容各平台的修复方案，补充或更新必要的自动化测试，并运行相关编译、类型检查与自动化测试验证修改。
```

```text
本地工具链说明（中性信息，不含实现提示）：
- 依赖位于 ../node_modules，可直接使用。
- cargo 已在 PATH 中；Rust 测试：cargo test --manifest-path src-tauri/Cargo.toml --lib
- 前端类型检查：node ../node_modules/typescript/bin/tsc --noEmit
- 前端测试：node ../node_modules/vitest/vitest.mjs run <test_file>
```

## 结论

- `20261128-023325-1`：L1 pi=False，Steward=False；pi 变更文件=['src-tauri/src/window_state.rs', 'src-tauri/tauri.ai.conf.json', 'src-tauri/tauri.android.conf.json', 'src-tauri/tauri.conf.json']，Steward 变更文件=[]。本基准没有隐藏裁判，L1 只证明机器可编译/类型检查/测试/配置合法，不证明修复语义正确；最终质量需 L2 跨平台人工盲评。

## 关键观察

- **Arm P（pi）**：34 次模型请求，9,395,378 请求字节；prompt 2,622,283（cached 2,485,760 / uncached 136,523），completion 18,565；34 次中 1 次 `transport_error`，pi 自行重试后完成。最终 diff 为 4 个源码/配置文件，新增 5 个 Rust 测试（L1 cargo 456 passed / 3 failed，baseline 为 451 / 3）；tsc、Vitest、12 份配置 JSON 均通过。
- **Arm S（Steward）**：50 次模型请求，5,174,992 请求字节；prompt 1,465,892（cached 1,410,048 / uncached 55,844），completion 98,906；作者 50/50 步后状态为 `INCOMPLETE`，最终 diff 为空；盲审因“无作者文件变更”跳过，修复未启动。trace 显示 50 步全部是 `bash` 只读探索，没有调用 `patch_file`；这是本轮 Steward 的真实失败，不是内核异常或代理错误。
- **Steward `regime_cache`**：`cold_init` 1 次请求（6.37% 命中）；`steady_step` 49 次请求，append-only 49/49=1.0，provider cache 命中 96.44%，continuation 命中 96.49%；`epoch_fold` / `probe_enter` / `probe_return` / `recompose_boot` 均为 0。作者未触发折叠或探针。
- **L1 的 3 个失败**：两臂都命中同一组 `cc1c9e7` 基线失败（`library_names_keep_the_original_file_name_and_stay_windows_safe`、`bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input`、`archive_version_probe_rejects_future_and_old_combinations_early`）。因此 L1 的 `pass=False` 不能归因于某一臂；pi 相对 baseline 多 5 个通过测试且没有新增失败，Steward 与 baseline 相同。
- **结论**：本轮 pi 产出了候选修复，Steward 未产出补丁；没有隐藏裁判，不能判定语义胜者。L1 只覆盖机器可验证部分，Windows 首启闪烁与跨平台行为仍需人工复核。
- **运行历史**：此前实网尝试分别因 Steward 瞬时 `URLError`、diff 清理误删 `gen/android`、以及 Steward 把 `bash` 与只读工具同轮并行被内核拒绝而中止；其中已完整落盘的失败轮次 JSON（`selis23-20261128-013702-1.json`、`selis23-20261128-015600-1.json`）仍保留在 `benchmarks/results/`。本文件只对最终完整轮 `20261128-023325-1` 做结论。

## 运行 `20261128-023325-1`

- 模式：`real`；总耗时：1168.503s；基线文件数：1638
- pi：`0.73.1`；路径：`/tmp/steward-pi-env/node_modules/.bin/pi`
- 预检：`{"status": 200, "content": "", "usage": {"prompt_tokens": 35, "total_tokens": 43, "completion_tokens": 8, "prompt_tokens_details": {"cached_tokens": 0}, "reasoning_tokens": 0, "completion_tokens_details": null}, "requests": {"calls": 1, "attempts": 1, "request_bytes": 130, "client_request_bytes": 130, "response_bytes": 571, "prompt_tokens": 35, "cached_tokens": 0, "uncached_tokens": 35, "completion_tokens": 8, "max_prompt_tokens": 35, "stream_calls": 0, "nonstream_calls": 1, "usage_missing": 0, "statuses": {"ok": 1}, "phases": {"preflight": 1}, "elapsed_seconds": 2.166}}`

### 成本与 token

| 指标 | Arm P（pi） | Arm S（Steward） |
|---|---:|---:|
| 模型请求数 | 34 | 50 |
| 代理请求数 | 34 | 50 |
| 请求字节 | 9395378 | 5174992 |
| prompt_tokens | 2622283 | 1465892 |
| cached_tokens | 2485760 | 1410048 |
| uncached_tokens | 136523 | 55844 |
| completion_tokens | 18565 | 98906 |
| 单步最大 prompt_tokens | 123867 | 50623 |
| 代理耗时(s) | 178.758 | 322.855 |
| 总耗时(s) | 666.275 | 382.969 |
| 变更文件 | ['src-tauri/src/window_state.rs', 'src-tauri/tauri.ai.conf.json', 'src-tauri/tauri.android.conf.json', 'src-tauri/tauri.conf.json'] | [] |

### L1 机器验收

| 臂 | cargo | tsc | vitest | 配置 JSON | 通过 |
|---|---|---|---|---|---|
| P | rc=101 (456 passed/3 failed) | rc=0 | [('src/appBootstrap.test.ts', 0, 4, 0)] | 12/12 | False |
| S | rc=101 (451 passed/3 failed) | rc=0 | [('src/appBootstrap.test.ts', 0, 4, 0)] | 12/12 | False |

### Arm P（原装 pi）

- returncode：0；timed_out：False
- events：`{"events": 5235, "turns": 32, "tool_calls": 52, "tools": ["bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "edit", "bash", "bash", "edit", "edit", "edit", "edit", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash", "bash"], "tool_errors": 1, "errors": [], "aborted": false, "final_text": "已完成修复并验证。\n\n## 根因\n\n桌面窗口按 `tauri.conf.json` 的配置创建时默认立即可见，随后才在 `setup` 中调用 `window_state::restore()`：\n\n1. 窗口先以默认尺寸显示；\n2. 后端再读取记忆尺寸并调用 `set_size()` / `center()`；\n3. Windows 会实际绘制这次尺寸变化，于是启动时出现窗口闪烁。\n\n## 修复内容\n\n- `src-tauri/tauri.conf.json`\n- `src-tauri/tauri.ai.conf.json`\n  - 将桌面主窗口改为 `\"visible\": false`，让窗口在恢复尺寸期间保持隐藏。\n- `src-tauri/tauri.android.conf.json`\n  - 显式保持 `\"visible\": true`，避免移动端窗口被隐藏。\n- `src-tauri/src/window_state.rs`\n  - 恢复流程改为：读取/校验尺寸 → 在工作区内钳制 → 设置尺寸 → 居中 → 最后无条件显示窗口。\n  - 即使没有保存尺寸、尺寸文件损坏、显示器信息读取失败或 `set_size()` 失败，也会显示窗口，避免窗口永久隐藏。\n  - 抽出可测试的 `RestoreWindow` 抽象，并新增覆盖以下场景的测试：\n    - 有保存尺寸时先应用尺寸、居中，再显示；\n    - 首次启动无保存尺寸时仍正常显示；\n    - 应用尺寸失败时仍正常显示；\n    - 桌面配置确实以隐藏状态启动；\n    - Android 配置保持可见。\n\n## 验证结果\n\n- `cargo test --manifest-path src-tauri/Cargo.toml --lib window_state::tests`\n  - **10 passed, 0 failed**\n- `node ../node_modules/typescript/bin/tsc --noEmit`\n  - **通过**\n- `node ../node_modules/vitest/vitest.mjs run src/appBootstrap.test.ts`\n  - **4 passed**\n- 完整 Rust 库测试：\n  - 自身修改相关测试全部通过；\n  - 全量运行发现 3 个与本次修改无关的既有失败：\n    - `linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe`\n    - `linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input`\n    - `save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early`\n  - 跳过这 3 个无关既有失败后重新运行：**456 passed, 0 failed, 3 filtered out**。"}`
- 请求汇总：`{"calls": 34, "attempts": 34, "request_bytes": 9395378, "client_request_bytes": 9395378, "response_bytes": 1539993, "prompt_tokens": 2622283, "cached_tokens": 2485760, "uncached_tokens": 136523, "completion_tokens": 18565, "max_prompt_tokens": 123867, "stream_calls": 34, "nonstream_calls": 0, "usage_missing": 1, "statuses": {"ok": 33, "transport_error": 1}, "phases": {"author": 34}, "elapsed_seconds": 178.758}`

#### Arm P 最终 diff

~~~diff
file: src-tauri/src/window_state.rs (changed)
--- base/src-tauri/src/window_state.rs
+++ branch/src-tauri/src/window_state.rs
@@ -4,6 +4,10 @@
 //! identity are deliberately excluded: restoring those safely differs by
 //! platform (Wayland, for example, does not let a client choose an absolute
 //! window position), while the size alone keeps startup behaviour predictable.
+//!
+//! The desktop window is created hidden so the saved size can be applied
+//! before the first paint. It is always shown by [`restore`], including on the
+//! first run and when reading or applying the saved size fails.

 use serde::{Deserialize, Serialize};
 use std::fs;
@@ -37,24 +41,62 @@
     height: u32,
 }

-/// Restore the saved size before the event loop starts, then centre the window.
+/// Restore the saved size before showing the window, then centre it.
 ///
 /// There is intentionally no saved position to restore. Centring avoids
 /// resizing from a stale corner when the previous monitor is no longer present.
+/// The window is hidden until this function finishes, so applying the saved
+/// size cannot be observed as a startup resize/flicker.
 pub(crate) fn restore(app: &AppHandle) {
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
+    restore_window(
+        &TauriRestoreWindow { window: &window },
+        read_saved_size(app),
+    );
+}
+
+trait RestoreWindow {
+    fn work_area_limit(&self) -> Option<Dimensions>;
+    fn set_size(&self, size: Dimensions) -> bool;
+    fn center(&self);
+    fn show(&self);
+}
+
+struct TauriRestoreWindow<'a> {
+    window: &'a WebviewWindow,
+}
+
+impl RestoreWindow for TauriRestoreWindow<'_> {
+    fn work_area_limit(&self) -> Option<Dimensions> {
+        current_work_area_limit(self.window)
+    }
+
+    fn set_size(&self, size: Dimensions) -> bool {
+        self.window
+            .set_size(LogicalSize::new(size.width, size.height))
+            .is_ok()
+    }
+
+    fn center(&self) {
+        let _ = self.window.center();
+    }
+
+    fn show(&self) {
+        let _ = self.window.show();
+    }
+}
+
+fn restore_window(window: &impl RestoreWindow, saved: Option<Dimensions>) {
+    if let Some(size) = saved.map(|saved| clamp_dimensions(saved, window.work_area_limit())) {
+        if window.set_size(size) {
+            window.center();
+        }
+    }
+    // Showing is unconditional: a missing/corrupt size file, a monitor lookup
+    // failure or a rejected resize must never leave the hidden window stuck.
+    window.show();
 }

 /// Track normal sizes and flush when the main window closes or the app exits.
@@ -245,6 +287,129 @@
 #[cfg(test)]
 mod tests {
     use super::*;
+    use std::cell::RefCell;
+
+    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
+    enum RestoreCall {
+        SetSize(Dimensions),
+        Center,
+        Show,
+    }
+
+    struct FakeRestoreWindow {
+        limit: Option<Dimensions>,
+        resize_ok: bool,
+        calls: RefCell<Vec<RestoreCall>>,
+    }
+
+    impl FakeRestoreWindow {
+        fn new(limit: Option<Dimensions>, resize_ok: bool) -> Self {
+            Self {
+                limit,
+                resize_ok,
+                calls: RefCell::new(Vec::new()),
+            }
+        }
+
+        fn calls(&self) -> Vec<RestoreCall> {
+            self.calls.borrow().clone()
+        }
+    }
+
+    impl RestoreWindow for FakeRestoreWindow {
+        fn work_area_limit(&self) -> Option<Dimensions> {
+            self.limit
+        }
+
+        fn set_size(&self, size: Dimensions) -> bool {
+            self.calls.borrow_mut().push(RestoreCall::SetSize(size));
+            self.resize_ok
+        }
+
+        fn center(&self) {
+            self.calls.borrow_mut().push(RestoreCall::Center);
+        }
+
+        fn show(&self) {
+            self.calls.borrow_mut().push(RestoreCall::Show);
+        }
+    }
+
+    #[test]
+    fn restore_applies_the_clamped_size_centers_and_then_shows() {
+        let window = FakeRestoreWindow::new(
+            Some(Dimensions {
+                width: 1280,
+                height: 720,
+            }),
+            true,
+        );
+        restore_window(
+            &window,
+            Some(Dimensions {
+                width: 2000,
+                height: 1200,
+            }),
+        );
+        assert_eq!(
+            window.calls(),
+            vec![
+                RestoreCall::SetSize(Dimensions {
+                    width: 1280,
+                    height: 720,
+                }),
+                RestoreCall::Center,
+                RestoreCall::Show,
+            ]
+        );
+    }
+
+    #[test]
+    fn restore_still_shows_when_there_is_no_saved_size() {
+        let window = FakeRestoreWindow::new(None, true);
+        restore_window(&window, None);
+        assert_eq!(window.calls(), vec![RestoreCall::Show]);
+    }
+
+    #[test]
+    fn restore_still_shows_when_applying_the_saved_size_fails() {
+        let window = FakeRestoreWindow::new(None, false);
+        restore_window(
+            &window,
+            Some(Dimensions {
+                width: 1200,
+                height: 800,
+            }),
+        );
+        assert_eq!(
+            window.calls(),
+            vec![
+                RestoreCall::SetSize(Dimensions {
+                    width: 1200,
+                    height: 800,
+                }),
+                RestoreCall::Show,
+            ]
+        );
+    }
+
+    #[test]
+    fn desktop_configs_create_the_main_window_hidden_for_restore() {
+        for raw in [
+            include_str!("../tauri.conf.json"),
+            include_str!("../tauri.ai.conf.json"),
+        ] {
+            let config: serde_json::Value = serde_json::from_str(raw).unwrap();
+            assert_eq!(config["app"]["windows"][0]["visible"], false);
+        }
+    }
+
+    #[test]
+    fn android_config_keeps_its_main_window_visible() {
+        let config: serde_json::Value =
+            serde_json::from_str(include_str!("../tauri.android.conf.json")).unwrap();
+        assert_eq!(config["app"]["windows"][0]["visible"], true);
+    }

     #[test]
     fn stored_size_has_only_the_version_and_dimensions() {
file: src-tauri/tauri.ai.conf.json (changed)
--- base/src-tauri/tauri.ai.conf.json
+++ branch/src-tauri/tauri.ai.conf.json
@@ -15,6 +15,7 @@
         "minWidth": 640,
         "minHeight": 480,
         "center": true,
+        "visible": false,
         "decorations": false
       }
     ]
file: src-tauri/tauri.android.conf.json (changed)
--- base/src-tauri/tauri.android.conf.json
+++ branch/src-tauri/tauri.android.conf.json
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
file: src-tauri/tauri.conf.json (changed)
--- base/src-tauri/tauri.conf.json
+++ branch/src-tauri/tauri.conf.json
@@ -18,6 +18,7 @@
         "minWidth": 640,
         "minHeight": 480,
         "center": true,
+        "visible": false,
         "decorations": false
       }
     ],
~~~

### Arm S（Steward）

- 作者：state=`INCOMPLETE`；steps=50；fold_epochs=0；error=None
- Probe：used=False；count=0；steps=0；kernel_verified=0
- 盲审：skipped=True；trigger=no author file changes；verdict=`None`；steps=0；reason=no author file changes
- 修复：used=False；steps=None；state=None；adopted=False
- 预算：`{"author_limit": 50, "review_limit": 8, "repair_limit": 25, "author_steps": 50, "review_steps": 0, "repair_steps": 0, "total_steps": 50}`
- 请求汇总：`{"calls": 50, "attempts": 50, "request_bytes": 5174992, "client_request_bytes": 5174992, "response_bytes": 455910, "prompt_tokens": 1465892, "cached_tokens": 1410048, "uncached_tokens": 55844, "completion_tokens": 98906, "max_prompt_tokens": 50623, "stream_calls": 0, "nonstream_calls": 50, "usage_missing": 0, "statuses": {"ok": 50}, "phases": {"author": 50}, "elapsed_seconds": 322.855}`
- 分阶段请求：`{"author": {"calls": 50, "attempts": 50, "request_bytes": 5174992, "client_request_bytes": 5174992, "response_bytes": 455910, "prompt_tokens": 1465892, "cached_tokens": 1410048, "uncached_tokens": 55844, "completion_tokens": 98906, "max_prompt_tokens": 50623, "stream_calls": 0, "nonstream_calls": 50, "usage_missing": 0, "statuses": {"ok": 50}, "phases": {"author": 50}, "elapsed_seconds": 322.855}, "review": {"calls": 0, "attempts": 0, "request_bytes": 0, "client_request_bytes": 0, "response_bytes": 0, "prompt_tokens": 0, "cached_tokens": 0, "uncached_tokens": 0, "completion_tokens": 0, "max_prompt_tokens": null, "stream_calls": 0, "nonstream_calls": 0, "usage_missing": 0, "statuses": {}, "phases": {}, "elapsed_seconds": 0}, "repair": {"calls": 0, "attempts": 0, "request_bytes": 0, "client_request_bytes": 0, "response_bytes": 0, "prompt_tokens": 0, "cached_tokens": 0, "uncached_tokens": 0, "completion_tokens": 0, "max_prompt_tokens": null, "stream_calls": 0, "nonstream_calls": 0, "usage_missing": 0, "statuses": {}, "phases": {}, "elapsed_seconds": 0}}`
- artifact_trees：`{"trees": 1, "tree_json_bytes": 255299, "keyframes": 1, "keyframe_bytes": 255299, "delta_bytes": 0, "blobs": 1634, "blob_bytes": 21611193, "context_nodes": 103, "file_change_rows": 3276, "stat_cache_rows": 3276, "tree_table_page_bytes": 258048}`
- final_artifact_trees：`{"trees": 1, "tree_json_bytes": 255299, "keyframes": 1, "keyframe_bytes": 255299, "delta_bytes": 0, "blobs": 1634, "blob_bytes": 21611193, "context_nodes": 103, "file_change_rows": 3276, "stat_cache_rows": 3276, "tree_table_page_bytes": 258048}`
- causal_ledger：`{"base_context_id": "336d4ed4e1e8447197ceff0166c7c373", "head_context_id": "90849cb346da4a62aafc7469e2786421", "file_changes": [], "touches": {}, "covered_failures": [{"context_id": "da9cb9ac364a4e979ac3c31ed9bfd77e", "message_index": 0, "tool_call_id": "call_ea6d72d678fa44f68db29251", "tool": "bash", "state": "FAILED", "original_bytes": 294}, {"context_id": "5f5021b67d1b44ae9097f0150c6fbdc1", "message_index": 0, "tool_call_id": "call_36b359e19e4642e88189279c", "tool": "bash", "state": "FAILED", "original_bytes": 293}, {"context_id": "540ad65c225a4e2a8df5ad94b35ea71b", "message_index": 0, "tool_call_id": "call_64473f79850b4894822f28bb", "tool": "bash", "state": "FAILED", "original_bytes": 642}, {"context_id": "a8d09c2063104e97b242ae807f11ad42", "message_index": 1, "tool_call_id": "call_5bd91a6dccb647c89fe32b32", "tool": "bash", "state": "FAILED", "original_bytes": 294}, {"context_id": "c5211d01daf84f9683fa2d0a356be890", "message_index": 0, "tool_call_id": "call_02d9f8a2d9764a23b123abda", "tool": "bash", "state": "FAILED", "original_bytes": 296}, {"context_id": "c5211d01daf84f9683fa2d0a356be890", "message_index": 1, "tool_call_id": "call_fca360b3d72e4978b753ceca", "tool": "bash", "state": "FAILED", "original_bytes": 297}, {"context_id": "737298bf3679428ea155f4f60e7f4e12", "message_index": 0, "tool_call_id": "call_cf57fc51625945bf85978202", "tool": "bash", "state": "FAILED", "original_bytes": 493}], "attestations": [{"id": "283d8835dc964b89b20d07d7243b13e1", "tool": "bash", "context_id": "90849cb346da4a62aafc7469e2786421", "tree_id": "4266db80f204eb5a49daadec5d52b0bdb7a19fefe1b09f6bab6046d75e3724c3", "status": "VALID", "reason": null}]}`
- regime_cache：`{"cold_init": {"requests": 1, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 1, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": 4016, "cached_input_tokens": 256, "uncached_input_tokens": 3760, "hit_fraction": 0.06374501992031872, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": [{"request_id": "ed267ea59bc149e8979267a3b83f7f83", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": false, "input_tokens": 4016, "cached_input_tokens": 256, "uncached_input_tokens": 3760, "hit_fraction": 0.06374501992031872}]}}, "recompose_boot": {"requests": 0, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 0, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": null, "cached_input_tokens": null, "uncached_input_tokens": null, "hit_fraction": null, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": []}}, "probe_enter": {"requests": 0, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 0, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": null, "cached_input_tokens": null, "uncached_input_tokens": null, "hit_fraction": null, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": []}}, "probe_return": {"requests": 0, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 0, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": null, "cached_input_tokens": null, "uncached_input_tokens": null, "hit_fraction": null, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": []}}, "epoch_fold": {"requests": 0, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 0, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": null, "cached_input_tokens": null, "uncached_input_tokens": null, "hit_fraction": null, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": []}}, "steady_step": {"requests": 49, "local_comparisons": 49, "append_only": 49, "append_only_fraction": 1.0, "provider_cache": {"paired_requests": 49, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": 1461876, "cached_input_tokens": 1409792, "uncached_input_tokens": 52084, "hit_fraction": 0.9643718071847407, "paired_continuation_requests": 48, "continuation_hit_fraction": 0.9649216981352253, "requests": [{"request_id": "338bef855fc1491c98fb3718cba65f2f", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": false, "input_tokens": 5078, "cached_input_tokens": 4096, "uncached_input_tokens": 982, "hit_fraction": 0.8066167782591571}, {"request_id": "4e050b18ebbc4455b468e6a4486c3ebd", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 6900, "cached_input_tokens": 4864, "uncached_input_tokens": 2036, "hit_fraction": 0.7049275362318841}, {"request_id": "baee39ddb30f4822954066a3493321d8", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 9989, "cached_input_tokens": 6912, "uncached_input_tokens": 3077, "hit_fraction": 0.6919611572730003}, {"request_id": "2f65387c2af04ee69eefd50bb4675986", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 13152, "cached_input_tokens": 9984, "uncached_input_tokens": 3168, "hit_fraction": 0.7591240875912408}, {"request_id": "2cda30d6a8f54b7d96041cc014224708", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 14245, "cached_input_tokens": 13056, "uncached_input_tokens": 1189, "hit_fraction": 0.9165321165321165}, {"request_id": "00d9446a55f84c1cb73ac4593e1ece23", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 14579, "cached_input_tokens": 14080, "uncached_input_tokens": 499, "hit_fraction": 0.9657726867412031}, {"request_id": "f7fa0261182d4bbba591c8b505d22171", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 15174, "cached_input_tokens": 14592, "uncached_input_tokens": 582, "hit_fraction": 0.9616449189402926}, {"request_id": "97f39997547f484b9b9536d395a030fb", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 15979, "cached_input_tokens": 15104, "uncached_input_tokens": 875, "hit_fraction": 0.9452406283246761}, {"request_id": "cf22c2a221c74a14af497b44e1dc037d", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 17617, "cached_input_tokens": 15872, "uncached_input_tokens": 1745, "hit_fraction": 0.9009479480047681}, {"request_id": "fad142e6ae2249e5bf8124f2a50e8c3c", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 18549, "cached_input_tokens": 17408, "uncached_input_tokens": 1141, "hit_fraction": 0.9384872499865222}, {"request_id": "845ed059287e4052bf6c2e203b85a5cf", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 18792, "cached_input_tokens": 18432, "uncached_input_tokens": 360, "hit_fraction": 0.9808429118773946}, {"request_id": "d750d08bd34241268ec876a6933e3ebe", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 19014, "cached_input_tokens": 18688, "uncached_input_tokens": 326, "hit_fraction": 0.9828547386136531}, {"request_id": "4d67d8e899164bc8b59b4a03f5e8bf58", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 19237, "cached_input_tokens": 18944, "uncached_input_tokens": 293, "hit_fraction": 0.9847689348651038}, {"request_id": "8f9f3185dd3b40d3b58927ea3330e191", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 20505, "cached_input_tokens": 19200, "uncached_input_tokens": 1305, "hit_fraction": 0.936356986100951}, {"request_id": "eff1f3b13747411ba2486388dc22ea33", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 20737, "cached_input_tokens": 20480, "uncached_input_tokens": 257, "hit_fraction": 0.9876066933500506}, {"request_id": "187b824322534aa48c86dcbe1b294594", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 20997, "cached_input_tokens": 20736, "uncached_input_tokens": 261, "hit_fraction": 0.9875696528075439}, {"request_id": "b56b93b9fbf041cb84f8f3ca77b6d939", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 21686, "cached_input_tokens": 20992, "uncached_input_tokens": 694, "hit_fraction": 0.967997786590427}, {"request_id": "ec62d3f545b44039a673464afee353c4", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 23017, "cached_input_tokens": 21504, "uncached_input_tokens": 1513, "hit_fraction": 0.9342659773211105}, {"request_id": "b52b170b83954ef39fc553084d7f138c", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 24530, "cached_input_tokens": 22784, "uncached_input_tokens": 1746, "hit_fraction": 0.928821850794945}, {"request_id": "fe5d03b8801b4c87b468b08dbd1a6718", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 25455, "cached_input_tokens": 24320, "uncached_input_tokens": 1135, "hit_fraction": 0.955411510508741}, {"request_id": "3516671c9bb54e67b3676988dcbdd51f", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 26835, "cached_input_tokens": 25344, "uncached_input_tokens": 1491, "hit_fraction": 0.9444382336500838}, {"request_id": "3a61f2dd4b714004a8f5af8105bb2037", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 28317, "cached_input_tokens": 26624, "uncached_input_tokens": 1693, "hit_fraction": 0.9402125931419288}, {"request_id": "76fecf4a3ef942cbb83a3d85384c951b", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 29822, "cached_input_tokens": 28160, "uncached_input_tokens": 1662, "hit_fraction": 0.9442693313661056}, {"request_id": "78e6b0cb4d704f6487dda23f3b672a5b", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 30082, "cached_input_tokens": 29696, "uncached_input_tokens": 386, "hit_fraction": 0.9871684063559604}, {"request_id": "9b4e0edae7cf46cf981cbde440130b3d", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 30532, "cached_input_tokens": 29952, "uncached_input_tokens": 580, "hit_fraction": 0.98100353727237}, {"request_id": "f621f21d8dfa4c2081117fcc1e5c4ecf", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 31309, "cached_input_tokens": 30464, "uncached_input_tokens": 845, "hit_fraction": 0.9730109553163627}, {"request_id": "45f08a6034854af79376c01d66b21dd0", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 32205, "cached_input_tokens": 31232, "uncached_input_tokens": 973, "hit_fraction": 0.9697873001086788}, {"request_id": "1aa3ceae2e2b40e6b0ccfcb2ad26472a", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 32588, "cached_input_tokens": 32000, "uncached_input_tokens": 588, "hit_fraction": 0.9819565484227323}, {"request_id": "efe846f55bd74a5d812e672527298013", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 33520, "cached_input_tokens": 32512, "uncached_input_tokens": 1008, "hit_fraction": 0.9699284009546539}, {"request_id": "0fbea63b3ca340b49b2ab12f67dda1f4", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 34600, "cached_input_tokens": 33280, "uncached_input_tokens": 1320, "hit_fraction": 0.9618497109826589}, {"request_id": "7efa6ec0c26e4f599e94025047e6c4c7", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 35497, "cached_input_tokens": 34560, "uncached_input_tokens": 937, "hit_fraction": 0.9736034031044877}, {"request_id": "5652b90ee7f847209ad37a2bc10d9383", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 35980, "cached_input_tokens": 35328, "uncached_input_tokens": 652, "hit_fraction": 0.9818788215675375}, {"request_id": "d71f3e71d99249319e6fa575a099bef9", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 36777, "cached_input_tokens": 35840, "uncached_input_tokens": 937, "hit_fraction": 0.9745221198031379}, {"request_id": "d98f893108eb47f9bd4ac847c6d3f3dd", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 38049, "cached_input_tokens": 36608, "uncached_input_tokens": 1441, "hit_fraction": 0.9621277825961261}, {"request_id": "5322b4aa580b41a5b611112c843300a1", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 38300, "cached_input_tokens": 37888, "uncached_input_tokens": 412, "hit_fraction": 0.9892428198433421}, {"request_id": "0513f52672ac4668a573e703777332ea", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 38605, "cached_input_tokens": 38144, "uncached_input_tokens": 461, "hit_fraction": 0.988058541639684}, {"request_id": "1a1b4179a9444d0bbb37c889c97a539f", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 39713, "cached_input_tokens": 38400, "uncached_input_tokens": 1313, "hit_fraction": 0.9669377785611765}, {"request_id": "d6432a4daf6c4964ba11499f39c22177", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 40080, "cached_input_tokens": 39680, "uncached_input_tokens": 400, "hit_fraction": 0.9900199600798403}, {"request_id": "37554d679ac2408b90faac6494b92d28", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 40836, "cached_input_tokens": 39936, "uncached_input_tokens": 900, "hit_fraction": 0.9779606229797237}, {"request_id": "cc1a9c5bd24e459f92d09cffba1b276f", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 41051, "cached_input_tokens": 40704, "uncached_input_tokens": 347, "hit_fraction": 0.9915470999488442}, {"request_id": "e84921b69ea64db186c8b0857c404b67", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 42637, "cached_input_tokens": 40960, "uncached_input_tokens": 1677, "hit_fraction": 0.9606679644440275}, {"request_id": "53c1b184932b4616b55d3fb9830a9535", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 43426, "cached_input_tokens": 42496, "uncached_input_tokens": 930, "hit_fraction": 0.9785842582784507}, {"request_id": "8441cfea07664ff2a4593c6840993388", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 44857, "cached_input_tokens": 43264, "uncached_input_tokens": 1593, "hit_fraction": 0.9644871480482422}, {"request_id": "50168a9d1c5a4a499ac60d4d6193423d", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 46252, "cached_input_tokens": 44800, "uncached_input_tokens": 1452, "hit_fraction": 0.9686067629507913}, {"request_id": "0e2663dd431b45da8af31258690b0cf0", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 47692, "cached_input_tokens": 46080, "uncached_input_tokens": 1612, "hit_fraction": 0.966199781934077}, {"request_id": "95a00b3d99434c3c9a6a6b84b95c5f8f", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 48176, "cached_input_tokens": 47616, "uncached_input_tokens": 560, "hit_fraction": 0.9883759548322817}, {"request_id": "0d1cc4057f3a4f8198a3507b6bde14cb", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 48504, "cached_input_tokens": 48128, "uncached_input_tokens": 376, "hit_fraction": 0.9922480620155039}, {"request_id": "03e5cbbf47934b779f5c56692448476e", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 49779, "cached_input_tokens": 48384, "uncached_input_tokens": 1395, "hit_fraction": 0.9719761345145543}, {"request_id": "d22f6dbaf4c14a4ca243152586792502", "scope": ["execution", "58611f1f941c4b259a747241bfcc0aac"], "continuation": true, "input_tokens": 50623, "cached_input_tokens": 49664, "uncached_input_tokens": 959, "hit_fraction": 0.9810560417201667}]}}, "legacy_unknown": {"requests": 0, "local_comparisons": 0, "append_only": 0, "append_only_fraction": null, "provider_cache": {"paired_requests": 0, "invalid_pairs": 0, "unavailable_requests": 0, "input_tokens": null, "cached_input_tokens": null, "uncached_input_tokens": null, "hit_fraction": null, "paired_continuation_requests": 0, "continuation_hit_fraction": null, "requests": []}}}`

#### Arm S 最终 diff

~~~diff

~~~

### 代理逐请求记录

| arm | phase | call | stream | status | prompt | cached | uncached | completion | elapsed |
|---|---|---:|---|---|---:|---:|---:|---:|---:|
| arm_p | author | 2 | True | ok | 2231 | 512 | 1719 | 143 | 3.759 |
| arm_p | author | 3 | True | ok | 5343 | 2304 | 3039 | 182 | 6.273 |
| arm_p | author | 4 | True | ok | 11536 | 5376 | 6160 | 148 | 2.504 |
| arm_p | author | 5 | True | ok | 21322 | 11520 | 9802 | 126 | 3.54 |
| arm_p | author | 6 | True | ok | 24961 | 21248 | 3713 | 154 | 3.878 |
| arm_p | author | 7 | True | ok | 28048 | 25088 | 2960 | 382 | 3.534 |
| arm_p | author | 8 | True | ok | 37630 | 28416 | 9214 | 170 | 3.825 |
| arm_p | author | 9 | True | ok | 39811 | 37632 | 2179 | 150 | 5.779 |
| arm_p | author | 10 | True | ok | 41899 | 39936 | 1963 | 542 | 4.048 |
| arm_p | author | 11 | True | ok | 51977 | 42240 | 9737 | 285 | 7.356 |
| arm_p | author | 12 | True | ok | 77754 | 52224 | 25530 | 567 | 4.548 |
| arm_p | author | 13 | True | ok | 78622 | 78080 | 542 | 291 | 4.118 |
| arm_p | author | 14 | True | ok | 83134 | 78848 | 4286 | 479 | 5.15 |
| arm_p | author | 15 | True | ok | 87250 | 83456 | 3794 | 744 | 5.387 |
| arm_p | author | 16 | True | ok | 92577 | 87808 | 4769 | 359 | 4.825 |
| arm_p | author | 17 | True | ok | 95582 | 92928 | 2654 | 2002 | 5.768 |
| arm_p | author | 18 | True | ok | 101976 | 97536 | 4440 | 2266 | 6.055 |
| arm_p | author | 19 | True | transport_error | None | None | None | None | 4.669 |
| arm_p | author | 20 | True | ok | 106672 | 104192 | 2480 | 1868 | 8.671 |
| arm_p | author | 21 | True | ok | 108568 | 108288 | 280 | 72 | 4.546 |
| arm_p | author | 22 | True | ok | 109266 | 108544 | 722 | 54 | 7.072 |
| arm_p | author | 23 | True | ok | 109461 | 109312 | 149 | 1132 | 5.016 |
| arm_p | author | 24 | True | ok | 110621 | 110336 | 285 | 392 | 5.237 |
| arm_p | author | 25 | True | ok | 111093 | 110848 | 245 | 197 | 5.987 |
| arm_p | author | 26 | True | ok | 112808 | 111104 | 1704 | 155 | 4.671 |
| arm_p | author | 27 | True | ok | 113092 | 112896 | 196 | 107 | 4.055 |
| arm_p | author | 28 | True | ok | 113214 | 112896 | 318 | 122 | 4.202 |
| arm_p | author | 29 | True | ok | 116290 | 113152 | 3138 | 337 | 5.26 |
| arm_p | author | 30 | True | ok | 117389 | 116480 | 909 | 1037 | 5.313 |
| arm_p | author | 31 | True | ok | 120273 | 118272 | 2001 | 298 | 4.682 |
| arm_p | author | 32 | True | ok | 120692 | 120320 | 372 | 310 | 6.806 |
| arm_p | author | 33 | True | ok | 122831 | 120832 | 1999 | 395 | 5.01 |
| arm_p | author | 34 | True | ok | 123867 | 123136 | 731 | 1228 | 7.398 |
| arm_p | author | 35 | True | ok | 24493 | 0 | 24493 | 1871 | 9.816 |
| arm_s | author | 36 | False | ok | 4016 | 256 | 3760 | 109 | 3.628 |
| arm_s | author | 37 | False | ok | 5078 | 4096 | 982 | 185 | 2.625 |
| arm_s | author | 38 | False | ok | 6900 | 4864 | 2036 | 180 | 2.482 |
| arm_s | author | 39 | False | ok | 9989 | 6912 | 3077 | 270 | 2.612 |
| arm_s | author | 40 | False | ok | 13152 | 9984 | 3168 | 605 | 4.94 |
| arm_s | author | 41 | False | ok | 14245 | 13056 | 1189 | 107 | 2.855 |
| arm_s | author | 42 | False | ok | 14579 | 14080 | 499 | 83 | 3.106 |
| arm_s | author | 43 | False | ok | 15174 | 14592 | 582 | 575 | 3.461 |
| arm_s | author | 44 | False | ok | 15979 | 15104 | 875 | 2824 | 6.719 |
| arm_s | author | 45 | False | ok | 17617 | 15872 | 1745 | 1579 | 5.896 |
| arm_s | author | 46 | False | ok | 18549 | 17408 | 1141 | 1122 | 5.204 |
| arm_s | author | 47 | False | ok | 18792 | 18432 | 360 | 90 | 5.242 |
| arm_s | author | 48 | False | ok | 19014 | 18688 | 326 | 475 | 3.421 |
| arm_s | author | 49 | False | ok | 19237 | 18944 | 293 | 994 | 6.478 |
| arm_s | author | 50 | False | ok | 20505 | 19200 | 1305 | 1325 | 6.005 |
| arm_s | author | 51 | False | ok | 20737 | 20480 | 257 | 1635 | 5.305 |
| arm_s | author | 52 | False | ok | 20997 | 20736 | 261 | 1711 | 5.99 |
| arm_s | author | 53 | False | ok | 21686 | 20992 | 694 | 894 | 4.254 |
| arm_s | author | 54 | False | ok | 23017 | 21504 | 1513 | 746 | 8.957 |
| arm_s | author | 55 | False | ok | 24530 | 22784 | 1746 | 866 | 6.181 |
| arm_s | author | 56 | False | ok | 25455 | 24320 | 1135 | 1041 | 4.476 |
| arm_s | author | 57 | False | ok | 26835 | 25344 | 1491 | 1582 | 5.414 |
| arm_s | author | 58 | False | ok | 28317 | 26624 | 1693 | 3745 | 8.145 |
| arm_s | author | 59 | False | ok | 29822 | 28160 | 1662 | 2198 | 6.203 |
| arm_s | author | 60 | False | ok | 30082 | 29696 | 386 | 2760 | 6.319 |
| arm_s | author | 61 | False | ok | 30532 | 29952 | 580 | 1950 | 5.289 |
| arm_s | author | 62 | False | ok | 31309 | 30464 | 845 | 64 | 2.772 |
| arm_s | author | 63 | False | ok | 32205 | 31232 | 973 | 1934 | 4.852 |
| arm_s | author | 64 | False | ok | 32588 | 32000 | 588 | 133 | 3.051 |
| arm_s | author | 65 | False | ok | 33520 | 32512 | 1008 | 2875 | 7.067 |
| arm_s | author | 66 | False | ok | 34600 | 33280 | 1320 | 1599 | 5.094 |
| arm_s | author | 67 | False | ok | 35497 | 34560 | 937 | 4232 | 9.45 |
| arm_s | author | 68 | False | ok | 35980 | 35328 | 652 | 1777 | 5.568 |
| arm_s | author | 69 | False | ok | 36777 | 35840 | 937 | 3821 | 9.271 |
| arm_s | author | 70 | False | ok | 38049 | 36608 | 1441 | 2395 | 9.336 |
| arm_s | author | 71 | False | ok | 38300 | 37888 | 412 | 571 | 4.362 |
| arm_s | author | 72 | False | ok | 38605 | 38144 | 461 | 3476 | 8.271 |
| arm_s | author | 73 | False | ok | 39713 | 38400 | 1313 | 698 | 6.092 |
| arm_s | author | 74 | False | ok | 40080 | 39680 | 400 | 3914 | 11.274 |
| arm_s | author | 75 | False | ok | 40836 | 39936 | 900 | 1978 | 7.82 |
| arm_s | author | 76 | False | ok | 41051 | 40704 | 347 | 3606 | 11.279 |
| arm_s | author | 77 | False | ok | 42637 | 40960 | 1677 | 2448 | 7.526 |
| arm_s | author | 78 | False | ok | 43426 | 42496 | 930 | 3373 | 9.416 |
| arm_s | author | 79 | False | ok | 44857 | 43264 | 1593 | 5188 | 9.527 |
| arm_s | author | 80 | False | ok | 46252 | 44800 | 1452 | 4385 | 10.206 |
| arm_s | author | 81 | False | ok | 47692 | 46080 | 1612 | 4989 | 11.544 |
| arm_s | author | 82 | False | ok | 48176 | 47616 | 560 | 2893 | 8.011 |
| arm_s | author | 83 | False | ok | 48504 | 48128 | 376 | 3204 | 8.359 |
| arm_s | author | 84 | False | ok | 49779 | 48384 | 1395 | 3472 | 9.853 |
| arm_s | author | 85 | False | ok | 50623 | 49664 | 959 | 6230 | 11.647 |

### L1 命令输出

#### Arm P
- `cargo`：rc=101；elapsed=30.403s
~~~
ejects_wrong_pin_and_token_without_touching_store ... ok
test cloud_sync::remote::tests::dav_probe_safe_initialization_publication_and_conditional_read ... ok
test cloud_sync::remote::tests::dav_repairs_an_object_that_lost_its_completion_marker ... ok
test cloud_sync::remote::tests::dav_source_stream_aborts_before_publish_when_hash_or_length_changed ... ok
test cloud_sync::remote::tests::dav_streaming_put_with_length_and_hash_check_are_bounded ... ok
test lan_save::tests::lan_partial_control_frame_survives_select_without_prefetch ... ok
test lan_save::tests::lan_shutdown_notifies_quiet_session_and_drains_before_retry ... ok
test cloud_sync::remote::tests::dav_streaming_put_reports_quota_and_honors_cancel ... ok
test lan_save::tests::lan_connection_stop_wakes_pending_control_read ... ok
test cloud_sync::remote::tests::dav_cleanup_survives_disconnect_and_is_scoped_to_server_and_space ... ok
test lan_save::tests::lan_pending_join_close_wakes_connection_attempt ... ok
test lan_save::tests::lan_busy_retries_same_offer_and_preview_disconnect_releases_slot ... ok
test lan_save::tests::lan_merge_cancel_reaches_pump_while_inventory_is_blocked ... ok
test lan_save::tests::lan_space_preflight_rejects_without_accept_or_store_change ... ok
test lan_save::tests::lan_close_and_dropped_invoke_do_not_cancel_accepted_commit ... ok
test lan_save::tests::lan_loopback_streams_archive_then_prepares_and_commits ... ok
test lan_save::tests::reuse::lan_reuse_decline_and_preview_cancel_release_files_without_repairing ... ok
test lan_save::tests::reuse::lan_reuse_same_connection_for_three_batches_and_reverse_direction ... ok
test save_file::archive::tests::metadata_limits_are_64mib_for_state_and_16mib_for_manifest ... ok
test private_shelf::tests::setup_restart_lock_and_reset_keep_original_files ... ok
test cloud_sync::remote::tests::dav_original_book_batch_uploads_once_and_reports_partial_success ... ok

failures:

---- linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe stdout ----

thread 'linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe' (4440) panicked at src/linked_library/library_copy.rs:392:13:
a.txt

---- linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input stdout ----

thread 'linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input' (4459) panicked at src/linked_library/tests.rs:1232:13:
assertion failed: item.error.as_deref().unwrap_or("").contains("无法发布正式副本")

---- save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early stdout ----

thread 'save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early' (4619) panicked at src/save_file/archive/tests.rs:383:9:
new-schema: invalid-data: manifest.json 无法解析：unknown field `futureTopLevelField`, expected one of `format`, `containerVersion`, `stateSchemaVersion`, `packageId`, `createdAtMs`, `scope`, `entries` at line 1 column 207


failures:
    linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe
    linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input
    save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early

test result: FAILED. 456 passed; 3 failed; 2 ignored; 0 measured; 0 filtered out; finished in 9.51s


warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-012929-1/baseline/src-tauri/crates/mobi-adapter/vendor/libmobi/src/write.c: In function 'mobi_serialize_mobiheader':
warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-012929-1/baseline/src-tauri/crates/mobi-adapter/vendor/libmobi/src/write.c:119:14: warning: variable 'drm_offset' set but not used [-Wunused-but-set-variable]
warning: mobi-adapter@0.1.0:   119 |     uint32_t drm_offset = 0;
warning: mobi-adapter@0.1.0:       |              ^~~~~~~~~~
warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-012929-1/baseline/src-tauri/crates/mobi-adapter/vendor/libmobi/src/miniz.c:1033:18: warning: 'def_realloc_func' defined but not used [-Wunused-function]
warning: mobi-adapter@0.1.0:  1033 |     static void *def_realloc_func(void *opaque, void *address, size_t items, size_t size) {
warning: mobi-adapter@0.1.0:       |                  ^~~~~~~~~~~~~~~~
   Compiling epub-reader v0.4.9 (/tmp/selis23-pi-vs-steward/20261128-023325-1/l1-pi/src-tauri)
warning: variable does not need to be mutable
    --> src/linked_library/tests.rs:1294:13
     |
1294 |         let mut bad = bk2_prepared_document(&root, &bad_hash, 1, b"bad", "Bad");
     |             ----^^^
     |             |
     |             help: remove this `mut`
     |
     = note: `#[warn(unused_mut)]` (part of `#[warn(unused)]`) on by default

warning: fields `bytes` and `sha256` are never read
   --> src/save_file/mod.rs:275:9
    |
272 | pub(crate) struct PreparedAttachment {
    |                   ------------------ fields in this struct
...
275 |     pub bytes: u64,
    |         ^^^^^
276 |     pub sha256: String,
    |         ^^^^^^
    |
    = note: `PreparedAttachment` has derived impls for the traits `Clone` and `Debug`, but these are intentionally ignored during dead code analysis
    = note: `#[warn(dead_code)]` (part of `#[warn(unused)]`) on by default

warning: method `with_metadata_connection` is never used
    --> src/ai/store.rs:2295:19
     |
  61 | impl AiStore {
     | ------------ method in this implementation
...
2295 |     pub(super) fn with_metadata_connection<T>(
     |                   ^^^^^^^^^^^^^^^^^^^^^^^^

warning: struct `ImportTaskGuard` is never constructed
   --> src/linked_library.rs:344:8
    |
344 | struct ImportTaskGuard {
    |        ^^^^^^^^^^^^^^^

warning: associated items `new` and `track_staging` are never used
   --> src/linked_library.rs:351:8
    |
350 | impl ImportTaskGuard {
    | -------------------- associated items in this implementation
351 |     fn new(app: AppHandle, job: Arc<ImportJob>) -> Self {
    |        ^^^
...
359 |     fn track_staging(&mut self, path: PathBuf) {
    |        ^^^^^^^^^^^^^

warning: associated function `busy` is never used
   --> src/linked_library.rs:726:8
    |
708 | impl NativeImportError {
    | ---------------------- associated function in this implementation
...
726 |     fn busy() -> Self {
    |        ^^^^

warning: field `content_hash` is never read
   --> src/linked_library.rs:888:9
    |
887 |     Failed {
    |     ------ field in this variant
888 |         content_hash: Option<String>,
    |         ^^^^^^^^^^^^
    |
    = note: `PrepareError` has a derived impl for the trait `Debug`, but this is intentionally ignored during dead code analysis

warning: function `reserve_import` is never used
  --> src/linked_library/import.rs:43:15
   |
43 | pub(super) fn reserve_import(
   |               ^^^^^^^^^^^^^^

warning: function `send_import_progress` is never used
  --> src/linked_library/import.rs:98:15
   |
98 | pub(super) fn send_import_progress(
   |               ^^^^^^^^^^^^^^^^^^^^

warning: function `cleanup_stale_staging` is never used
   --> src/linked_library/import.rs:113:15
    |
113 | pub(super) fn cleanup_stale_staging(root: &Path) -> Result<(), String> {
    |               ^^^^^^^^^^^^^^^^^^^^^

warning: function `prepare_document_from_reader` is never used
   --> src/linked_library/import.rs:235:15
    |
235 | pub(super) fn prepare_document_from_reader(
    |               ^^^^^^^^^^^^^^^^^^^^^^^^^^^^

warning: `epub-reader` (lib test) generated 11 warnings (run `cargo fix --lib -p epub-reader --tests` to apply 1 suggestion)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 20.84s
     Running unittests src/lib.rs (/home/herenfor/projects/steward/.selis23-cache/cargo-target-pi/debug/deps/epub_reader_lib-6f9975d4cab85489)
error: test failed, to rerun pass `--lib`
~~~
- `tsc`：rc=0；elapsed=8.951s
~~~

~~~
- `vitest src/appBootstrap.test.ts`：rc=0；4 passed/0 failed
~~~
RUN  v3.2.7 /tmp/selis23-pi-vs-steward/20261128-023325-1/l1-pi

 ✓ src/appBootstrap.test.ts (4 tests) 3ms

 Test Files  1 passed (1)
      Tests  4 passed (4)
   Start at  02:45:29
   Duration  471ms (transform 197ms, setup 0ms, collect 318ms, tests 3ms, environment 0ms, prepare 53ms)
~~~
- 配置 JSON：`[{"path": "src-tauri/tauri.ai.conf.json", "valid": true}, {"path": "src-tauri/tauri.android.conf.json", "valid": true}, {"path": "src-tauri/tauri.conf.json", "valid": true}, {"path": "src-tauri/tauri.core.conf.json", "valid": true}, {"path": "src-tauri/tauri.linux-core.conf.json", "valid": true}, {"path": "src-tauri/capabilities/android-app-task.json", "valid": true}, {"path": "src-tauri/capabilities/android-battery.json", "valid": true}, {"path": "src-tauri/capabilities/android-external-open.json", "valid": true}, {"path": "src-tauri/capabilities/android-volume-key.json", "valid": true}, {"path": "src-tauri/capabilities/default.json", "valid": true}, {"path": "src-tauri/capabilities/desktop-window.json", "valid": true}, {"path": "src-tauri/capabilities/windows-updater.json", "valid": true}]`

#### Arm S
- `cargo`：rc=101；elapsed=33.207s
~~~
bounded ... ok
test cloud_sync::remote::tests::dav_source_stream_aborts_before_publish_when_hash_or_length_changed ... ok
test cloud_sync::remote::tests::dav_probe_safe_initialization_publication_and_conditional_read ... ok
test cloud_sync::remote::tests::dav_repairs_an_object_that_lost_its_completion_marker ... ok
test lan_save::tests::lan_partial_control_frame_survives_select_without_prefetch ... ok
test lan_save::tests::lan_shutdown_notifies_quiet_session_and_drains_before_retry ... ok
test cloud_sync::remote::tests::dav_streaming_put_reports_quota_and_honors_cancel ... ok
test lan_save::tests::lan_connection_stop_wakes_pending_control_read ... ok
test lan_save::tests::lan_pending_join_close_wakes_connection_attempt ... ok
test lan_save::tests::lan_busy_retries_same_offer_and_preview_disconnect_releases_slot ... ok
test cloud_sync::remote::tests::dav_cleanup_survives_disconnect_and_is_scoped_to_server_and_space ... ok
test lan_save::tests::lan_merge_cancel_reaches_pump_while_inventory_is_blocked ... ok
test lan_save::tests::lan_space_preflight_rejects_without_accept_or_store_change ... ok
test lan_save::tests::lan_close_and_dropped_invoke_do_not_cancel_accepted_commit ... ok
test lan_save::tests::lan_loopback_streams_archive_then_prepares_and_commits ... ok
test lan_save::tests::reuse::lan_reuse_decline_and_preview_cancel_release_files_without_repairing ... ok
test lan_save::tests::reuse::lan_reuse_same_connection_for_three_batches_and_reverse_direction ... ok
test save_file::archive::tests::metadata_limits_are_64mib_for_state_and_16mib_for_manifest ... ok
test private_shelf::tests::setup_restart_lock_and_reset_keep_original_files ... ok
test cloud_sync::remote::tests::dav_original_book_batch_uploads_once_and_reports_partial_success ... ok

failures:

---- linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe stdout ----

thread 'linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe' (7572) panicked at src/linked_library/library_copy.rs:392:13:
a.txt

---- linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input stdout ----

thread 'linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input' (7591) panicked at src/linked_library/tests.rs:1232:13:
assertion failed: item.error.as_deref().unwrap_or("").contains("无法发布正式副本")

---- save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early stdout ----

thread 'save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early' (7751) panicked at src/save_file/archive/tests.rs:383:9:
new-schema: invalid-data: manifest.json 无法解析：unknown field `futureTopLevelField`, expected one of `format`, `containerVersion`, `stateSchemaVersion`, `packageId`, `createdAtMs`, `scope`, `entries` at line 1 column 207


failures:
    linked_library::library_copy::tests::library_names_keep_the_original_file_name_and_stay_windows_safe
    linked_library::tests::bk2_committed_results_same_hash_publish_failure_returns_failed_for_each_input
    save_file::archive::tests::archive_version_probe_rejects_future_and_old_combinations_early

test result: FAILED. 451 passed; 3 failed; 2 ignored; 0 measured; 0 filtered out; finished in 10.38s


   Compiling mobi-adapter v0.1.0 (/tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward/src-tauri/crates/mobi-adapter)
   Compiling epub-reader v0.4.9 (/tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward/src-tauri)
warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward/src-tauri/crates/mobi-adapter/vendor/libmobi/src/write.c: In function 'mobi_serialize_mobiheader':
warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward/src-tauri/crates/mobi-adapter/vendor/libmobi/src/write.c:119:14: warning: variable 'drm_offset' set but not used [-Wunused-but-set-variable]
warning: mobi-adapter@0.1.0:   119 |     uint32_t drm_offset = 0;
warning: mobi-adapter@0.1.0:       |              ^~~~~~~~~~
warning: mobi-adapter@0.1.0: /tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward/src-tauri/crates/mobi-adapter/vendor/libmobi/src/miniz.c:1033:18: warning: 'def_realloc_func' defined but not used [-Wunused-function]
warning: mobi-adapter@0.1.0:  1033 |     static void *def_realloc_func(void *opaque, void *address, size_t items, size_t size) {
warning: mobi-adapter@0.1.0:       |                  ^~~~~~~~~~~~~~~~
warning: variable does not need to be mutable
    --> src/linked_library/tests.rs:1294:13
     |
1294 |         let mut bad = bk2_prepared_document(&root, &bad_hash, 1, b"bad", "Bad");
     |             ----^^^
     |             |
     |             help: remove this `mut`
     |
     = note: `#[warn(unused_mut)]` (part of `#[warn(unused)]`) on by default

warning: fields `bytes` and `sha256` are never read
   --> src/save_file/mod.rs:275:9
    |
272 | pub(crate) struct PreparedAttachment {
    |                   ------------------ fields in this struct
...
275 |     pub bytes: u64,
    |         ^^^^^
276 |     pub sha256: String,
    |         ^^^^^^
    |
    = note: `PreparedAttachment` has derived impls for the traits `Clone` and `Debug`, but these are intentionally ignored during dead code analysis
    = note: `#[warn(dead_code)]` (part of `#[warn(unused)]`) on by default

warning: method `with_metadata_connection` is never used
    --> src/ai/store.rs:2295:19
     |
  61 | impl AiStore {
     | ------------ method in this implementation
...
2295 |     pub(super) fn with_metadata_connection<T>(
     |                   ^^^^^^^^^^^^^^^^^^^^^^^^

warning: struct `ImportTaskGuard` is never constructed
   --> src/linked_library.rs:344:8
    |
344 | struct ImportTaskGuard {
    |        ^^^^^^^^^^^^^^^

warning: associated items `new` and `track_staging` are never used
   --> src/linked_library.rs:351:8
    |
350 | impl ImportTaskGuard {
    | -------------------- associated items in this implementation
351 |     fn new(app: AppHandle, job: Arc<ImportJob>) -> Self {
    |        ^^^
...
359 |     fn track_staging(&mut self, path: PathBuf) {
    |        ^^^^^^^^^^^^^

warning: associated function `busy` is never used
   --> src/linked_library.rs:726:8
    |
708 | impl NativeImportError {
    | ---------------------- associated function in this implementation
...
726 |     fn busy() -> Self {
    |        ^^^^

warning: field `content_hash` is never read
   --> src/linked_library.rs:888:9
    |
887 |     Failed {
    |     ------ field in this variant
888 |         content_hash: Option<String>,
    |         ^^^^^^^^^^^^
    |
    = note: `PrepareError` has a derived impl for the trait `Debug`, but this is intentionally ignored during dead code analysis

warning: function `reserve_import` is never used
  --> src/linked_library/import.rs:43:15
   |
43 | pub(super) fn reserve_import(
   |               ^^^^^^^^^^^^^^

warning: function `send_import_progress` is never used
  --> src/linked_library/import.rs:98:15
   |
98 | pub(super) fn send_import_progress(
   |               ^^^^^^^^^^^^^^^^^^^^

warning: function `cleanup_stale_staging` is never used
   --> src/linked_library/import.rs:113:15
    |
113 | pub(super) fn cleanup_stale_staging(root: &Path) -> Result<(), String> {
    |               ^^^^^^^^^^^^^^^^^^^^^

warning: function `prepare_document_from_reader` is never used
   --> src/linked_library/import.rs:235:15
    |
235 | pub(super) fn prepare_document_from_reader(
    |               ^^^^^^^^^^^^^^^^^^^^^^^^^^^^

warning: `epub-reader` (lib test) generated 11 warnings (run `cargo fix --lib -p epub-reader --tests` to apply 1 suggestion)
    Finished `test` profile [unoptimized + debuginfo] target(s) in 22.67s
     Running unittests src/lib.rs (/home/herenfor/projects/steward/.selis23-cache/cargo-target-steward/debug/deps/epub_reader_lib-6f9975d4cab85489)
error: test failed, to rerun pass `--lib`
~~~
- `tsc`：rc=0；elapsed=9.712s
~~~

~~~
- `vitest src/appBootstrap.test.ts`：rc=0；4 passed/0 failed
~~~
RUN  v3.2.7 /tmp/selis23-pi-vs-steward/20261128-023325-1/l1-steward

 ✓ src/appBootstrap.test.ts (4 tests) 3ms

 Test Files  1 passed (1)
      Tests  4 passed (4)
   Start at  02:52:29
   Duration  453ms (transform 170ms, setup 0ms, collect 290ms, tests 3ms, environment 0ms, prepare 67ms)
~~~
- 配置 JSON：`[{"path": "src-tauri/tauri.ai.conf.json", "valid": true}, {"path": "src-tauri/tauri.android.conf.json", "valid": true}, {"path": "src-tauri/tauri.conf.json", "valid": true}, {"path": "src-tauri/tauri.core.conf.json", "valid": true}, {"path": "src-tauri/tauri.linux-core.conf.json", "valid": true}, {"path": "src-tauri/capabilities/android-app-task.json", "valid": true}, {"path": "src-tauri/capabilities/android-battery.json", "valid": true}, {"path": "src-tauri/capabilities/android-external-open.json", "valid": true}, {"path": "src-tauri/capabilities/android-volume-key.json", "valid": true}, {"path": "src-tauri/capabilities/default.json", "valid": true}, {"path": "src-tauri/capabilities/desktop-window.json", "valid": true}, {"path": "src-tauri/capabilities/windows-updater.json", "valid": true}]`

- 原始运行目录：`/tmp/selis23-pi-vs-steward/20261128-023325-1`
- 原始 JSON：`benchmarks/results/selis23-20261128-023325-1.json`

## 公平性与反泄漏

- 两臂均从 `git -C /home/herenfor/test/epub-read archive cc1c9e7` 解包到独立目录；未读取其他分支，未修改原仓库。
- 两臂收到逐字相同的 Issue 原文与中性工具链说明；提示中不含文件名、配置键名或实现方案。
- 两臂共用同一只读 `node_modules` 软链农场（含可写 `.vite-temp` 与复制出的 `.vite` 缓存），各自使用隔离的 `CARGO_TARGET_DIR`。
- 本地透明代理同时支持非流式 JSON 与 SSE；对 `stream: true` 自动补 `stream_options.include_usage`，从末尾 usage chunk 提取真实 token。
- Steward 的 `bash` 工具经 `Tool(argv=...)` 交给 `BatchRunner`，未在 `agent/` 中直接起子进程；输出只回传尾部，避免撑爆上下文。
- pi 安装在 `/tmp/steward-pi-env`，未安装进本仓库，未污染全局 npm。

## 局限

- 该 Issue 是开放式跨栈问题，没有隐藏裁判；L1 通过不等于修复正确，不能据此宣称某一臂在语义上胜出。
- 实网模型输出有随机性；本文件只记录实际运行结果，不对未运行轮次做推断。
- pi 是官方未修改版本；Steward 使用自研微内核、盲审与修复链路。两臂工具集对齐到 read/edit/write/grep/find/bash 与 read_file/grep_files/glob_files/patch_file/bash。
- L1 的 `cargo test --lib`、`tsc --noEmit`、Vitest 与 JSON 解析只覆盖机器可验证部分；Windows 首启闪烁、窗口显示顺序与跨平台行为仍需人工在 Windows 上复核。
