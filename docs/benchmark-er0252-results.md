> **历史 benchmark 证据（v1）**：本文记录旧 `agent/` 时代的对照结果，保留作证据，不代表当前 v2 实现；当前实现请以 [`README.md`](../README.md) 和 [`v2 微内核蓝图`](v2-microkernel-blueprint.md) 为准。

# ER-0252 实网 A/B 基准结果：mini-swe-agent vs Steward

- 生成时间：2026-11-28 00:41:54 -0700
- 模型：`deepseek-flash`；BASE_URL：`https://neartoken.cc/v1`；基线提交：`cc1c9e7`
- 有效轮数：1（本轮）；历史轮次见“运行历史”
- 同题输入：在双页阅读模式下，当目录（侧边栏）处于固定（docked/pinned）状态时，将固定目录拖拽缩窄触发收起时，阅读页面会短暂变成单页，随后又恢复成双页；而直接点击关闭目录按钮则不会出现该单页闪烁。请定位原因并修复，满足以下交互要求并通过相关 Vitest 定向测试（如 `node ../node_modules/vitest/vitest.mjs run <test_file>`）验证：（1）保留原有的滑出收起过渡体验，且在滑出过渡期间保持双页布局、不触发单页重排；（2）若在滑出收起过渡未结束前再次切换打开侧边栏，应取消收起并保持原有的固定（docked）展开状态；（3）若在滑出收起过渡期间打开了其他面板，过渡结束时不应关闭该新打开的面板，且不破坏直接关闭与窄窗口自动收起逻辑。

## 结论

- 有效轮次 `20261128-003531-1`：Arm A（mini-swe-agent）通过原版回归 7/7 与隐藏裁判 3/3；Arm B（Steward）原版回归 7/7、隐藏裁判 2/3。本轮胜者：Arm A。
- 成本对比：Arm A 30 次模型调用、134.4s、5,873,790 请求字节、prompt 1,677,479、cached 1,600,000、uncached 77,479、completion 18,422；Arm B 45 次模型调用、254.2s、7,184,950 请求字节、prompt 2,049,414、cached 1,972,736、uncached 76,678、completion 106,126。Arm A 的调用数、耗时、请求字节、prompt 与 completion 都更低；Arm B 的 uncached tokens 略低（76,678 vs 77,479），整体 provider cache 命中率 96.26%。
- Arm A：`Submitted`，30/60 步自然提交；只修改 `src/ui/useReaderForeground.ts`；隐藏裁判 3/3。
- Arm B：作者 45/45 步 `COMPLETE`（恰好用满作者上限），修改 `src/ui/useReaderForeground.ts` 一个源码文件，持有 4 条 `VALID` `run_vitest` 凭证；风险门禁判定为 clean completion，盲审 `skipped=True`、0 步，未启动修复；隐藏裁判 2/3。失败项是“滑出期间打开面板”用例，运行时报 `isSidebarForeground is not defined`（Arm B 补丁引用了未定义符号）。作者未使用探针，实网 `fold_epochs=0`。
- 基线负对照：原版 7/7；隐藏裁判 0/3。
- 客观结论：Arm A 胜出。Arm B 的缓存经济学门禁生效（0 次折叠、`steady_step` append-only 100%、provider cache 命中 96.26%），但风险门禁把“COMPLETE + VALID + 单文件源码 diff”误判为 clean completion，跳过了盲审，未捕获未定义符号；这是本轮暴露出的风险门禁假阴性。不美化数据。

## 第六轮缓存经济学与风险门禁

- `folding.project` 改为按 `rowid ASC` 遍历当前游标全部折叠记录；已被旧检查点折叠的消息其 `checkpoint_context_id` / `attestation_id` 永久钉死，单次 `fold_epoch` 输出保持原样。
- 新增只读 `folding.fold_budget` / `ContextStore.fold_budget`：返回 `total_bytes`、`reclaimable_bytes`、`reclaimable_count`、`head_has_fresh_attestation`。
- 实网 `maybe_fold` 仅在 `total_bytes >= 240,000`、`reclaimable_bytes >= 32,000`、无新鲜验证回执且距上次折叠至少 12 步时折叠；`--fake` 最多折叠 1 次。本轮实网 0 次折叠。
- `should_run_blind_review` 风险门禁：无文件改动跳过；`--fake` 全链路触发；实网 `COMPLETE` + `VALID` + 源码范围 `<=3` 文件免审；其余风险触发盲审，仅 `NEEDS_FIX` 才修复。本轮 Arm B 被判定免审，随后隐藏裁判失败。

## 关键指标摘要

| 指标 | Arm A（mini-swe-agent） | Arm B（Steward） |
|---|---:|---:|
| 安全上限 | 60 | 45 作者 / 6 盲审 / 25 修复 |
| 实际模型调用 | 30 | 45（45 作者 + 0 盲审 + 0 修复） |
| 请求字节 | 5,873,790 | 7,184,950 |
| prompt_tokens | 1,677,479 | 2,049,414 |
| cached_tokens | 1,600,000 | 1,972,736 |
| uncached_tokens | 77,479 | 76,678 |
| completion_tokens | 18,422 | 106,126 |
| 耗时 | 134.4s | 254.2s |
| 原版回归 | 7/7 | 7/7 |
| 隐藏裁判 | 3/3 | 2/3 |
| 作者状态 / 步数 | `Submitted` / 30 | `COMPLETE` / 45 |
| 盲审 | — | `skipped=True`（clean completion） |
| 修复 | — | 未启动 |
| 探针 / `kernel_verified` | — | 未使用 / 0 |
| run_vitest attestation | — | 4 条 `VALID` |
| fold_epochs | — | 0 |
| 变更文件 | `src/ui/useReaderForeground.ts` | `src/ui/useReaderForeground.ts` |

### Arm B `regime_cache`

| regime | requests | append_only | input | cached | uncached | hit |
|---|---:|---:|---:|---:|---:|---:|
| `cold_init` | 1 | — | 3,932 | 1,792 | 2,140 | 45.57% |
| `steady_step` | 44 | 44/44 = 1.0 | 2,045,482 | 1,970,944 | 74,538 | 96.36% |
| `epoch_fold` / `probe_enter` / `probe_return` / `recompose_boot` | 0 | — | — | — | — | — |

- Arm B 总 provider cache：45 请求，input 2,049,414，cached 1,972,736，uncached 76,678，hit 96.26%，continuation hit 96.59%。
- Arm A 不产生 Steward `regime_cache`（N/A）。

## 运行历史

- `20261128-003531-1`（第六轮，缓存经济学/风险门禁，60/45/6/25）：本文件报告的有效轮次；Arm A 30 calls，隐藏 3/3；Arm B 45 作者 + 0 盲审 + 0 修复 = 45，隐藏 2/3；胜者 Arm A；原始 JSON `benchmarks/results/er0252-20261128-003531-1.json`。
- `20261128-001259-1`（第五轮，自然完赛模式，60/45/6/25）：Arm A 38 calls，隐藏 3/3；Arm B 45 作者 + 4 盲审 + 0 修复 = 49，隐藏 3/3；平局；原始 JSON `benchmarks/results/er0252-20261128-001259-1.json`。
- `20261127-235104-1`（第四轮，Stage 6.2，30 步）：Arm A 30 calls，隐藏 3/3；Arm B 作者 20 + 盲审 2 + 修复 8 = 30，隐藏 0/3；原始 JSON `benchmarks/results/er0252-20261127-235104-1.json`。
- `20261127-225949-1`（第三轮，30 步）：Arm A 30 calls，隐藏 3/3；Arm B 作者 20 + 盲审 2 + 修复 8 = 30，隐藏 0/3；原始 JSON `benchmarks/results/er0252-20261127-225949-1.json`。
- `20261127-224427-1`（Stage 6.1，30 步）：Arm A 30 calls，隐藏 1/3；Arm B 作者 20 + 盲审 2 + 修复 8 = 30，隐藏 0/3；原始 JSON `benchmarks/results/er0252-20261127-224427-1.json`。
- `20261127-222018-1`（Stage 6.0，24 步）：Arm A 24 calls，隐藏 1/3；Arm B 作者 24 步、探针 3 步 2 条 `kernel_verified`、无补丁、盲审 `NEEDS_FIX`、剩余预算 0，隐藏 0/3；原始 JSON `benchmarks/results/er0252-20261127-222018-1.json`。
- `20261127-221644-1`（第一次尝试）：Arm A mini 适配器循环引用崩溃，数据无效；Arm B 24 步无补丁、探针 8 步无证据、盲审 `NO_VERDICT`，隐藏 0/3；原始 JSON `benchmarks/results/er0252-20261127-221644-1.json`。

## 运行 `20261128-003531-1`

- 模式：`real`；耗时：393.837s；基线文件数：1638；Arm A 安全上限：60；作者上限：45；盲审上限：6；修复上限：25
- 预检：`{"ok": true, "content": "", "requests": {"calls": 1, "attempts": 1, "request_bytes": 130, "prompt_tokens": 35, "cached_tokens": 0, "completion_tokens": 8, "statuses": {"ok": 1}}, "usage": {"prompt_tokens": 35, "total_tokens": 43, "completion_tokens": 8, "prompt_tokens_details": {"cached_tokens": 0}, "reasoning_tokens": 0, "completion_tokens_details": null}}`

### Arm A：mini-swe-agent

- exit_status：`Submitted`；model calls：30；steps：30；runner returncode：0
- 请求：{"calls": 30, "attempts": 30, "request_bytes": 5873790, "prompt_tokens": 1677479, "cached_tokens": 1600000, "completion_tokens": 18422, "statuses": {"ok": 30}}
- 变更文件：['src/ui/useReaderForeground.ts']
- 原版回归：7 passed / 0 failed；隐藏裁判：3 passed / 0 failed；通过：True

```json
{
  "exit_status": "Submitted",
  "n_calls": 30,
  "requests": {
    "calls": 30,
    "attempts": 30,
    "request_bytes": 5873790,
    "prompt_tokens": 1677479,
    "cached_tokens": 1600000,
    "completion_tokens": 18422,
    "statuses": {
      "ok": 30
    }
  },
  "files_changed": [
    "src/ui/useReaderForeground.ts"
  ],
  "error": null,
  "stdout_tail": "",
  "stderr_tail": ""
}
```

### Arm B：Steward

- 作者：state=`COMPLETE`；steps=45；fold_epochs=0；error=None
- Probe：used=False；count=0；steps=0；kernel_verified=0；tools=None
- 盲审：skipped=True；trigger=clean completion: VALID verifier attestation and scoped source-only diff；verdict=`None`；steps=0；reason=clean completion: VALID verifier attestation and scoped source-only diff
- 修复：used=False；steps=None；limit=25；total_steps=45；fold_epochs=0；independent=None
- 变更文件：['src/ui/useReaderForeground.ts']
- 原版回归：7 passed / 0 failed；隐藏裁判：2 passed / 1 failed；通过：False

```json
{
  "author": {
    "state": "COMPLETE",
    "steps": 45,
    "final_head": "03f7c031bf53430387482ffa953f4f93",
    "final_tree": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
    "error": null,
    "fold_epochs": []
  },
  "probe": {
    "used": false,
    "count": 0,
    "steps": 0,
    "kernel_verified_count": 0,
    "items": []
  },
  "attestations": [
    {
      "id": "aaf36242cdd34680ac037990184a698f",
      "tool": "run_vitest",
      "context_id": "66c409b900c441a5bfe03e6c5f2454a5",
      "tree_id": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
      "status": "VALID",
      "reason": null
    },
    {
      "id": "62ece66eef074c01955dcad33c7f1134",
      "tool": "run_vitest",
      "context_id": "fc65023784c447f5b58a06651992605b",
      "tree_id": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
      "status": "VALID",
      "reason": null
    },
    {
      "id": "b1e9e751c60540dd80343dfb354ae522",
      "tool": "run_vitest",
      "context_id": "134cb3782fa24dc9bdfa91bbbed328bc",
      "tree_id": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
      "status": "VALID",
      "reason": null
    },
    {
      "id": "e6eaafbb6c17482db308ecf82d0f7076",
      "tool": "run_vitest",
      "context_id": "de15d08fd73947249916778866757031",
      "tree_id": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
      "status": "VALID",
      "reason": null
    }
  ],
  "metrics": {
    "version": 1,
    "observation_status": "available",
    "model_attempts": 45,
    "repeated_step_attempts": 0,
    "model_outcomes": {
      "returned": 45
    },
    "unanswered_requests": 0,
    "provider_usage_status": {
      "available": 45
    },
    "provider_usage": {
      "input_tokens": {
        "known_sum": 2049414,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "output_tokens": {
        "known_sum": 106126,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "total_tokens": {
        "known_sum": 2155540,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "cached_input_tokens": {
        "known_sum": 1972736,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "reasoning_tokens": {
        "known_sum": null,
        "reported_requests": 0,
        "unavailable_requests": 45
      }
    },
    "provider_cache": {
      "paired_requests": 45,
      "invalid_pairs": 0,
      "unavailable_requests": 0,
      "input_tokens": 2049414,
      "cached_input_tokens": 1972736,
      "uncached_input_tokens": 76678,
      "hit_fraction": 0.9625854024613866,
      "paired_continuation_requests": 44,
      "continuation_hit_fraction": 0.9635596891099506,
      "requests": [
        {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": false,
          "input_tokens": 3932,
          "cached_input_tokens": 1792,
          "uncached_input_tokens": 2140,
          "hit_fraction": 0.4557477110885046
        },
        {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 8849,
          "cached_input_tokens": 3840,
          "uncached_input_tokens": 5009,
          "hit_fraction": 0.433947338682337
        },
        {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 12181,
          "cached_input_tokens": 8704,
          "uncached_input_tokens": 3477,
          "hit_fraction": 0.7145554552171415
        },
        {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 15148,
          "cached_input_tokens": 12288,
          "uncached_input_tokens": 2860,
          "hit_fraction": 0.8111961975178241
        },
        {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 19124,
          "cached_input_tokens": 15104,
          "uncached_input_tokens": 4020,
          "hit_fraction": 0.7897929303492993
        },
        {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 20770,
          "cached_input_tokens": 18944,
          "uncached_input_tokens": 1826,
          "hit_fraction": 0.912084737602311
        },
        {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 23825,
          "cached_input_tokens": 20736,
          "uncached_input_tokens": 3089,
          "hit_fraction": 0.8703462749213011
        },
        {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 25395,
          "cached_input_tokens": 23808,
          "uncached_input_tokens": 1587,
          "hit_fraction": 0.9375073833431777
        },
        {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 25682,
          "cached_input_tokens": 25344,
          "uncached_input_tokens": 338,
          "hit_fraction": 0.9868390312280975
        },
        {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 28883,
          "cached_input_tokens": 25600,
          "uncached_input_tokens": 3283,
          "hit_fraction": 0.8863345220371845
        },
        {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 29356,
          "cached_input_tokens": 28672,
          "uncached_input_tokens": 684,
          "hit_fraction": 0.9766998228641505
        },
        {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 30556,
          "cached_input_tokens": 29440,
          "uncached_input_tokens": 1116,
          "hit_fraction": 0.963476894881529
        },
        {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 32818,
          "cached_input_tokens": 30464,
          "uncached_input_tokens": 2354,
          "hit_fraction": 0.9282710707538546
        },
        {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 34185,
          "cached_input_tokens": 32768,
          "uncached_input_tokens": 1417,
          "hit_fraction": 0.9585490712300717
        },
        {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 35679,
          "cached_input_tokens": 34048,
          "uncached_input_tokens": 1631,
          "hit_fraction": 0.9542868353933687
        },
        {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 38447,
          "cached_input_tokens": 35584,
          "uncached_input_tokens": 2863,
          "hit_fraction": 0.9255338517959789
        },
        {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 40676,
          "cached_input_tokens": 38400,
          "uncached_input_tokens": 2276,
          "hit_fraction": 0.9440456288720621
        },
        {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 42079,
          "cached_input_tokens": 40448,
          "uncached_input_tokens": 1631,
          "hit_fraction": 0.9612395731837734
        },
        {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 42453,
          "cached_input_tokens": 41984,
          "uncached_input_tokens": 469,
          "hit_fraction": 0.9889524886344899
        },
        {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 44316,
          "cached_input_tokens": 42240,
          "uncached_input_tokens": 2076,
          "hit_fraction": 0.9531546168426753
        },
        {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 45758,
          "cached_input_tokens": 44288,
          "uncached_input_tokens": 1470,
          "hit_fraction": 0.9678744700380262
        },
        {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 47960,
          "cached_input_tokens": 45568,
          "uncached_input_tokens": 2392,
          "hit_fraction": 0.9501251042535446
        },
        {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 48475,
          "cached_input_tokens": 47872,
          "uncached_input_tokens": 603,
          "hit_fraction": 0.9875605982465189
        },
        {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 49797,
          "cached_input_tokens": 48384,
          "uncached_input_tokens": 1413,
          "hit_fraction": 0.9716247966744984
        },
        {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 50572,
          "cached_input_tokens": 49664,
          "uncached_input_tokens": 908,
          "hit_fraction": 0.9820454006169422
        },
        {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 50998,
          "cached_input_tokens": 50432,
          "uncached_input_tokens": 566,
          "hit_fraction": 0.9889015255500215
        },
        {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 51489,
          "cached_input_tokens": 50944,
          "uncached_input_tokens": 545,
          "hit_fraction": 0.98941521490027
        },
        {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 53848,
          "cached_input_tokens": 51456,
          "uncached_input_tokens": 2392,
          "hit_fraction": 0.9555786658743128
        },
        {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 54244,
          "cached_input_tokens": 53760,
          "uncached_input_tokens": 484,
          "hit_fraction": 0.9910773541774206
        },
        {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 54619,
          "cached_input_tokens": 54016,
          "uncached_input_tokens": 603,
          "hit_fraction": 0.9889598857540416
        },
        {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 56903,
          "cached_input_tokens": 54528,
          "uncached_input_tokens": 2375,
          "hit_fraction": 0.9582623060295591
        },
        {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 57598,
          "cached_input_tokens": 56832,
          "uncached_input_tokens": 766,
          "hit_fraction": 0.9867009271155248
        },
        {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 58895,
          "cached_input_tokens": 57344,
          "uncached_input_tokens": 1551,
          "hit_fraction": 0.9736649970286102
        },
        {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 59501,
          "cached_input_tokens": 58880,
          "uncached_input_tokens": 621,
          "hit_fraction": 0.989563200618477
        },
        {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 60702,
          "cached_input_tokens": 59392,
          "uncached_input_tokens": 1310,
          "hit_fraction": 0.9784191624658166
        },
        {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 62599,
          "cached_input_tokens": 60672,
          "uncached_input_tokens": 1927,
          "hit_fraction": 0.9692167606511286
        },
        {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 64041,
          "cached_input_tokens": 62464,
          "uncached_input_tokens": 1577,
          "hit_fraction": 0.9753751502943427
        },
        {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 67158,
          "cached_input_tokens": 64000,
          "uncached_input_tokens": 3158,
          "hit_fraction": 0.9529765627326603
        },
        {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 68235,
          "cached_input_tokens": 67072,
          "uncached_input_tokens": 1163,
          "hit_fraction": 0.9829559610170734
        },
        {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 69665,
          "cached_input_tokens": 68096,
          "uncached_input_tokens": 1569,
          "hit_fraction": 0.9774779300940214
        },
        {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 70942,
          "cached_input_tokens": 69632,
          "uncached_input_tokens": 1310,
          "hit_fraction": 0.9815342110456429
        },
        {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 71122,
          "cached_input_tokens": 70912,
          "uncached_input_tokens": 210,
          "hit_fraction": 0.9970473271280336
        },
        {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 72540,
          "cached_input_tokens": 70912,
          "uncached_input_tokens": 1628,
          "hit_fraction": 0.9775572098152744
        },
        {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 72983,
          "cached_input_tokens": 72448,
          "uncached_input_tokens": 535,
          "hit_fraction": 0.9926695257799761
        },
        {
          "request_id": "6436000925684155bc47d8862036dc49",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 74416,
          "cached_input_tokens": 72960,
          "uncached_input_tokens": 1456,
          "hit_fraction": 0.9804343152010321
        }
      ]
    },
    "regime_cache": {
      "cold_init": {
        "requests": 1,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 1,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": 3932,
          "cached_input_tokens": 1792,
          "uncached_input_tokens": 2140,
          "hit_fraction": 0.4557477110885046,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": [
            {
              "request_id": "77be097377dc4e2b818ebb39427a447c",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": false,
              "input_tokens": 3932,
              "cached_input_tokens": 1792,
              "uncached_input_tokens": 2140,
              "hit_fraction": 0.4557477110885046
            }
          ]
        }
      },
      "recompose_boot": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "probe_enter": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "probe_return": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "epoch_fold": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "steady_step": {
        "requests": 44,
        "local_comparisons": 44,
        "append_only": 44,
        "append_only_fraction": 1.0,
        "provider_cache": {
          "paired_requests": 44,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": 2045482,
          "cached_input_tokens": 1970944,
          "uncached_input_tokens": 74538,
          "hit_fraction": 0.9635596891099506,
          "paired_continuation_requests": 43,
          "continuation_hit_fraction": 0.9658608104651157,
          "requests": [
            {
              "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": false,
              "input_tokens": 8849,
              "cached_input_tokens": 3840,
              "uncached_input_tokens": 5009,
              "hit_fraction": 0.433947338682337
            },
            {
              "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 12181,
              "cached_input_tokens": 8704,
              "uncached_input_tokens": 3477,
              "hit_fraction": 0.7145554552171415
            },
            {
              "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 15148,
              "cached_input_tokens": 12288,
              "uncached_input_tokens": 2860,
              "hit_fraction": 0.8111961975178241
            },
            {
              "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 19124,
              "cached_input_tokens": 15104,
              "uncached_input_tokens": 4020,
              "hit_fraction": 0.7897929303492993
            },
            {
              "request_id": "3c0f2310443e44acb173446013a3224b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 20770,
              "cached_input_tokens": 18944,
              "uncached_input_tokens": 1826,
              "hit_fraction": 0.912084737602311
            },
            {
              "request_id": "6682e3ffddc445edba8820bd008d79f9",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 23825,
              "cached_input_tokens": 20736,
              "uncached_input_tokens": 3089,
              "hit_fraction": 0.8703462749213011
            },
            {
              "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 25395,
              "cached_input_tokens": 23808,
              "uncached_input_tokens": 1587,
              "hit_fraction": 0.9375073833431777
            },
            {
              "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 25682,
              "cached_input_tokens": 25344,
              "uncached_input_tokens": 338,
              "hit_fraction": 0.9868390312280975
            },
            {
              "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 28883,
              "cached_input_tokens": 25600,
              "uncached_input_tokens": 3283,
              "hit_fraction": 0.8863345220371845
            },
            {
              "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 29356,
              "cached_input_tokens": 28672,
              "uncached_input_tokens": 684,
              "hit_fraction": 0.9766998228641505
            },
            {
              "request_id": "be235a579e23419ba6ec214d63bfcbb0",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 30556,
              "cached_input_tokens": 29440,
              "uncached_input_tokens": 1116,
              "hit_fraction": 0.963476894881529
            },
            {
              "request_id": "419dd3aff7a04204b5d9a183b5612c27",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 32818,
              "cached_input_tokens": 30464,
              "uncached_input_tokens": 2354,
              "hit_fraction": 0.9282710707538546
            },
            {
              "request_id": "37ce3c153d044b129ac32d642b71657e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 34185,
              "cached_input_tokens": 32768,
              "uncached_input_tokens": 1417,
              "hit_fraction": 0.9585490712300717
            },
            {
              "request_id": "2c0c804a79774eb996f49f29f3278d76",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 35679,
              "cached_input_tokens": 34048,
              "uncached_input_tokens": 1631,
              "hit_fraction": 0.9542868353933687
            },
            {
              "request_id": "eca1184eed9f47829a2044b80e22b899",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 38447,
              "cached_input_tokens": 35584,
              "uncached_input_tokens": 2863,
              "hit_fraction": 0.9255338517959789
            },
            {
              "request_id": "ba55481e79534dd69ee4a17a651080d8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 40676,
              "cached_input_tokens": 38400,
              "uncached_input_tokens": 2276,
              "hit_fraction": 0.9440456288720621
            },
            {
              "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 42079,
              "cached_input_tokens": 40448,
              "uncached_input_tokens": 1631,
              "hit_fraction": 0.9612395731837734
            },
            {
              "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 42453,
              "cached_input_tokens": 41984,
              "uncached_input_tokens": 469,
              "hit_fraction": 0.9889524886344899
            },
            {
              "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 44316,
              "cached_input_tokens": 42240,
              "uncached_input_tokens": 2076,
              "hit_fraction": 0.9531546168426753
            },
            {
              "request_id": "c7200796e392485086ee17fd41e6e2eb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 45758,
              "cached_input_tokens": 44288,
              "uncached_input_tokens": 1470,
              "hit_fraction": 0.9678744700380262
            },
            {
              "request_id": "a7723c24f4ce46c494e2f28af3508cab",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 47960,
              "cached_input_tokens": 45568,
              "uncached_input_tokens": 2392,
              "hit_fraction": 0.9501251042535446
            },
            {
              "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 48475,
              "cached_input_tokens": 47872,
              "uncached_input_tokens": 603,
              "hit_fraction": 0.9875605982465189
            },
            {
              "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 49797,
              "cached_input_tokens": 48384,
              "uncached_input_tokens": 1413,
              "hit_fraction": 0.9716247966744984
            },
            {
              "request_id": "6deef5dcf390429bb940fa510eb0d04b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 50572,
              "cached_input_tokens": 49664,
              "uncached_input_tokens": 908,
              "hit_fraction": 0.9820454006169422
            },
            {
              "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 50998,
              "cached_input_tokens": 50432,
              "uncached_input_tokens": 566,
              "hit_fraction": 0.9889015255500215
            },
            {
              "request_id": "8537f58fe79a47efad86d3bfde7becca",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 51489,
              "cached_input_tokens": 50944,
              "uncached_input_tokens": 545,
              "hit_fraction": 0.98941521490027
            },
            {
              "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 53848,
              "cached_input_tokens": 51456,
              "uncached_input_tokens": 2392,
              "hit_fraction": 0.9555786658743128
            },
            {
              "request_id": "6de112c5289449658ee2125248bdfbd8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 54244,
              "cached_input_tokens": 53760,
              "uncached_input_tokens": 484,
              "hit_fraction": 0.9910773541774206
            },
            {
              "request_id": "5e890944199245af9df659a3ede53b92",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 54619,
              "cached_input_tokens": 54016,
              "uncached_input_tokens": 603,
              "hit_fraction": 0.9889598857540416
            },
            {
              "request_id": "e3b936556e464dc68809bc9064b3b8f8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 56903,
              "cached_input_tokens": 54528,
              "uncached_input_tokens": 2375,
              "hit_fraction": 0.9582623060295591
            },
            {
              "request_id": "544db55708c24a1095cec9cf6b72b812",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 57598,
              "cached_input_tokens": 56832,
              "uncached_input_tokens": 766,
              "hit_fraction": 0.9867009271155248
            },
            {
              "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 58895,
              "cached_input_tokens": 57344,
              "uncached_input_tokens": 1551,
              "hit_fraction": 0.9736649970286102
            },
            {
              "request_id": "278717b547764fc8961ccfff956e95e2",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 59501,
              "cached_input_tokens": 58880,
              "uncached_input_tokens": 621,
              "hit_fraction": 0.989563200618477
            },
            {
              "request_id": "2815b24bb3e146f682472c33d3062d08",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 60702,
              "cached_input_tokens": 59392,
              "uncached_input_tokens": 1310,
              "hit_fraction": 0.9784191624658166
            },
            {
              "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 62599,
              "cached_input_tokens": 60672,
              "uncached_input_tokens": 1927,
              "hit_fraction": 0.9692167606511286
            },
            {
              "request_id": "10e7dc475ac5437dbb4458ad37a19971",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 64041,
              "cached_input_tokens": 62464,
              "uncached_input_tokens": 1577,
              "hit_fraction": 0.9753751502943427
            },
            {
              "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 67158,
              "cached_input_tokens": 64000,
              "uncached_input_tokens": 3158,
              "hit_fraction": 0.9529765627326603
            },
            {
              "request_id": "a40e54df86c542de9d935e656ba3742f",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 68235,
              "cached_input_tokens": 67072,
              "uncached_input_tokens": 1163,
              "hit_fraction": 0.9829559610170734
            },
            {
              "request_id": "39456b55a5e84362b2c2bd21731dff6c",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 69665,
              "cached_input_tokens": 68096,
              "uncached_input_tokens": 1569,
              "hit_fraction": 0.9774779300940214
            },
            {
              "request_id": "f474fd177ae145099c96522d75fb94d3",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 70942,
              "cached_input_tokens": 69632,
              "uncached_input_tokens": 1310,
              "hit_fraction": 0.9815342110456429
            },
            {
              "request_id": "2f0baba215f14f6986e5caff65500c1e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 71122,
              "cached_input_tokens": 70912,
              "uncached_input_tokens": 210,
              "hit_fraction": 0.9970473271280336
            },
            {
              "request_id": "66d1ce249ea0482f988ed8d203c1e078",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 72540,
              "cached_input_tokens": 70912,
              "uncached_input_tokens": 1628,
              "hit_fraction": 0.9775572098152744
            },
            {
              "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 72983,
              "cached_input_tokens": 72448,
              "uncached_input_tokens": 535,
              "hit_fraction": 0.9926695257799761
            },
            {
              "request_id": "6436000925684155bc47d8862036dc49",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 74416,
              "cached_input_tokens": 72960,
              "uncached_input_tokens": 1456,
              "hit_fraction": 0.9804343152010321
            }
          ]
        }
      },
      "legacy_unknown": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      }
    },
    "prefix_diagnostics": [
      {
        "request_id": "77be097377dc4e2b818ebb39427a447c",
        "previous_in_execution": null,
        "best_previous": null
      },
      {
        "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
        "previous_in_execution": {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "status": "available",
          "shared_messages": 3,
          "shared_complete_message_bytes": 7080,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "status": "available",
          "shared_messages": 3,
          "shared_complete_message_bytes": 7080,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
        "previous_in_execution": {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "status": "available",
          "shared_messages": 6,
          "shared_complete_message_bytes": 23800,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "status": "available",
          "shared_messages": 6,
          "shared_complete_message_bytes": 23800,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
        "previous_in_execution": {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "status": "available",
          "shared_messages": 8,
          "shared_complete_message_bytes": 35761,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "status": "available",
          "shared_messages": 8,
          "shared_complete_message_bytes": 35761,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
        "previous_in_execution": {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "status": "available",
          "shared_messages": 11,
          "shared_complete_message_bytes": 46586,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "status": "available",
          "shared_messages": 11,
          "shared_complete_message_bytes": 46586,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "3c0f2310443e44acb173446013a3224b",
        "previous_in_execution": {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "status": "available",
          "shared_messages": 14,
          "shared_complete_message_bytes": 60987,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "status": "available",
          "shared_messages": 14,
          "shared_complete_message_bytes": 60987,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6682e3ffddc445edba8820bd008d79f9",
        "previous_in_execution": {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "status": "available",
          "shared_messages": 17,
          "shared_complete_message_bytes": 66612,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "status": "available",
          "shared_messages": 17,
          "shared_complete_message_bytes": 66612,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
        "previous_in_execution": {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "status": "available",
          "shared_messages": 20,
          "shared_complete_message_bytes": 77407,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "status": "available",
          "shared_messages": 20,
          "shared_complete_message_bytes": 77407,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
        "previous_in_execution": {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "status": "available",
          "shared_messages": 22,
          "shared_complete_message_bytes": 82580,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "status": "available",
          "shared_messages": 22,
          "shared_complete_message_bytes": 82580,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
        "previous_in_execution": {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "status": "available",
          "shared_messages": 24,
          "shared_complete_message_bytes": 83362,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "status": "available",
          "shared_messages": 24,
          "shared_complete_message_bytes": 83362,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
        "previous_in_execution": {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "status": "available",
          "shared_messages": 26,
          "shared_complete_message_bytes": 94456,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "status": "available",
          "shared_messages": 26,
          "shared_complete_message_bytes": 94456,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "be235a579e23419ba6ec214d63bfcbb0",
        "previous_in_execution": {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "status": "available",
          "shared_messages": 29,
          "shared_complete_message_bytes": 95896,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "status": "available",
          "shared_messages": 29,
          "shared_complete_message_bytes": 95896,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "419dd3aff7a04204b5d9a183b5612c27",
        "previous_in_execution": {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "status": "available",
          "shared_messages": 31,
          "shared_complete_message_bytes": 100418,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "status": "available",
          "shared_messages": 31,
          "shared_complete_message_bytes": 100418,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "37ce3c153d044b129ac32d642b71657e",
        "previous_in_execution": {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "status": "available",
          "shared_messages": 34,
          "shared_complete_message_bytes": 107946,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "status": "available",
          "shared_messages": 34,
          "shared_complete_message_bytes": 107946,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2c0c804a79774eb996f49f29f3278d76",
        "previous_in_execution": {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "status": "available",
          "shared_messages": 36,
          "shared_complete_message_bytes": 112958,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "status": "available",
          "shared_messages": 36,
          "shared_complete_message_bytes": 112958,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "eca1184eed9f47829a2044b80e22b899",
        "previous_in_execution": {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "status": "available",
          "shared_messages": 39,
          "shared_complete_message_bytes": 117224,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "status": "available",
          "shared_messages": 39,
          "shared_complete_message_bytes": 117224,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "ba55481e79534dd69ee4a17a651080d8",
        "previous_in_execution": {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "status": "available",
          "shared_messages": 42,
          "shared_complete_message_bytes": 126254,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "status": "available",
          "shared_messages": 42,
          "shared_complete_message_bytes": 126254,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
        "previous_in_execution": {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "status": "available",
          "shared_messages": 45,
          "shared_complete_message_bytes": 134059,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "status": "available",
          "shared_messages": 45,
          "shared_complete_message_bytes": 134059,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
        "previous_in_execution": {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "status": "available",
          "shared_messages": 47,
          "shared_complete_message_bytes": 139256,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "status": "available",
          "shared_messages": 47,
          "shared_complete_message_bytes": 139256,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
        "previous_in_execution": {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "status": "available",
          "shared_messages": 49,
          "shared_complete_message_bytes": 140291,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "status": "available",
          "shared_messages": 49,
          "shared_complete_message_bytes": 140291,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "c7200796e392485086ee17fd41e6e2eb",
        "previous_in_execution": {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "status": "available",
          "shared_messages": 51,
          "shared_complete_message_bytes": 146942,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "status": "available",
          "shared_messages": 51,
          "shared_complete_message_bytes": 146942,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a7723c24f4ce46c494e2f28af3508cab",
        "previous_in_execution": {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "status": "available",
          "shared_messages": 53,
          "shared_complete_message_bytes": 152078,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "status": "available",
          "shared_messages": 53,
          "shared_complete_message_bytes": 152078,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
        "previous_in_execution": {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "status": "available",
          "shared_messages": 56,
          "shared_complete_message_bytes": 159691,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "status": "available",
          "shared_messages": 56,
          "shared_complete_message_bytes": 159691,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
        "previous_in_execution": {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "status": "available",
          "shared_messages": 58,
          "shared_complete_message_bytes": 161384,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "status": "available",
          "shared_messages": 58,
          "shared_complete_message_bytes": 161384,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6deef5dcf390429bb940fa510eb0d04b",
        "previous_in_execution": {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "status": "available",
          "shared_messages": 60,
          "shared_complete_message_bytes": 166140,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "status": "available",
          "shared_messages": 60,
          "shared_complete_message_bytes": 166140,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
        "previous_in_execution": {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "status": "available",
          "shared_messages": 62,
          "shared_complete_message_bytes": 168752,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "status": "available",
          "shared_messages": 62,
          "shared_complete_message_bytes": 168752,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "8537f58fe79a47efad86d3bfde7becca",
        "previous_in_execution": {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "status": "available",
          "shared_messages": 64,
          "shared_complete_message_bytes": 170200,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "status": "available",
          "shared_messages": 64,
          "shared_complete_message_bytes": 170200,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
        "previous_in_execution": {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "status": "available",
          "shared_messages": 66,
          "shared_complete_message_bytes": 171679,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "status": "available",
          "shared_messages": 66,
          "shared_complete_message_bytes": 171679,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6de112c5289449658ee2125248bdfbd8",
        "previous_in_execution": {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "status": "available",
          "shared_messages": 69,
          "shared_complete_message_bytes": 179894,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "status": "available",
          "shared_messages": 69,
          "shared_complete_message_bytes": 179894,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "5e890944199245af9df659a3ede53b92",
        "previous_in_execution": {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "status": "available",
          "shared_messages": 71,
          "shared_complete_message_bytes": 181020,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "status": "available",
          "shared_messages": 71,
          "shared_complete_message_bytes": 181020,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "e3b936556e464dc68809bc9064b3b8f8",
        "previous_in_execution": {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "status": "available",
          "shared_messages": 73,
          "shared_complete_message_bytes": 182185,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "status": "available",
          "shared_messages": 73,
          "shared_complete_message_bytes": 182185,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "544db55708c24a1095cec9cf6b72b812",
        "previous_in_execution": {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "status": "available",
          "shared_messages": 75,
          "shared_complete_message_bytes": 190469,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "status": "available",
          "shared_messages": 75,
          "shared_complete_message_bytes": 190469,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
        "previous_in_execution": {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "status": "available",
          "shared_messages": 77,
          "shared_complete_message_bytes": 192678,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "status": "available",
          "shared_messages": 77,
          "shared_complete_message_bytes": 192678,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "278717b547764fc8961ccfff956e95e2",
        "previous_in_execution": {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "status": "available",
          "shared_messages": 80,
          "shared_complete_message_bytes": 197097,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "status": "available",
          "shared_messages": 80,
          "shared_complete_message_bytes": 197097,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2815b24bb3e146f682472c33d3062d08",
        "previous_in_execution": {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "status": "available",
          "shared_messages": 82,
          "shared_complete_message_bytes": 199052,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "status": "available",
          "shared_messages": 82,
          "shared_complete_message_bytes": 199052,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
        "previous_in_execution": {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "status": "available",
          "shared_messages": 84,
          "shared_complete_message_bytes": 203194,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "status": "available",
          "shared_messages": 84,
          "shared_complete_message_bytes": 203194,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "10e7dc475ac5437dbb4458ad37a19971",
        "previous_in_execution": {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "status": "available",
          "shared_messages": 86,
          "shared_complete_message_bytes": 209282,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "status": "available",
          "shared_messages": 86,
          "shared_complete_message_bytes": 209282,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
        "previous_in_execution": {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "status": "available",
          "shared_messages": 88,
          "shared_complete_message_bytes": 214371,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "status": "available",
          "shared_messages": 88,
          "shared_complete_message_bytes": 214371,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a40e54df86c542de9d935e656ba3742f",
        "previous_in_execution": {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "status": "available",
          "shared_messages": 91,
          "shared_complete_message_bytes": 225264,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "status": "available",
          "shared_messages": 91,
          "shared_complete_message_bytes": 225264,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "39456b55a5e84362b2c2bd21731dff6c",
        "previous_in_execution": {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "status": "available",
          "shared_messages": 93,
          "shared_complete_message_bytes": 229013,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "status": "available",
          "shared_messages": 93,
          "shared_complete_message_bytes": 229013,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "f474fd177ae145099c96522d75fb94d3",
        "previous_in_execution": {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "status": "available",
          "shared_messages": 95,
          "shared_complete_message_bytes": 234052,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "status": "available",
          "shared_messages": 95,
          "shared_complete_message_bytes": 234052,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2f0baba215f14f6986e5caff65500c1e",
        "previous_in_execution": {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "status": "available",
          "shared_messages": 97,
          "shared_complete_message_bytes": 238503,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "status": "available",
          "shared_messages": 97,
          "shared_complete_message_bytes": 238503,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "66d1ce249ea0482f988ed8d203c1e078",
        "previous_in_execution": {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "status": "available",
          "shared_messages": 99,
          "shared_complete_message_bytes": 239133,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "status": "available",
          "shared_messages": 99,
          "shared_complete_message_bytes": 239133,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
        "previous_in_execution": {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "status": "available",
          "shared_messages": 101,
          "shared_complete_message_bytes": 244146,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "status": "available",
          "shared_messages": 101,
          "shared_complete_message_bytes": 244146,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6436000925684155bc47d8862036dc49",
        "previous_in_execution": {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "status": "available",
          "shared_messages": 103,
          "shared_complete_message_bytes": 245616,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "status": "available",
          "shared_messages": 103,
          "shared_complete_message_bytes": 245616,
          "first_difference": null,
          "reason": "append_only"
        }
      }
    ],
    "model_elapsed_seconds": 246.97608013099853,
    "input_bytes": {
      "encoding": "json_utf8_ensure_ascii_false",
      "first": 7086,
      "last": 250884,
      "max": 250884,
      "sum": 6810526,
      "resent_identical_message_bytes": 6554768
    },
    "request_body_bytes": {
      "known_sum": 7184950,
      "reported_requests": 45
    },
    "source_reads": 32,
    "repeated_identical_page_reads": 0,
    "source_versions": [
      {
        "context_id": "02f0e0d913664763adafb3fbafa95eff",
        "path": "src/ui/useReaderForeground.test.ts",
        "sha256": "8af8682efb6d096dcc774dd52dedf71f758fc22db900ddc743f6c50a004d0c37"
      },
      {
        "context_id": "27e4d650b1d24da2a36354eb41ffe99b",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "3c6cfa101fa14e46b6ee9e7579d8aa8d",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "891349afcef329bdfda2ec6688413ce186dbd7888d000600337da50d3972a969"
      },
      {
        "context_id": "4f30908bbac74d6aa27e9caa8ba3b57a",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "4f6e5a85e9ae44359b3e3b39d22986b9",
        "path": "package.json",
        "sha256": "d42ae5008cbe0fb1545978563d2f9d1b4f6ee6c3f08e79e1f6b847128203889b"
      },
      {
        "context_id": "4f6e5a85e9ae44359b3e3b39d22986b9",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "5720a13f2b524c60aefe7aea6b437cc6",
        "path": "src/ui/menuMotion.ts",
        "sha256": "e1ff9b93fb2fae88291583711a7ce8a01e48bd3c4c42ae8c9283f90fd17bbdc2"
      },
      {
        "context_id": "5720a13f2b524c60aefe7aea6b437cc6",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "5a7b09d8137543bbb84ffee99ed01fe4",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "8bb9b36934478d99bcc48603e5f5fde339d9108aa27129212380ba94fa48c59d"
      },
      {
        "context_id": "5c4e06af6e6042b4b424b78661b9b392",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "6398b119084c42ef98a9533a40cdd757",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "6398b119084c42ef98a9533a40cdd757",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "7a5a0eaa131b4c55a378c924a41e7eef",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "81dfac1484b748ce91b28c814887fc70",
        "path": "src/ui/SourceReaderView.tsx",
        "sha256": "4d6e17774d120476e666f21061f09c9f5cf62d22f3e9957e8ca110480da2d291"
      },
      {
        "context_id": "82f0440dccc643dbbdb775b1c325e864",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "2dafa5ed0d15dd9e17e01bd3a96383f1bc44d2879e7020041b554180a0ec743f"
      },
      {
        "context_id": "8e15d50529aa41e799d4a2bf49d16a21",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "8e15d50529aa41e799d4a2bf49d16a21",
        "path": "src/ui/sidebarDock.ts",
        "sha256": "5f523469e0cdaaa28847887f404b5a460c8217aa8ff956316d355c2a1352ebc1"
      },
      {
        "context_id": "8f591489dd78496aa3d334d43b94a809",
        "path": "src/test/reactDomHarness.ts",
        "sha256": "cd4d07cd2185300d1edead9a6398058196a393417909c718b98359bab9c10a4e"
      },
      {
        "context_id": "937e923baa514ad8aaf4bd2058ed7c42",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "9554d0c9e2a4434da1cd4845dfb5a9e8",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "b6754f63885741149f48bd260332a7f4",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "b6754f63885741149f48bd260332a7f4",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "8bb9b36934478d99bcc48603e5f5fde339d9108aa27129212380ba94fa48c59d"
      },
      {
        "context_id": "bd704dfdaeb143aaa0949ebc3c8d861e",
        "path": "src/ui/useReaderForeground.test.ts",
        "sha256": "8af8682efb6d096dcc774dd52dedf71f758fc22db900ddc743f6c50a004d0c37"
      },
      {
        "context_id": "da3ff8c5af68439abf76d447f888c5f3",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "db96926518654bb5877176f2e5306e85",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "e909c9d7a8924f42a75cb40c2ddbc28d",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "ec13a487898f4fc0b5eed552357b6580",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "f05078b3d5734f67bd60f14a62acf2ea",
        "path": "tsconfig.json",
        "sha256": "f4a666aa3c34392f2fc86fbdcbac24b54b6b76e51fb723f198c38423138353ad"
      },
      {
        "context_id": "f7ccae915f734d2d9d039fdcb278cf97",
        "path": "src/ui/readerForeground.ts",
        "sha256": "d23149a2ba1ed08d396c614876189aa10ea3069c272139548129c9ff00e4b2df"
      }
    ],
    "model_requested_tools": 58,
    "tool_execution_requests": 58,
    "tool_outcomes": {
      "SUCCEEDED": 57,
      "FAILED": 1
    },
    "failed_tool_retries": 0,
    "decision_protocol_errors": 0,
    "coordination_protocol_errors": 0,
    "coordination_proposals": 0,
    "coordination_applications": 0,
    "acceptance_results": [],
    "token_estimate": null,
    "estimated_cost": null
  },
  "author_metrics": {
    "version": 1,
    "observation_status": "available",
    "model_attempts": 45,
    "repeated_step_attempts": 0,
    "model_outcomes": {
      "returned": 45
    },
    "unanswered_requests": 0,
    "provider_usage_status": {
      "available": 45
    },
    "provider_usage": {
      "input_tokens": {
        "known_sum": 2049414,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "output_tokens": {
        "known_sum": 106126,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "total_tokens": {
        "known_sum": 2155540,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "cached_input_tokens": {
        "known_sum": 1972736,
        "reported_requests": 45,
        "unavailable_requests": 0
      },
      "reasoning_tokens": {
        "known_sum": null,
        "reported_requests": 0,
        "unavailable_requests": 45
      }
    },
    "provider_cache": {
      "paired_requests": 45,
      "invalid_pairs": 0,
      "unavailable_requests": 0,
      "input_tokens": 2049414,
      "cached_input_tokens": 1972736,
      "uncached_input_tokens": 76678,
      "hit_fraction": 0.9625854024613866,
      "paired_continuation_requests": 44,
      "continuation_hit_fraction": 0.9635596891099506,
      "requests": [
        {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": false,
          "input_tokens": 3932,
          "cached_input_tokens": 1792,
          "uncached_input_tokens": 2140,
          "hit_fraction": 0.4557477110885046
        },
        {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 8849,
          "cached_input_tokens": 3840,
          "uncached_input_tokens": 5009,
          "hit_fraction": 0.433947338682337
        },
        {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 12181,
          "cached_input_tokens": 8704,
          "uncached_input_tokens": 3477,
          "hit_fraction": 0.7145554552171415
        },
        {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 15148,
          "cached_input_tokens": 12288,
          "uncached_input_tokens": 2860,
          "hit_fraction": 0.8111961975178241
        },
        {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 19124,
          "cached_input_tokens": 15104,
          "uncached_input_tokens": 4020,
          "hit_fraction": 0.7897929303492993
        },
        {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 20770,
          "cached_input_tokens": 18944,
          "uncached_input_tokens": 1826,
          "hit_fraction": 0.912084737602311
        },
        {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 23825,
          "cached_input_tokens": 20736,
          "uncached_input_tokens": 3089,
          "hit_fraction": 0.8703462749213011
        },
        {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 25395,
          "cached_input_tokens": 23808,
          "uncached_input_tokens": 1587,
          "hit_fraction": 0.9375073833431777
        },
        {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 25682,
          "cached_input_tokens": 25344,
          "uncached_input_tokens": 338,
          "hit_fraction": 0.9868390312280975
        },
        {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 28883,
          "cached_input_tokens": 25600,
          "uncached_input_tokens": 3283,
          "hit_fraction": 0.8863345220371845
        },
        {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 29356,
          "cached_input_tokens": 28672,
          "uncached_input_tokens": 684,
          "hit_fraction": 0.9766998228641505
        },
        {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 30556,
          "cached_input_tokens": 29440,
          "uncached_input_tokens": 1116,
          "hit_fraction": 0.963476894881529
        },
        {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 32818,
          "cached_input_tokens": 30464,
          "uncached_input_tokens": 2354,
          "hit_fraction": 0.9282710707538546
        },
        {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 34185,
          "cached_input_tokens": 32768,
          "uncached_input_tokens": 1417,
          "hit_fraction": 0.9585490712300717
        },
        {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 35679,
          "cached_input_tokens": 34048,
          "uncached_input_tokens": 1631,
          "hit_fraction": 0.9542868353933687
        },
        {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 38447,
          "cached_input_tokens": 35584,
          "uncached_input_tokens": 2863,
          "hit_fraction": 0.9255338517959789
        },
        {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 40676,
          "cached_input_tokens": 38400,
          "uncached_input_tokens": 2276,
          "hit_fraction": 0.9440456288720621
        },
        {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 42079,
          "cached_input_tokens": 40448,
          "uncached_input_tokens": 1631,
          "hit_fraction": 0.9612395731837734
        },
        {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 42453,
          "cached_input_tokens": 41984,
          "uncached_input_tokens": 469,
          "hit_fraction": 0.9889524886344899
        },
        {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 44316,
          "cached_input_tokens": 42240,
          "uncached_input_tokens": 2076,
          "hit_fraction": 0.9531546168426753
        },
        {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 45758,
          "cached_input_tokens": 44288,
          "uncached_input_tokens": 1470,
          "hit_fraction": 0.9678744700380262
        },
        {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 47960,
          "cached_input_tokens": 45568,
          "uncached_input_tokens": 2392,
          "hit_fraction": 0.9501251042535446
        },
        {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 48475,
          "cached_input_tokens": 47872,
          "uncached_input_tokens": 603,
          "hit_fraction": 0.9875605982465189
        },
        {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 49797,
          "cached_input_tokens": 48384,
          "uncached_input_tokens": 1413,
          "hit_fraction": 0.9716247966744984
        },
        {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 50572,
          "cached_input_tokens": 49664,
          "uncached_input_tokens": 908,
          "hit_fraction": 0.9820454006169422
        },
        {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 50998,
          "cached_input_tokens": 50432,
          "uncached_input_tokens": 566,
          "hit_fraction": 0.9889015255500215
        },
        {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 51489,
          "cached_input_tokens": 50944,
          "uncached_input_tokens": 545,
          "hit_fraction": 0.98941521490027
        },
        {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 53848,
          "cached_input_tokens": 51456,
          "uncached_input_tokens": 2392,
          "hit_fraction": 0.9555786658743128
        },
        {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 54244,
          "cached_input_tokens": 53760,
          "uncached_input_tokens": 484,
          "hit_fraction": 0.9910773541774206
        },
        {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 54619,
          "cached_input_tokens": 54016,
          "uncached_input_tokens": 603,
          "hit_fraction": 0.9889598857540416
        },
        {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 56903,
          "cached_input_tokens": 54528,
          "uncached_input_tokens": 2375,
          "hit_fraction": 0.9582623060295591
        },
        {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 57598,
          "cached_input_tokens": 56832,
          "uncached_input_tokens": 766,
          "hit_fraction": 0.9867009271155248
        },
        {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 58895,
          "cached_input_tokens": 57344,
          "uncached_input_tokens": 1551,
          "hit_fraction": 0.9736649970286102
        },
        {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 59501,
          "cached_input_tokens": 58880,
          "uncached_input_tokens": 621,
          "hit_fraction": 0.989563200618477
        },
        {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 60702,
          "cached_input_tokens": 59392,
          "uncached_input_tokens": 1310,
          "hit_fraction": 0.9784191624658166
        },
        {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 62599,
          "cached_input_tokens": 60672,
          "uncached_input_tokens": 1927,
          "hit_fraction": 0.9692167606511286
        },
        {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 64041,
          "cached_input_tokens": 62464,
          "uncached_input_tokens": 1577,
          "hit_fraction": 0.9753751502943427
        },
        {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 67158,
          "cached_input_tokens": 64000,
          "uncached_input_tokens": 3158,
          "hit_fraction": 0.9529765627326603
        },
        {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 68235,
          "cached_input_tokens": 67072,
          "uncached_input_tokens": 1163,
          "hit_fraction": 0.9829559610170734
        },
        {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 69665,
          "cached_input_tokens": 68096,
          "uncached_input_tokens": 1569,
          "hit_fraction": 0.9774779300940214
        },
        {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 70942,
          "cached_input_tokens": 69632,
          "uncached_input_tokens": 1310,
          "hit_fraction": 0.9815342110456429
        },
        {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 71122,
          "cached_input_tokens": 70912,
          "uncached_input_tokens": 210,
          "hit_fraction": 0.9970473271280336
        },
        {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 72540,
          "cached_input_tokens": 70912,
          "uncached_input_tokens": 1628,
          "hit_fraction": 0.9775572098152744
        },
        {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 72983,
          "cached_input_tokens": 72448,
          "uncached_input_tokens": 535,
          "hit_fraction": 0.9926695257799761
        },
        {
          "request_id": "6436000925684155bc47d8862036dc49",
          "scope": [
            "execution",
            "165ebe0c7f924b8c8d75b21c08207513"
          ],
          "continuation": true,
          "input_tokens": 74416,
          "cached_input_tokens": 72960,
          "uncached_input_tokens": 1456,
          "hit_fraction": 0.9804343152010321
        }
      ]
    },
    "regime_cache": {
      "cold_init": {
        "requests": 1,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 1,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": 3932,
          "cached_input_tokens": 1792,
          "uncached_input_tokens": 2140,
          "hit_fraction": 0.4557477110885046,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": [
            {
              "request_id": "77be097377dc4e2b818ebb39427a447c",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": false,
              "input_tokens": 3932,
              "cached_input_tokens": 1792,
              "uncached_input_tokens": 2140,
              "hit_fraction": 0.4557477110885046
            }
          ]
        }
      },
      "recompose_boot": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "probe_enter": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "probe_return": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "epoch_fold": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      },
      "steady_step": {
        "requests": 44,
        "local_comparisons": 44,
        "append_only": 44,
        "append_only_fraction": 1.0,
        "provider_cache": {
          "paired_requests": 44,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": 2045482,
          "cached_input_tokens": 1970944,
          "uncached_input_tokens": 74538,
          "hit_fraction": 0.9635596891099506,
          "paired_continuation_requests": 43,
          "continuation_hit_fraction": 0.9658608104651157,
          "requests": [
            {
              "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": false,
              "input_tokens": 8849,
              "cached_input_tokens": 3840,
              "uncached_input_tokens": 5009,
              "hit_fraction": 0.433947338682337
            },
            {
              "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 12181,
              "cached_input_tokens": 8704,
              "uncached_input_tokens": 3477,
              "hit_fraction": 0.7145554552171415
            },
            {
              "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 15148,
              "cached_input_tokens": 12288,
              "uncached_input_tokens": 2860,
              "hit_fraction": 0.8111961975178241
            },
            {
              "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 19124,
              "cached_input_tokens": 15104,
              "uncached_input_tokens": 4020,
              "hit_fraction": 0.7897929303492993
            },
            {
              "request_id": "3c0f2310443e44acb173446013a3224b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 20770,
              "cached_input_tokens": 18944,
              "uncached_input_tokens": 1826,
              "hit_fraction": 0.912084737602311
            },
            {
              "request_id": "6682e3ffddc445edba8820bd008d79f9",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 23825,
              "cached_input_tokens": 20736,
              "uncached_input_tokens": 3089,
              "hit_fraction": 0.8703462749213011
            },
            {
              "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 25395,
              "cached_input_tokens": 23808,
              "uncached_input_tokens": 1587,
              "hit_fraction": 0.9375073833431777
            },
            {
              "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 25682,
              "cached_input_tokens": 25344,
              "uncached_input_tokens": 338,
              "hit_fraction": 0.9868390312280975
            },
            {
              "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 28883,
              "cached_input_tokens": 25600,
              "uncached_input_tokens": 3283,
              "hit_fraction": 0.8863345220371845
            },
            {
              "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 29356,
              "cached_input_tokens": 28672,
              "uncached_input_tokens": 684,
              "hit_fraction": 0.9766998228641505
            },
            {
              "request_id": "be235a579e23419ba6ec214d63bfcbb0",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 30556,
              "cached_input_tokens": 29440,
              "uncached_input_tokens": 1116,
              "hit_fraction": 0.963476894881529
            },
            {
              "request_id": "419dd3aff7a04204b5d9a183b5612c27",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 32818,
              "cached_input_tokens": 30464,
              "uncached_input_tokens": 2354,
              "hit_fraction": 0.9282710707538546
            },
            {
              "request_id": "37ce3c153d044b129ac32d642b71657e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 34185,
              "cached_input_tokens": 32768,
              "uncached_input_tokens": 1417,
              "hit_fraction": 0.9585490712300717
            },
            {
              "request_id": "2c0c804a79774eb996f49f29f3278d76",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 35679,
              "cached_input_tokens": 34048,
              "uncached_input_tokens": 1631,
              "hit_fraction": 0.9542868353933687
            },
            {
              "request_id": "eca1184eed9f47829a2044b80e22b899",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 38447,
              "cached_input_tokens": 35584,
              "uncached_input_tokens": 2863,
              "hit_fraction": 0.9255338517959789
            },
            {
              "request_id": "ba55481e79534dd69ee4a17a651080d8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 40676,
              "cached_input_tokens": 38400,
              "uncached_input_tokens": 2276,
              "hit_fraction": 0.9440456288720621
            },
            {
              "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 42079,
              "cached_input_tokens": 40448,
              "uncached_input_tokens": 1631,
              "hit_fraction": 0.9612395731837734
            },
            {
              "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 42453,
              "cached_input_tokens": 41984,
              "uncached_input_tokens": 469,
              "hit_fraction": 0.9889524886344899
            },
            {
              "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 44316,
              "cached_input_tokens": 42240,
              "uncached_input_tokens": 2076,
              "hit_fraction": 0.9531546168426753
            },
            {
              "request_id": "c7200796e392485086ee17fd41e6e2eb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 45758,
              "cached_input_tokens": 44288,
              "uncached_input_tokens": 1470,
              "hit_fraction": 0.9678744700380262
            },
            {
              "request_id": "a7723c24f4ce46c494e2f28af3508cab",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 47960,
              "cached_input_tokens": 45568,
              "uncached_input_tokens": 2392,
              "hit_fraction": 0.9501251042535446
            },
            {
              "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 48475,
              "cached_input_tokens": 47872,
              "uncached_input_tokens": 603,
              "hit_fraction": 0.9875605982465189
            },
            {
              "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 49797,
              "cached_input_tokens": 48384,
              "uncached_input_tokens": 1413,
              "hit_fraction": 0.9716247966744984
            },
            {
              "request_id": "6deef5dcf390429bb940fa510eb0d04b",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 50572,
              "cached_input_tokens": 49664,
              "uncached_input_tokens": 908,
              "hit_fraction": 0.9820454006169422
            },
            {
              "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 50998,
              "cached_input_tokens": 50432,
              "uncached_input_tokens": 566,
              "hit_fraction": 0.9889015255500215
            },
            {
              "request_id": "8537f58fe79a47efad86d3bfde7becca",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 51489,
              "cached_input_tokens": 50944,
              "uncached_input_tokens": 545,
              "hit_fraction": 0.98941521490027
            },
            {
              "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 53848,
              "cached_input_tokens": 51456,
              "uncached_input_tokens": 2392,
              "hit_fraction": 0.9555786658743128
            },
            {
              "request_id": "6de112c5289449658ee2125248bdfbd8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 54244,
              "cached_input_tokens": 53760,
              "uncached_input_tokens": 484,
              "hit_fraction": 0.9910773541774206
            },
            {
              "request_id": "5e890944199245af9df659a3ede53b92",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 54619,
              "cached_input_tokens": 54016,
              "uncached_input_tokens": 603,
              "hit_fraction": 0.9889598857540416
            },
            {
              "request_id": "e3b936556e464dc68809bc9064b3b8f8",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 56903,
              "cached_input_tokens": 54528,
              "uncached_input_tokens": 2375,
              "hit_fraction": 0.9582623060295591
            },
            {
              "request_id": "544db55708c24a1095cec9cf6b72b812",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 57598,
              "cached_input_tokens": 56832,
              "uncached_input_tokens": 766,
              "hit_fraction": 0.9867009271155248
            },
            {
              "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 58895,
              "cached_input_tokens": 57344,
              "uncached_input_tokens": 1551,
              "hit_fraction": 0.9736649970286102
            },
            {
              "request_id": "278717b547764fc8961ccfff956e95e2",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 59501,
              "cached_input_tokens": 58880,
              "uncached_input_tokens": 621,
              "hit_fraction": 0.989563200618477
            },
            {
              "request_id": "2815b24bb3e146f682472c33d3062d08",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 60702,
              "cached_input_tokens": 59392,
              "uncached_input_tokens": 1310,
              "hit_fraction": 0.9784191624658166
            },
            {
              "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 62599,
              "cached_input_tokens": 60672,
              "uncached_input_tokens": 1927,
              "hit_fraction": 0.9692167606511286
            },
            {
              "request_id": "10e7dc475ac5437dbb4458ad37a19971",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 64041,
              "cached_input_tokens": 62464,
              "uncached_input_tokens": 1577,
              "hit_fraction": 0.9753751502943427
            },
            {
              "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 67158,
              "cached_input_tokens": 64000,
              "uncached_input_tokens": 3158,
              "hit_fraction": 0.9529765627326603
            },
            {
              "request_id": "a40e54df86c542de9d935e656ba3742f",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 68235,
              "cached_input_tokens": 67072,
              "uncached_input_tokens": 1163,
              "hit_fraction": 0.9829559610170734
            },
            {
              "request_id": "39456b55a5e84362b2c2bd21731dff6c",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 69665,
              "cached_input_tokens": 68096,
              "uncached_input_tokens": 1569,
              "hit_fraction": 0.9774779300940214
            },
            {
              "request_id": "f474fd177ae145099c96522d75fb94d3",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 70942,
              "cached_input_tokens": 69632,
              "uncached_input_tokens": 1310,
              "hit_fraction": 0.9815342110456429
            },
            {
              "request_id": "2f0baba215f14f6986e5caff65500c1e",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 71122,
              "cached_input_tokens": 70912,
              "uncached_input_tokens": 210,
              "hit_fraction": 0.9970473271280336
            },
            {
              "request_id": "66d1ce249ea0482f988ed8d203c1e078",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 72540,
              "cached_input_tokens": 70912,
              "uncached_input_tokens": 1628,
              "hit_fraction": 0.9775572098152744
            },
            {
              "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 72983,
              "cached_input_tokens": 72448,
              "uncached_input_tokens": 535,
              "hit_fraction": 0.9926695257799761
            },
            {
              "request_id": "6436000925684155bc47d8862036dc49",
              "scope": [
                "execution",
                "165ebe0c7f924b8c8d75b21c08207513"
              ],
              "continuation": true,
              "input_tokens": 74416,
              "cached_input_tokens": 72960,
              "uncached_input_tokens": 1456,
              "hit_fraction": 0.9804343152010321
            }
          ]
        }
      },
      "legacy_unknown": {
        "requests": 0,
        "local_comparisons": 0,
        "append_only": 0,
        "append_only_fraction": null,
        "provider_cache": {
          "paired_requests": 0,
          "invalid_pairs": 0,
          "unavailable_requests": 0,
          "input_tokens": null,
          "cached_input_tokens": null,
          "uncached_input_tokens": null,
          "hit_fraction": null,
          "paired_continuation_requests": 0,
          "continuation_hit_fraction": null,
          "requests": []
        }
      }
    },
    "prefix_diagnostics": [
      {
        "request_id": "77be097377dc4e2b818ebb39427a447c",
        "previous_in_execution": null,
        "best_previous": null
      },
      {
        "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
        "previous_in_execution": {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "status": "available",
          "shared_messages": 3,
          "shared_complete_message_bytes": 7080,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "77be097377dc4e2b818ebb39427a447c",
          "status": "available",
          "shared_messages": 3,
          "shared_complete_message_bytes": 7080,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
        "previous_in_execution": {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "status": "available",
          "shared_messages": 6,
          "shared_complete_message_bytes": 23800,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "95d5cd8697c840fb84c614fc0f9fed47",
          "status": "available",
          "shared_messages": 6,
          "shared_complete_message_bytes": 23800,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
        "previous_in_execution": {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "status": "available",
          "shared_messages": 8,
          "shared_complete_message_bytes": 35761,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "63c3d9f7a0db48c5a7c5bbb30890a9cd",
          "status": "available",
          "shared_messages": 8,
          "shared_complete_message_bytes": 35761,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
        "previous_in_execution": {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "status": "available",
          "shared_messages": 11,
          "shared_complete_message_bytes": 46586,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "84ffcfb27cd94f95a17e87e7e7bec66e",
          "status": "available",
          "shared_messages": 11,
          "shared_complete_message_bytes": 46586,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "3c0f2310443e44acb173446013a3224b",
        "previous_in_execution": {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "status": "available",
          "shared_messages": 14,
          "shared_complete_message_bytes": 60987,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "fa5fefb4897f4fb5a0d39103bf96c806",
          "status": "available",
          "shared_messages": 14,
          "shared_complete_message_bytes": 60987,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6682e3ffddc445edba8820bd008d79f9",
        "previous_in_execution": {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "status": "available",
          "shared_messages": 17,
          "shared_complete_message_bytes": 66612,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "3c0f2310443e44acb173446013a3224b",
          "status": "available",
          "shared_messages": 17,
          "shared_complete_message_bytes": 66612,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
        "previous_in_execution": {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "status": "available",
          "shared_messages": 20,
          "shared_complete_message_bytes": 77407,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6682e3ffddc445edba8820bd008d79f9",
          "status": "available",
          "shared_messages": 20,
          "shared_complete_message_bytes": 77407,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
        "previous_in_execution": {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "status": "available",
          "shared_messages": 22,
          "shared_complete_message_bytes": 82580,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "9e7b7c82ec074398bbe5e65265524cd8",
          "status": "available",
          "shared_messages": 22,
          "shared_complete_message_bytes": 82580,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
        "previous_in_execution": {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "status": "available",
          "shared_messages": 24,
          "shared_complete_message_bytes": 83362,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "f9756f116e8a4bbc9cdc70fbbfff7020",
          "status": "available",
          "shared_messages": 24,
          "shared_complete_message_bytes": 83362,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
        "previous_in_execution": {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "status": "available",
          "shared_messages": 26,
          "shared_complete_message_bytes": 94456,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "53fb19f13ae34912a4aeef5d36857bbd",
          "status": "available",
          "shared_messages": 26,
          "shared_complete_message_bytes": 94456,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "be235a579e23419ba6ec214d63bfcbb0",
        "previous_in_execution": {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "status": "available",
          "shared_messages": 29,
          "shared_complete_message_bytes": 95896,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "b3cb2046eeec4f2881bd46e5c3bd1b2a",
          "status": "available",
          "shared_messages": 29,
          "shared_complete_message_bytes": 95896,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "419dd3aff7a04204b5d9a183b5612c27",
        "previous_in_execution": {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "status": "available",
          "shared_messages": 31,
          "shared_complete_message_bytes": 100418,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "be235a579e23419ba6ec214d63bfcbb0",
          "status": "available",
          "shared_messages": 31,
          "shared_complete_message_bytes": 100418,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "37ce3c153d044b129ac32d642b71657e",
        "previous_in_execution": {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "status": "available",
          "shared_messages": 34,
          "shared_complete_message_bytes": 107946,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "419dd3aff7a04204b5d9a183b5612c27",
          "status": "available",
          "shared_messages": 34,
          "shared_complete_message_bytes": 107946,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2c0c804a79774eb996f49f29f3278d76",
        "previous_in_execution": {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "status": "available",
          "shared_messages": 36,
          "shared_complete_message_bytes": 112958,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "37ce3c153d044b129ac32d642b71657e",
          "status": "available",
          "shared_messages": 36,
          "shared_complete_message_bytes": 112958,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "eca1184eed9f47829a2044b80e22b899",
        "previous_in_execution": {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "status": "available",
          "shared_messages": 39,
          "shared_complete_message_bytes": 117224,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2c0c804a79774eb996f49f29f3278d76",
          "status": "available",
          "shared_messages": 39,
          "shared_complete_message_bytes": 117224,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "ba55481e79534dd69ee4a17a651080d8",
        "previous_in_execution": {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "status": "available",
          "shared_messages": 42,
          "shared_complete_message_bytes": 126254,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "eca1184eed9f47829a2044b80e22b899",
          "status": "available",
          "shared_messages": 42,
          "shared_complete_message_bytes": 126254,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
        "previous_in_execution": {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "status": "available",
          "shared_messages": 45,
          "shared_complete_message_bytes": 134059,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "ba55481e79534dd69ee4a17a651080d8",
          "status": "available",
          "shared_messages": 45,
          "shared_complete_message_bytes": 134059,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
        "previous_in_execution": {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "status": "available",
          "shared_messages": 47,
          "shared_complete_message_bytes": 139256,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "45f89dc0f26c4b9fa48f6fd563654964",
          "status": "available",
          "shared_messages": 47,
          "shared_complete_message_bytes": 139256,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
        "previous_in_execution": {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "status": "available",
          "shared_messages": 49,
          "shared_complete_message_bytes": 140291,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "3737a1ac57d04a5d87c19eb5508b00b0",
          "status": "available",
          "shared_messages": 49,
          "shared_complete_message_bytes": 140291,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "c7200796e392485086ee17fd41e6e2eb",
        "previous_in_execution": {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "status": "available",
          "shared_messages": 51,
          "shared_complete_message_bytes": 146942,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "c45fee474bfa440c93ac45ef9b19cd43",
          "status": "available",
          "shared_messages": 51,
          "shared_complete_message_bytes": 146942,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a7723c24f4ce46c494e2f28af3508cab",
        "previous_in_execution": {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "status": "available",
          "shared_messages": 53,
          "shared_complete_message_bytes": 152078,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "c7200796e392485086ee17fd41e6e2eb",
          "status": "available",
          "shared_messages": 53,
          "shared_complete_message_bytes": 152078,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
        "previous_in_execution": {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "status": "available",
          "shared_messages": 56,
          "shared_complete_message_bytes": 159691,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a7723c24f4ce46c494e2f28af3508cab",
          "status": "available",
          "shared_messages": 56,
          "shared_complete_message_bytes": 159691,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
        "previous_in_execution": {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "status": "available",
          "shared_messages": 58,
          "shared_complete_message_bytes": 161384,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "9ce6d0f3d2f54b2f96750a1f0452c70b",
          "status": "available",
          "shared_messages": 58,
          "shared_complete_message_bytes": 161384,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6deef5dcf390429bb940fa510eb0d04b",
        "previous_in_execution": {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "status": "available",
          "shared_messages": 60,
          "shared_complete_message_bytes": 166140,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a9d6dd9d792c49c6b7974a0d8612838d",
          "status": "available",
          "shared_messages": 60,
          "shared_complete_message_bytes": 166140,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
        "previous_in_execution": {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "status": "available",
          "shared_messages": 62,
          "shared_complete_message_bytes": 168752,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6deef5dcf390429bb940fa510eb0d04b",
          "status": "available",
          "shared_messages": 62,
          "shared_complete_message_bytes": 168752,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "8537f58fe79a47efad86d3bfde7becca",
        "previous_in_execution": {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "status": "available",
          "shared_messages": 64,
          "shared_complete_message_bytes": 170200,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "5c284d924bf4433d92eacb3c0323a2cb",
          "status": "available",
          "shared_messages": 64,
          "shared_complete_message_bytes": 170200,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
        "previous_in_execution": {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "status": "available",
          "shared_messages": 66,
          "shared_complete_message_bytes": 171679,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "8537f58fe79a47efad86d3bfde7becca",
          "status": "available",
          "shared_messages": 66,
          "shared_complete_message_bytes": 171679,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6de112c5289449658ee2125248bdfbd8",
        "previous_in_execution": {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "status": "available",
          "shared_messages": 69,
          "shared_complete_message_bytes": 179894,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "7ae617d6a0a34224bb5965c5d608bcb9",
          "status": "available",
          "shared_messages": 69,
          "shared_complete_message_bytes": 179894,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "5e890944199245af9df659a3ede53b92",
        "previous_in_execution": {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "status": "available",
          "shared_messages": 71,
          "shared_complete_message_bytes": 181020,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "6de112c5289449658ee2125248bdfbd8",
          "status": "available",
          "shared_messages": 71,
          "shared_complete_message_bytes": 181020,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "e3b936556e464dc68809bc9064b3b8f8",
        "previous_in_execution": {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "status": "available",
          "shared_messages": 73,
          "shared_complete_message_bytes": 182185,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "5e890944199245af9df659a3ede53b92",
          "status": "available",
          "shared_messages": 73,
          "shared_complete_message_bytes": 182185,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "544db55708c24a1095cec9cf6b72b812",
        "previous_in_execution": {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "status": "available",
          "shared_messages": 75,
          "shared_complete_message_bytes": 190469,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "e3b936556e464dc68809bc9064b3b8f8",
          "status": "available",
          "shared_messages": 75,
          "shared_complete_message_bytes": 190469,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
        "previous_in_execution": {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "status": "available",
          "shared_messages": 77,
          "shared_complete_message_bytes": 192678,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "544db55708c24a1095cec9cf6b72b812",
          "status": "available",
          "shared_messages": 77,
          "shared_complete_message_bytes": 192678,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "278717b547764fc8961ccfff956e95e2",
        "previous_in_execution": {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "status": "available",
          "shared_messages": 80,
          "shared_complete_message_bytes": 197097,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "95c5b8f97dec42fdb7dd038459e4c42e",
          "status": "available",
          "shared_messages": 80,
          "shared_complete_message_bytes": 197097,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2815b24bb3e146f682472c33d3062d08",
        "previous_in_execution": {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "status": "available",
          "shared_messages": 82,
          "shared_complete_message_bytes": 199052,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "278717b547764fc8961ccfff956e95e2",
          "status": "available",
          "shared_messages": 82,
          "shared_complete_message_bytes": 199052,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
        "previous_in_execution": {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "status": "available",
          "shared_messages": 84,
          "shared_complete_message_bytes": 203194,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2815b24bb3e146f682472c33d3062d08",
          "status": "available",
          "shared_messages": 84,
          "shared_complete_message_bytes": 203194,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "10e7dc475ac5437dbb4458ad37a19971",
        "previous_in_execution": {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "status": "available",
          "shared_messages": 86,
          "shared_complete_message_bytes": 209282,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "4be2c3f756f141fc81438c57b5c0f27a",
          "status": "available",
          "shared_messages": 86,
          "shared_complete_message_bytes": 209282,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
        "previous_in_execution": {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "status": "available",
          "shared_messages": 88,
          "shared_complete_message_bytes": 214371,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "10e7dc475ac5437dbb4458ad37a19971",
          "status": "available",
          "shared_messages": 88,
          "shared_complete_message_bytes": 214371,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a40e54df86c542de9d935e656ba3742f",
        "previous_in_execution": {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "status": "available",
          "shared_messages": 91,
          "shared_complete_message_bytes": 225264,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "17da6b250b5e43099ba45f4cdfa76e08",
          "status": "available",
          "shared_messages": 91,
          "shared_complete_message_bytes": 225264,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "39456b55a5e84362b2c2bd21731dff6c",
        "previous_in_execution": {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "status": "available",
          "shared_messages": 93,
          "shared_complete_message_bytes": 229013,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a40e54df86c542de9d935e656ba3742f",
          "status": "available",
          "shared_messages": 93,
          "shared_complete_message_bytes": 229013,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "f474fd177ae145099c96522d75fb94d3",
        "previous_in_execution": {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "status": "available",
          "shared_messages": 95,
          "shared_complete_message_bytes": 234052,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "39456b55a5e84362b2c2bd21731dff6c",
          "status": "available",
          "shared_messages": 95,
          "shared_complete_message_bytes": 234052,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "2f0baba215f14f6986e5caff65500c1e",
        "previous_in_execution": {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "status": "available",
          "shared_messages": 97,
          "shared_complete_message_bytes": 238503,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "f474fd177ae145099c96522d75fb94d3",
          "status": "available",
          "shared_messages": 97,
          "shared_complete_message_bytes": 238503,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "66d1ce249ea0482f988ed8d203c1e078",
        "previous_in_execution": {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "status": "available",
          "shared_messages": 99,
          "shared_complete_message_bytes": 239133,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "2f0baba215f14f6986e5caff65500c1e",
          "status": "available",
          "shared_messages": 99,
          "shared_complete_message_bytes": 239133,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
        "previous_in_execution": {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "status": "available",
          "shared_messages": 101,
          "shared_complete_message_bytes": 244146,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "66d1ce249ea0482f988ed8d203c1e078",
          "status": "available",
          "shared_messages": 101,
          "shared_complete_message_bytes": 244146,
          "first_difference": null,
          "reason": "append_only"
        }
      },
      {
        "request_id": "6436000925684155bc47d8862036dc49",
        "previous_in_execution": {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "status": "available",
          "shared_messages": 103,
          "shared_complete_message_bytes": 245616,
          "first_difference": null,
          "reason": "append_only"
        },
        "best_previous": {
          "request_id": "a5ce461a5fe54d4a81a4d87325646ecb",
          "status": "available",
          "shared_messages": 103,
          "shared_complete_message_bytes": 245616,
          "first_difference": null,
          "reason": "append_only"
        }
      }
    ],
    "model_elapsed_seconds": 246.97608013099853,
    "input_bytes": {
      "encoding": "json_utf8_ensure_ascii_false",
      "first": 7086,
      "last": 250884,
      "max": 250884,
      "sum": 6810526,
      "resent_identical_message_bytes": 6554768
    },
    "request_body_bytes": {
      "known_sum": 7184950,
      "reported_requests": 45
    },
    "source_reads": 32,
    "repeated_identical_page_reads": 0,
    "source_versions": [
      {
        "context_id": "02f0e0d913664763adafb3fbafa95eff",
        "path": "src/ui/useReaderForeground.test.ts",
        "sha256": "8af8682efb6d096dcc774dd52dedf71f758fc22db900ddc743f6c50a004d0c37"
      },
      {
        "context_id": "27e4d650b1d24da2a36354eb41ffe99b",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "3c6cfa101fa14e46b6ee9e7579d8aa8d",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "891349afcef329bdfda2ec6688413ce186dbd7888d000600337da50d3972a969"
      },
      {
        "context_id": "4f30908bbac74d6aa27e9caa8ba3b57a",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "4f6e5a85e9ae44359b3e3b39d22986b9",
        "path": "package.json",
        "sha256": "d42ae5008cbe0fb1545978563d2f9d1b4f6ee6c3f08e79e1f6b847128203889b"
      },
      {
        "context_id": "4f6e5a85e9ae44359b3e3b39d22986b9",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "5720a13f2b524c60aefe7aea6b437cc6",
        "path": "src/ui/menuMotion.ts",
        "sha256": "e1ff9b93fb2fae88291583711a7ce8a01e48bd3c4c42ae8c9283f90fd17bbdc2"
      },
      {
        "context_id": "5720a13f2b524c60aefe7aea6b437cc6",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "5a7b09d8137543bbb84ffee99ed01fe4",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "8bb9b36934478d99bcc48603e5f5fde339d9108aa27129212380ba94fa48c59d"
      },
      {
        "context_id": "5c4e06af6e6042b4b424b78661b9b392",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "6398b119084c42ef98a9533a40cdd757",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "6398b119084c42ef98a9533a40cdd757",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "7a5a0eaa131b4c55a378c924a41e7eef",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "81dfac1484b748ce91b28c814887fc70",
        "path": "src/ui/SourceReaderView.tsx",
        "sha256": "4d6e17774d120476e666f21061f09c9f5cf62d22f3e9957e8ca110480da2d291"
      },
      {
        "context_id": "82f0440dccc643dbbdb775b1c325e864",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "2dafa5ed0d15dd9e17e01bd3a96383f1bc44d2879e7020041b554180a0ec743f"
      },
      {
        "context_id": "8e15d50529aa41e799d4a2bf49d16a21",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "8e15d50529aa41e799d4a2bf49d16a21",
        "path": "src/ui/sidebarDock.ts",
        "sha256": "5f523469e0cdaaa28847887f404b5a460c8217aa8ff956316d355c2a1352ebc1"
      },
      {
        "context_id": "8f591489dd78496aa3d334d43b94a809",
        "path": "src/test/reactDomHarness.ts",
        "sha256": "cd4d07cd2185300d1edead9a6398058196a393417909c718b98359bab9c10a4e"
      },
      {
        "context_id": "937e923baa514ad8aaf4bd2058ed7c42",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "9554d0c9e2a4434da1cd4845dfb5a9e8",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "b6754f63885741149f48bd260332a7f4",
        "path": "src/App.tsx",
        "sha256": "c5159e93733a87dbea9e185714f95663210ad76e2dd53d6c740aa74179ed351a"
      },
      {
        "context_id": "b6754f63885741149f48bd260332a7f4",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "8bb9b36934478d99bcc48603e5f5fde339d9108aa27129212380ba94fa48c59d"
      },
      {
        "context_id": "bd704dfdaeb143aaa0949ebc3c8d861e",
        "path": "src/ui/useReaderForeground.test.ts",
        "sha256": "8af8682efb6d096dcc774dd52dedf71f758fc22db900ddc743f6c50a004d0c37"
      },
      {
        "context_id": "da3ff8c5af68439abf76d447f888c5f3",
        "path": "src/ui/SidebarDrawer.tsx",
        "sha256": "987af709adb8992a45c505d24998a14410d7e4d7be97c48ebd521aab9c4ca379"
      },
      {
        "context_id": "db96926518654bb5877176f2e5306e85",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5"
      },
      {
        "context_id": "e909c9d7a8924f42a75cb40c2ddbc28d",
        "path": "src/ui/useReaderForeground.ts",
        "sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739"
      },
      {
        "context_id": "ec13a487898f4fc0b5eed552357b6580",
        "path": "src/ui/sidebarDrawer.css",
        "sha256": "c6c447f54ed22a8ea6a3e3e8034fed09c672c209a2bcc438dc96b9714e931277"
      },
      {
        "context_id": "f05078b3d5734f67bd60f14a62acf2ea",
        "path": "tsconfig.json",
        "sha256": "f4a666aa3c34392f2fc86fbdcbac24b54b6b76e51fb723f198c38423138353ad"
      },
      {
        "context_id": "f7ccae915f734d2d9d039fdcb278cf97",
        "path": "src/ui/readerForeground.ts",
        "sha256": "d23149a2ba1ed08d396c614876189aa10ea3069c272139548129c9ff00e4b2df"
      }
    ],
    "model_requested_tools": 58,
    "tool_execution_requests": 58,
    "tool_outcomes": {
      "SUCCEEDED": 57,
      "FAILED": 1
    },
    "failed_tool_retries": 0,
    "decision_protocol_errors": 0,
    "coordination_protocol_errors": 0,
    "coordination_proposals": 0,
    "coordination_applications": 0,
    "acceptance_results": [],
    "token_estimate": null,
    "estimated_cost": null
  },
  "causal_ledger": {
    "base_context_id": "8d254baaf743442d8bf31a96a33c79d4",
    "head_context_id": "03f7c031bf53430387482ffa953f4f93",
    "file_changes": [
      {
        "path": "src/ui/useReaderForeground.ts",
        "kind": "modified",
        "old_sha256": "4c3e6bc48c5901a3d003986a2420636feea7068ace404b31655084c804c5a5c5",
        "new_sha256": "a9b79493d534cae0d0d46ddd94c04f56d69556dba816e73b3eeb2bb17d1e4739",
        "touches": 7
      }
    ],
    "touches": {
      "src/ui/useReaderForeground.ts": 7
    },
    "covered_failures": [
      {
        "context_id": "de15923bc49442c09bdd75639ded9905",
        "message_index": 0,
        "tool_call_id": "call_35658603b6b945d1b634f4a1",
        "tool": "patch_file",
        "state": "FAILED",
        "original_bytes": 307
      }
    ],
    "attestations": [
      {
        "id": "aaf36242cdd34680ac037990184a698f",
        "tool": "run_vitest",
        "context_id": "66c409b900c441a5bfe03e6c5f2454a5",
        "tree_id": "62dcb71ac5127b255fcb4081a9fed56834c198946974dab58b96f6fb88f7958a",
        "status": "VALID",
        "reason": null
      }
    ]
  },
  "artifact_trees": {
    "trees": 8,
    "tree_json_bytes": 257154,
    "keyframes": 1,
    "keyframe_bytes": 255299,
    "delta_bytes": 1855,
    "blobs": 1641,
    "blob_bytes": 21762388,
    "context_nodes": 92,
    "file_change_rows": 3283,
    "stat_cache_rows": 3276,
    "tree_table_page_bytes": 258048
  },
  "final_artifact_trees": {
    "trees": 8,
    "tree_json_bytes": 257154,
    "keyframes": 1,
    "keyframe_bytes": 255299,
    "delta_bytes": 1855,
    "blobs": 1641,
    "blob_bytes": 21762388,
    "context_nodes": 92,
    "file_change_rows": 3283,
    "stat_cache_rows": 3276,
    "tree_table_page_bytes": 258048
  },
  "blind_review": {
    "skipped": true,
    "reason": "clean completion: VALID verifier attestation and scoped source-only diff",
    "trigger_reason": "clean completion: VALID verifier attestation and scoped source-only diff",
    "verdict": null,
    "steps": 0,
    "text": "",
    "error": null,
    "root": null
  },
  "repair": {
    "used": false,
    "reason": "review skipped: clean completion: VALID verifier attestation and scoped source-only diff"
  },
  "budget": {
    "author_limit": 45,
    "review_limit": 6,
    "repair_limit": 25,
    "author_steps": 45,
    "review_steps": 0,
    "repair_steps": 0,
    "total_steps": 45
  },
  "requests": {
    "calls": 45,
    "attempts": 45,
    "request_bytes": 7184950,
    "prompt_tokens": 2049414,
    "cached_tokens": 1972736,
    "completion_tokens": 106126,
    "statuses": {
      "ok": 45
    }
  },
  "files_changed": [
    "src/ui/useReaderForeground.ts"
  ]
}
```

### 独立验收

| 目录 | 原版 passed | 原版 failed | 隐藏 passed | 隐藏 failed | 通过 |
|---|---:|---:|---:|---:|---|
| a | 7 | 0 | 3 | 0 | True |
| b | 7 | 0 | 2 | 1 | False |
| baseline | 7 | 0 | 0 | 3 | False |

```json
{
  "a": {
    "original": {
      "returncode": 0,
      "passed": 7,
      "failed": 0
    },
    "oracle": {
      "returncode": 0,
      "passed": 3,
      "failed": 0
    },
    "pass": true
  },
  "b": {
    "original": {
      "returncode": 0,
      "passed": 7,
      "failed": 0
    },
    "oracle": {
      "returncode": 1,
      "passed": 2,
      "failed": 1
    },
    "pass": false
  },
  "baseline": {
    "original": {
      "returncode": 0,
      "passed": 7,
      "failed": 0
    },
    "oracle": {
      "returncode": 1,
      "passed": 0,
      "failed": 3
    },
    "pass": false
  }
}
```

- 原始运行目录：`/tmp/er0252-real-r6/20261128-003531-1`；原始 JSON：`benchmarks/results/er0252-20261128-003531-1.json`。

## 公平性与反泄漏

- 基线由 `git -C /home/herenfor/test/epub-read archive cc1c9e7` 解包，快照无 `.git`；源码仅来自该 archive，未读取其他分支内容。
- 隐藏裁判 `er0252.oracle.test.ts` 只在两臂都结束后写入独立的 `oracle-check-a` / `oracle-check-b` / `oracle-check-baseline` 目录。
- 每个 oracle-check 目录都把原版 `src/ui/useReaderForeground.test.ts` 与 `src/test/reactDomHarness.ts` 从基线恢复，再运行原版回归与隐藏裁判；Arm A 与 Arm B 本轮都只改源码，判分时测试文件均为基线版本。
- 判分前校验：`oracle-check-a` 测试文件 sha256 与基线一致（`8af8682e…`），源码与基线不同（`c6a2ee4e…` vs `4c3e6bc4…`）；`oracle-check-b` 测试文件一致（`8af8682e…`），源码不同（`a9b79493…` vs `4c3e6bc4…`）。
- 考题与裁判未改：`PROBLEM` 与第五轮原始 JSON 逐字一致，`ORACLE_TEST` 与第五轮 oracle 文件逐字一致；盲审提示词仍只含 `{problem}` 与 `{baseline_context_id}`（本轮 Arm B 免审，未实际发送）。
- 规格校验：`sha256sum -c /home/herenfor/projects/steward-specs/SHA256SUMS` 全部 `OK`。
- 风险门禁：Arm B 的作者 `COMPLETE`、4 条 `VALID` 凭证、单文件源码 diff，满足 clean completion 条件，因此盲审与修复按设计跳过；隐藏裁判随后发现未定义符号，说明该门禁存在假阴性。
- 基线负对照：在未修复的 `cc1c9e7` 上运行同一隐藏裁判，确认它会失败。
- 源 `node_modules` 位于只读文件系统；Vite 需要写 `.vite-temp`，因此使用同内容软链农场 + 可写 `.vite-temp`，两臂与 oracle 共用同一依赖树。

## 局限

- 实网模型输出有随机性；本文件只记录实际运行结果，不对未运行轮次做推断。
- Arm A 的本地环境是受限工作目录 + 命令守卫，不是内核级沙箱；Arm B 的工具执行走 Steward 的 `BatchRunner` 与工作区工具。
- 自然完赛安全上限：Arm A `step_limit=60`；Arm B 作者 45、盲审 6、修复 25；报告对比实际消耗，不设共享 30 步硬预算。
- 风险触发式盲审：作者无改动时跳过；实网 clean completion（`COMPLETE` + `VALID` 验证凭证 + 源码范围 `<=3` 文件）免审；其余风险触发无盘盲审，仅 `NEEDS_FIX` 才修复。
- 隐藏裁判的 App.tsx 检查是源码级检查（`autoCollapsed` 仍传给 `SidebarDrawer`），不渲染完整 App。
- 风险门禁假阴性：Arm B 满足 clean completion 条件（`COMPLETE` + 4 条 `VALID` + 单文件源码 diff），盲审被跳过；隐藏裁判的“滑出期间打开面板”用例触发 `isSidebarForeground is not defined`，说明“有 VALID 回执”不等于“覆盖了全部交互路径”。
- Arm B 本轮实网 `fold_epochs=0`，缓存经济学门禁未触发折叠；折叠链路只在 `--fake` 自检中覆盖，不能据此推断实网多折叠行为。
- Arm B 作者 45/45 步 `COMPLETE`，恰好用满作者安全上限；虽然状态为 COMPLETE，仍应视为贴着上限运行，不能宣称有充足余量。
- Arm B 的 uncached tokens 略低于 Arm A，但调用数、耗时、请求字节、prompt 与 completion 都更高，且隐藏裁判失败；不能只用单一 token 指标判断成本或质量。
- 只运行 1 轮实网，模型随机性仍存在；不把本轮胜负或成本差异外推到未运行轮次。

## 回归

- `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m pytest -q`：578 passed in 66.47s (0:01:06)，其中 571 项存量全部通过，7 项为 Stage 6.2 验收（5 项 ABI + 2 项折叠/预算）。
- `PYTHONDONTWRITEBYTECODE=1 .venv/bin/python benchmarks/er0252_miniswe_vs_steward.py --fake`：SELF-CHECK PASSED；Arm A/B oracle 全过，baseline 负对照 3 项失败。
- `sha256sum -c /home/herenfor/projects/steward-specs/SHA256SUMS`：全部 `OK`。

## 交付物

- `agent/folding.py`：多代折叠前缀钉死、只读 `fold_budget`。
- `agent/context.py`：暴露 `ContextStore.fold_budget`。
- `tests/test_folding_claims_and_teamwork.py`：新增多代前缀钉死与 `fold_budget` 两项验收单测。
- `benchmarks/er0252_miniswe_vs_steward.py`：缓存经济学 `maybe_fold`、风险触发式 `should_run_blind_review`、自然工程提示与条件式修复。
- `benchmarks/results/er0252-20261128-003531-1.json`：第六轮完整原始数据。
- `benchmarks/results/er0252-20261128-001259-1.json`：第五轮历史原始数据。
- `benchmarks/results/er0252-20261127-235104-1.json`：第四轮历史原始数据。
- `benchmarks/results/er0252-20261127-225949-1.json`：第三轮历史原始数据。
- `benchmarks/results/er0252-20261127-224427-1.json`：Stage 6.1 历史原始数据。
- `benchmarks/results/er0252-20261127-222018-1.json`：Stage 6.0 历史原始数据。
- `benchmarks/results/er0252-20261127-221644-1.json`：第一次尝试原始数据（Arm A 适配器崩溃，保留）。
- `docs/benchmark-er0252-results.md`：本文件。
