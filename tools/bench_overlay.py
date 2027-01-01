#!/usr/bin/env python3
"""Apples-to-apples OverlayFS benchmark against LayerFS and AgentFS workloads.

Reproduces:
  1. LayerFS tiny-files (1k, 10k, 100k; T1 stat, T2 cat, T3 du+find, T4 edit-10, N1 mv, N2 rm-rf)
  2. LayerFS everyday (10k x 1.5KB) + concurrent-commits (K=2, 4, 8 parallel branches)
  3. LayerFS warm-merge:
     - MultiLib-C (GNU make + gcc) C0/C1a/C1b/C2/C8 stale-object safety
     - Rust/Cargo multi-crate warm incremental build via --sandbox-exec --logical-cwd
  4. AgentFS 60,000-file node_modules monorepo K=4 zero-copy scale test
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from steward import overlay, race_apply, session, snapshots  # noqa: E402
from steward.bridge import KernelBridge, resolve_binary  # noqa: E402


def _ms(t0: float) -> float:
    return (time.perf_counter() - t0) * 1000.0


def _dir_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for root, _, files in os.walk(path, followlinks=False):
        for f in files:
            try:
                total += os.lstat(os.path.join(root, f)).st_size
            except OSError:
                pass
    return total


def _populate_tiny_files(ws: Path, count: int) -> None:
    rng = random.Random(1)
    block = rng.randbytes(4097 + 64)
    ws.mkdir(parents=True, exist_ok=True)
    for d in range((count + 99) // 100):
        dp = ws / f"d{d}"
        dp.mkdir(exist_ok=True)
        limit = min(100, count - d * 100)
        for j in range(limit):
            idx = d * 100 + j
            sz = (idx * 37) % 4097
            off = idx % 64
            (dp / f"f{j}").write_bytes(block[off : off + sz])


def _run_tiny_case(
    db: KernelBridge,
    ws: Path,
    base_tree: str,
    staging_parent: Path,
    mode: str,
    cmd: str,
    repeats: int = 3,
) -> dict[str, float]:
    os.environ["STEWARD_OVERLAY"] = mode
    mounts, execs, commits, unmounts = [], [], [], []
    for r in range(repeats):
        stage = staging_parent / f"run-{mode}-{r}"
        target = stage / "c0"
        t0 = time.perf_counter()
        snapshots.materialize_scratch(
            db, base_tree, [target],
            lower_workspace=ws if mode != "off" else None,
            lower_tree_id=base_tree if mode != "off" else None,
        )
        mounts.append(_ms(t0))

        t1 = time.perf_counter()
        subprocess.run(["bash", "-c", cmd], cwd=target, check=True)
        execs.append(_ms(t1))

        t2 = time.perf_counter()
        snapshots.capture(db, target, base_tree_id=base_tree)
        commits.append(_ms(t2))

        t3 = time.perf_counter()
        snapshots.cleanup_scratch_root(stage, db=db)
        unmounts.append(_ms(t3))
    return {
        "mount_ms": round(statistics.median(mounts), 2),
        "exec_ms": round(statistics.median(execs), 2),
        "commit_ms": round(statistics.median(commits), 2),
        "unmount_ms": round(statistics.median(unmounts), 2),
    }


def bench_tiny_files(tmp: Path) -> dict:
    results: dict[str, dict] = {}
    cases = [
        ("T1_stat_all", "find . -type f -exec stat -c '%s' {} + >/dev/null"),
        ("T2_cat_all", "find . -type f -exec cat {} + >/dev/null"),
        ("T3_du_find", "du -s . >/dev/null && find . | wc -l >/dev/null"),
        ("T4_edit_10", "for i in $(seq 0 9); do printf x >> d0/f$i; done"),
    ]
    for n, label in ((1000, "1k"), (10000, "10k"), (100000, "100k")):
        ws = tmp / f"tiny-{label}"
        _populate_tiny_files(ws, n)
        db_path = tmp / f"tiny-{label}.sqlite"
        pool_path = tmp / f"tiny-{label}-pool.sqlite"
        os.environ["STEWARD_OVERLAY"] = "require"
        with KernelBridge(db_path, blob_pool=pool_path, timeout=180.0) as db:
            t_imp = time.perf_counter()
            base = snapshots.capture(db, ws)
            imp_ms = round(_ms(t_imp), 2)
            tier: dict[str, object] = {"import_ms": imp_ms}
            repeats = 3 if n <= 10000 else 1
            active = list(cases)
            if n == 10000:
                active.extend([
                    ("N1_mv_dir", "mv d0 d0_moved"),
                    ("N2_rm_1000", "rm -rf d0 d1 d2 d3 d4 d5 d6 d7 d8 d9"),
                ])
            for cname, cmd in active:
                entry = {
                    "overlay": _run_tiny_case(db, ws, base, tmp / "stg", "require", cmd, repeats),
                }
                if n <= 10000 or cname == "T4_edit_10":
                    entry["copy"] = _run_tiny_case(db, ws, base, tmp / "stg", "off", cmd, 1 if n == 100000 else repeats)
                tier[cname] = entry
            results[label] = tier
        shutil.rmtree(ws, ignore_errors=True)
    return results


def bench_everyday_and_concurrent(tmp: Path) -> dict:
    ws = tmp / "everyday-ws"
    ws.mkdir(parents=True, exist_ok=True)
    payload = b"def fn(x):\n    return x * 2 + 1\n" * 47  # 1,504 bytes
    sample_paths: list[str] = []
    for d in range(200):
        dp = ws / f"pkg_{d:03d}"
        dp.mkdir(exist_ok=True)
        for j in range(50):
            rel = f"pkg_{d:03d}/mod_{j:02d}.py"
            (ws / rel).write_bytes(payload)
            if len(sample_paths) < 2000 and (d * 50 + j) % 5 == 0:
                sample_paths.append(rel)

    db_path = tmp / "everyday.sqlite"
    pool_path = tmp / "everyday-pool.sqlite"
    out: dict[str, object] = {}
    os.environ["STEWARD_OVERLAY"] = "require"
    with KernelBridge(db_path, blob_pool=pool_path, timeout=120.0) as db:
        t0 = time.perf_counter()
        base = snapshots.capture(db, ws)
        import_ms = round(_ms(t0), 2)

        for mode_label, mode in (("overlay", "require"), ("copy", "off")):
            os.environ["STEWARD_OVERLAY"] = mode
            stg = tmp / f"ev-{mode_label}"
            c0 = stg / "c0"
            t_m = time.perf_counter()
            snapshots.materialize_scratch(
                db, base, [c0],
                lower_workspace=ws if mode != "off" else None,
                lower_tree_id=base if mode != "off" else None,
            )
            mount_ms = round(_ms(t_m), 2)
            scratch_bytes = _dir_bytes(stg / ".ovl") if mode != "off" else _dir_bytes(c0)

            def _walk() -> int:
                cnt = 0
                for r, _, fs in os.walk(c0):
                    for fn in fs:
                        os.lstat(os.path.join(r, fn))
                        cnt += 1
                return cnt

            t_w1 = time.perf_counter()
            _walk()
            walk_first_ms = round(_ms(t_w1), 2)
            t_w2 = time.perf_counter()
            _walk()
            walk_warm_ms = round(_ms(t_w2), 2)

            t_rd = time.perf_counter()
            for rel in sample_paths:
                (c0 / rel).read_bytes()
            read_2k_ms = round(_ms(t_rd), 2)

            (c0 / "pkg_000/mod_00.py").write_bytes(payload + b"# edited\n")
            t_cm = time.perf_counter()
            snapshots.capture(db, c0, base_tree_id=base)
            commit_1_ms = round(_ms(t_cm), 2)

            t_um = time.perf_counter()
            snapshots.cleanup_scratch_root(stg, db=db)
            unmount_ms = round(_ms(t_um), 2)
            out[mode_label] = {
                "import_ms": import_ms,
                "mount_ms": mount_ms,
                "walk_first_ms": walk_first_ms,
                "walk_warm_ms": walk_warm_ms,
                "read_2k_ms": read_2k_ms,
                "commit_1_ms": commit_1_ms,
                "unmount_ms": unmount_ms,
                "scratch_disk_kb": round(scratch_bytes / 1024.0, 2),
            }
    return out


def bench_concurrent_commits(tmp: Path) -> dict:
    ws = tmp / "everyday-ws"
    db_path = tmp / "everyday.sqlite"
    pool_path = tmp / "everyday-pool.sqlite"
    out: dict[str, dict] = {}
    os.environ["STEWARD_OVERLAY"] = "require"
    with KernelBridge(db_path, blob_pool=pool_path, timeout=120.0) as db:
        base = snapshots.capture(db, ws)
        for mode_label, mode in (("overlay", "require"), ("copy", "off")):
            os.environ["STEWARD_OVERLAY"] = mode
            tier = {}
            for k in (2, 4, 8):
                stg = tmp / f"conc-{mode_label}-{k}"
                targets = [stg / f"w{i}" for i in range(k)]
                t_fk = time.perf_counter()
                snapshots.materialize_scratch(
                    db, base, targets,
                    lower_workspace=ws if mode != "off" else None,
                    lower_tree_id=base if mode != "off" else None,
                )
                fork_k_ms = round(_ms(t_fk), 2)
                for i, t in enumerate(targets):
                    (t / f"pkg_{i:03d}/mod_01.py").write_text(f"VAL = {i}\n")

                def _cap(target_dir: Path) -> tuple[float, str]:
                    ts = time.perf_counter()
                    tid = snapshots.capture(db, target_dir, base_tree_id=base)
                    return _ms(ts), tid

                with ThreadPoolExecutor(max_workers=k) as pool:
                    t_all = time.perf_counter()
                    futs = [pool.submit(_cap, t) for t in targets]
                    res = [f.result() for f in futs]
                    wall_ms = round(_ms(t_all), 2)
                lats = [r[0] for r in res]
                merged = snapshots.merge_trees(
                    db, base, [(i + 1, r[1]) for i, r in enumerate(res)],
                )
                assert not merged["conflicts"]
                snapshots.cleanup_scratch_root(stg, db=db)
                tier[f"K={k}"] = {
                    "fork_all_ms": fork_k_ms,
                    "fastest_commit_ms": round(min(lats), 2),
                    "slowest_commit_ms": round(max(lats), 2),
                    "wall_commit_ms": wall_ms,
                }
            out[mode_label] = tier
    shutil.rmtree(ws, ignore_errors=True)
    return out


def bench_warm_merge_c(tmp: Path) -> dict:
    ws = tmp / "multilib-c"
    (ws / "include").mkdir(parents=True)
    (ws / "src").mkdir(parents=True)
    (ws / ".gitignore").write_text("build/\n")
    (ws / "include/common.h").write_text(
        "#ifndef COMMON_H\n#define COMMON_H\n"
        "typedef struct { int a; int b; } Pair;\n"
        "#define MAKE_PAIR(x) ((Pair){ (x), (x) + 10 })\n"
        "int compute_a(void);\nint compute_b(void);\n#endif\n"
    )
    (ws / "src/mod_a.c").write_text('#include "../include/common.h"\nint compute_a(void){ Pair p = MAKE_PAIR(5); return p.a + p.b; }\n')
    (ws / "src/mod_b.c").write_text('#include "../include/common.h"\nint compute_b(void){ Pair p = MAKE_PAIR(7); return p.b; }\n')
    (ws / "src/main.c").write_text(
        '#include <stdio.h>\n#include "../include/common.h"\n'
        'int main(void){ printf("%d\\n", compute_a() + compute_b()); return 0; }\n'
    )
    (ws / "Makefile").write_text(
        "CC=gcc\nCFLAGS=-O2 -Iinclude\nOBJS=build/mod_a.o build/mod_b.o build/main.o\n"
        "build/app: $(OBJS)\n\t$(CC) $(CFLAGS) -o $@ $(OBJS)\n"
        "build/%.o: src/%.c include/common.h\n\t@mkdir -p build\n\t$(CC) $(CFLAGS) -c $< -o $@\n"
    )
    subprocess.run(["make", "-s"], cwd=ws, check=True)
    assert subprocess.check_output([str(ws / "build/app")], text=True).strip() == "37"
    return _run_warm_merge_c_matrix(tmp, ws)


def _run_warm_merge_c_matrix(tmp: Path, template_ws: Path) -> dict:
    new_hdr = (
        "#ifndef COMMON_H\n#define COMMON_H\n"
        "typedef struct { int pad; int a; int b; } Pair;\n"
        "#define MAKE_PAIR(x) ((Pair){ 999, (x), (x) + 100 })\n"
        "int compute_a(void);\nint compute_b(void);\n#endif\n"
    )
    new_mod_b = '#include "../include/common.h"\nint compute_b(void){ Pair p = MAKE_PAIR(8); return p.b; }\n'
    # Expected under new header + new mod_b: compute_a=(5+105)=110, compute_b=108 -> 218.
    # Under stale old-ABI mod_b.o (reading p.a=5 or old offset): returns wrong sum != 218!
    c0_ws = tmp / "c0-trap"
    shutil.copytree(template_ws, c0_ws)
    (c0_ws / "include/common.h").write_text(new_hdr)
    subprocess.run(["gcc", "-O2", "-Iinclude", "-c", "src/mod_a.c", "-o", "build/mod_a.o"], cwd=c0_ws, check=True)
    subprocess.run(["gcc", "-O2", "-Iinclude", "-c", "src/main.c", "-o", "build/main.o"], cwd=c0_ws, check=True)
    fut = time.time() + 10.0
    os.utime(c0_ws / "build/mod_b.o", (fut, fut))
    subprocess.run(["make", "-s"], cwd=c0_ws, check=True)
    c0_val = subprocess.check_output([str(c0_ws / "build/app")], text=True).strip()

    scores: dict[str, str] = {"C0_negative_control_trapped": str(c0_val != "218") + f" (got {c0_val})"}
    os.environ["STEWARD_OVERLAY"] = "require"
    for case, order, skew_s in (("C1a_A_into_B", (1, 2), 0.0), ("C1b_B_into_A", (2, 1), 0.0), ("C8_future_3s_skew", (1, 2), 3.0)):
        passed = 0
        for trial in range(5):
            ws = tmp / f"{case}-{trial}"
            shutil.copytree(template_ws, ws)
            old_mtime = time.time() - 5.0
            for obj in (ws / "build").glob("*"):
                os.utime(obj, (old_mtime, old_mtime))
            with KernelBridge(":memory:") as db:
                base = snapshots.capture(db, ws)
                stg = tmp / f"stg-{case}-{trial}"
                w1, w2 = stg / "w1", stg / "w2"
                snapshots.materialize_scratch(db, base, [w1, w2], lower_workspace=ws, lower_tree_id=base)
                (w1 / "include/common.h").write_text(new_hdr)
                subprocess.run(["make", "-s"], cwd=w1, check=True)
                (w2 / "src/mod_b.c").write_text(new_mod_b)
                subprocess.run(["make", "-s"], cwd=w2, check=True)
                if skew_s > 0:
                    ft = time.time() + skew_s
                    os.utime(w2 / "build/mod_b.o", (ft, ft))
                t1 = snapshots.capture(db, w1, base_tree_id=base)
                t2 = snapshots.capture(db, w2, base_tree_id=base)
                slices = [(1, t1), (2, t2)] if order == (1, 2) else [(1, t2), (2, t1)]
                merged = snapshots.merge_trees(db, base, slices)
                assert not merged["conflicts"]
                snapshots.cleanup_scratch_root(stg, db=db)
                race_apply.apply_tree_delta(db, ws, base, merged["tree_id"], lambda *_: None)
            subprocess.run(["make", "-s"], cwd=ws, check=True)
            if subprocess.check_output([str(ws / "build/app")], text=True).strip() == "218":
                passed += 1
            shutil.rmtree(ws, ignore_errors=True)
        scores[case] = f"{passed}/5"
    return scores


def bench_warm_cargo(tmp: Path) -> dict:
    ws = tmp / "cargo-ws"
    (ws / "common_defs/src").mkdir(parents=True)
    (ws / "engine/src").mkdir(parents=True)
    (ws / "app/src").mkdir(parents=True)
    (ws / ".gitignore").write_text("target/\n")
    (ws / "Cargo.toml").write_text('[workspace]\nresolver = "2"\nmembers = ["common_defs", "engine", "app"]\n')
    (ws / "common_defs/Cargo.toml").write_text('[package]\nname = "common_defs"\nversion = "0.1.0"\nedition = "2021"\n')
    (ws / "common_defs/src/lib.rs").write_text("pub fn base_offset() -> i64 { 40 }\n")
    (ws / "engine/Cargo.toml").write_text(
        '[package]\nname = "engine"\nversion = "0.1.0"\nedition = "2021"\n'
        '[dependencies]\ncommon_defs = { path = "../common_defs" }\n'
    )
    (ws / "engine/src/lib.rs").write_text("pub fn compute(x: i64) -> i64 { x + common_defs::base_offset() }\n")
    (ws / "app/Cargo.toml").write_text(
        '[package]\nname = "app"\nversion = "0.1.0"\nedition = "2021"\n'
        '[dependencies]\ncommon_defs = { path = "../common_defs" }\nengine = { path = "../engine" }\n'
    )
    (ws / "app/src/main.rs").write_text("fn main() { println!(\"{}\", engine::compute(2)); }\n")

    t_cold = time.perf_counter()
    subprocess.run(["cargo", "check", "-q"], cwd=ws, check=True)
    cold_ms = round(_ms(t_cold), 2)
    target_bytes_before = _dir_bytes(ws / "target")
    bridge_bin = str(resolve_binary())

    out: dict[str, object] = {"cold_host_check_ms": cold_ms, "warm_target_mb": round(target_bytes_before / 1048576.0, 2)}
    os.environ["STEWARD_OVERLAY"] = "require"
    with KernelBridge(":memory:") as db:
        base = snapshots.capture(db, ws)
        for label, edit_rel, edit_txt in (
            ("zero_edit", None, None),
            ("leaf_app_edit", "app/src/main.rs", "fn main() { println!(\"{}\", engine::compute(5)); }\n"),
            ("shared_defs_edit", "common_defs/src/lib.rs", "pub fn base_offset() -> i64 { 100 }\n"),
        ):
            stg = tmp / f"cargo-{label}"
            c0 = stg / "c0"
            t_fk = time.perf_counter()
            snapshots.materialize_scratch(db, base, [c0], lower_workspace=ws, lower_tree_id=base)
            fork_ms = round(_ms(t_fk), 2)
            if edit_rel and edit_txt:
                (c0 / edit_rel).write_text(edit_txt)
            t_ck = time.perf_counter()
            proc = subprocess.run(
                [bridge_bin, "--sandbox-exec", "--physical-root", str(c0), "--logical-cwd", str(ws),
                 "--", "cargo", "check", "-v"],
                capture_output=True, text=True, check=True,
            )
            check_ms = round(_ms(t_ck), 2)
            rebuilt = sum(1 for line in proc.stderr.splitlines() if "Running `rustc " in line)
            upper_kb = round(_dir_bytes(stg / ".ovl") / 1024.0, 2)
            snapshots.cleanup_scratch_root(stg, db=db)
            out[label] = {"fork_ms": fork_ms, "cargo_check_ms": check_ms, "crates_rebuilt": rebuilt, "upper_cow_kb": upper_kb}
    out["host_target_unmutated"] = (_dir_bytes(ws / "target") == target_bytes_before)
    shutil.rmtree(ws, ignore_errors=True)
    return out


def bench_agentfs_60k_deps(tmp: Path) -> dict:
    ws = tmp / "agentfs-60k"
    (ws / "src").mkdir(parents=True)
    (ws / ".gitignore").write_text("node_modules/\n")
    (ws / "src/index.js").write_text("console.log('ready');\n")
    for pkg in range(600):
        pd = ws / f"node_modules/pkg_{pkg:03d}"
        pd.mkdir(parents=True)
        for f in range(100):
            (pd / f"m_{f:02d}.js").write_bytes(b"export const v = 1;\n")

    out: dict[str, object] = {}
    os.environ["STEWARD_OVERLAY"] = "require"
    with KernelBridge(":memory:") as db:
        base = snapshots.capture(db, ws)
        stg_ovl = tmp / "ag-ovl"
        targets_ovl = [stg_ovl / f"w{i}" for i in range(4)]
        t0 = time.perf_counter()
        snapshots.materialize_scratch(db, base, targets_ovl, lower_workspace=ws, lower_tree_id=base)
        ovl_fork_k4_ms = round(_ms(t0), 2)
        deps_visible_ovl = all((t / "node_modules/pkg_599/m_99.js").is_file() for t in targets_ovl)
        ovl_disk_kb = round(_dir_bytes(stg_ovl / ".ovl") / 1024.0, 2)
        (targets_ovl[0] / "src/index.js").write_text("console.log('updated');\n")
        t_cap = time.perf_counter()
        snapshots.capture(db, targets_ovl[0], base_tree_id=base)
        ovl_commit_ms = round(_ms(t_cap), 2)
        snapshots.cleanup_scratch_root(stg_ovl, db=db)

        os.environ["STEWARD_OVERLAY"] = "off"
        stg_cp = tmp / "ag-copy"
        targets_cp = [stg_cp / f"w{i}" for i in range(4)]
        t1 = time.perf_counter()
        snapshots.materialize_scratch(db, base, targets_cp)
        for t in targets_cp:
            session.clone_heavy_deps(ws, t)
        cp_fork_k4_ms = round(_ms(t1), 2)
        deps_visible_cp = all((t / "node_modules/pkg_599/m_99.js").is_file() for t in targets_cp)
        snapshots.cleanup_scratch_root(stg_cp, db=db)

    shutil.rmtree(ws, ignore_errors=True)
    out["overlay_K4"] = {
        "fork_4_branches_ms": ovl_fork_k4_ms,
        "all_60k_deps_visible": deps_visible_ovl,
        "commit_1_edit_ms": ovl_commit_ms,
        "scratch_disk_kb": ovl_disk_kb,
    }
    out["copy_K4_default_50k_cap"] = {
        "fork_4_branches_ms": cp_fork_k4_ms,
        "all_60k_deps_visible": deps_visible_cp,
        "note": "exceeds STEWARD_MAX_DEP_FILES=50,000 physical copy ceiling so copy mode drops node_modules",
    }
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Steward OverlayFS vs Copy vs LayerFS/AgentFS benchmark")
    parser.add_argument("--json", type=Path, default=None, help="Write JSON results to path")
    args = parser.parse_args()
    os.environ["STEWARD_MAX_WORKSPACE_FILES"] = "150000"
    os.environ["STEWARD_OVERLAY"] = "require"
    assert overlay.ensure_namespace(), "Linux unprivileged user+mount namespace OverlayFS is required"
    with tempfile.TemporaryDirectory(prefix="steward-bench-") as raw_tmp:
        tmp = Path(raw_tmp)
        report = {
            "platform": sys.platform,
            "kernel": os.uname().release,
            "cpu_count": os.cpu_count(),
            "tiny_files": bench_tiny_files(tmp),
            "everyday_10k": bench_everyday_and_concurrent(tmp),
            "concurrent_commits_10k": bench_concurrent_commits(tmp),
            "warm_merge_multilib_c": bench_warm_merge_c(tmp),
            "warm_cargo_incremental": bench_warm_cargo(tmp),
            "agentfs_60k_node_modules": bench_agentfs_60k_deps(tmp),
        }
    rendered = json.dumps(report, indent=2)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
