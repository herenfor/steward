#!/usr/bin/env python3
"""Large-log, carriage-return, minified-line, and cache-churn benchmark for Steward.

Measures wall-clock latency (ms) and Python heap allocation (tracemalloc KB/MB)
across three deterministic EDA / compiler-heavy workloads:
  A. 120 MB / 1,500,000-line ANSI SGR synthesis/timing log with 5 sparse blocks
  B. 64 MB single-line \\r progress-bar stream (500k frames) + 64 MB minified JSON
  C. 2,000-file multi-file read/grep churn (verifying < 1 MB retained heap)
"""
from __future__ import annotations

import argparse
import asyncio
import gc
import json
import os
from pathlib import Path
import random
import re
import shutil
import statistics
import sys
import tempfile
import time
import tracemalloc

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from steward.bridge import KernelBridge  # noqa: E402
from steward.paths import make_execution_policy  # noqa: E402
from steward.tools import MAX_BASH_BYTES, Tools, _bash_preview  # noqa: E402

WORKLOAD_A_LINES = 1_500_000
WORKLOAD_A_BLOCK_LINES = (200_000, 600_000, 900_000, 1_100_000, 1_450_000)
WORKLOAD_A_PATTERN = r"VIOLATED|ERROR:"
WORKLOAD_A_COLD_OFFSET = 1_200_000
WORKLOAD_A_WARM_COUNT = 20
WORKLOAD_B_CR_FRAMES = 500_000
WORKLOAD_B_JSON_BYTES = 64 * 1024 * 1024
WORKLOAD_C_FILES = 2_000
WORKLOAD_C_LINES_PER_FILE = 2_048
_GREP_HIT_RE = re.compile(r":(\d+): ")


def _ms(t0: float) -> float:
    return (time.perf_counter() - t0) * 1000.0


def _bump_mtime(path: Path, delta_ns: int = 1_000_000) -> None:
    st = path.stat()
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + delta_ns))


def _measure_peak(fn) -> tuple[object, float, float]:
    """Run fn under tracemalloc(1) and return (result, peak_kb, retained_kb)."""
    gc.collect()
    tracemalloc.start(1)
    try:
        res = fn()
        gc.collect()
        cur, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return res, round(peak / 1024.0, 2), round(cur / 1024.0, 2)


def _measure_wall_and_peak(fn, *, pre_peak_hook=None) -> tuple[object, float, float]:
    """Measure undistorted wall-clock ms first, then peak tracemalloc KB."""
    t0 = time.perf_counter()
    res = fn()
    wall_ms = round(_ms(t0), 2)
    if pre_peak_hook is not None:
        pre_peak_hook()
    _, peak_kb, _ = _measure_peak(fn)
    return res, wall_ms, peak_kb


def _parse_grep_result(output: str, expected_lines: tuple[int, ...] | None = None) -> dict:
    no_matches = output.startswith("(no matches")
    matched_lines: list[int] = []
    if not no_matches:
        for row in output.splitlines():
            if row.startswith("... ("):
                continue
            m = _GREP_HIT_RE.search(row)
            if m:
                matched_lines.append(int(m.group(1)))
    info: dict[str, object] = {"hits": len(matched_lines), "no_matches": no_matches}
    if expected_lines is not None:
        found = sum(1 for ln in expected_lines if ln in matched_lines)
        info["blocks_found"] = f"{found}/{len(expected_lines)}"
    return info


def _generate_workload_a_log(dest: Path) -> int:
    stages = ("synth", "place", "cts  ", "route")
    colors = ("32", "36", "90", "34")
    tpl = [
        (f"\x1b[{colors[k & 3]}m[INFO]\x1b[0m [SYN-{k:04d}] opt stage={stages[k & 3]} "
         f"cell=u_core/u_alu/g_{k:04d} slack=+0.{k % 900 + 100:03d} ok\n").encode("ascii")
        for k in range(1000)
    ]
    tpl_blob = b"".join(tpl)
    special: dict[int, bytes] = {}
    for idx, ln in enumerate(WORKLOAD_A_BLOCK_LINES, 1):
        special[ln - 1] = (f"\x1b[33m[WARN]\x1b[0m [STA-201] block={idx} "
                           f"endpoint=u_core/u_pipe_{idx}/q_reg/D clk=sys\n").encode("ascii")
        special[ln] = (f"\x1b[31mERROR:\x1b[0m [STA-901] block={idx} "
                       f"setup slack=-0.{idx}42ns (VIOLATED) path={idx}\n").encode("ascii")
        special[ln + 1] = (f"\x1b[36m[NOTE]\x1b[0m [STA-202] block={idx} "
                           f"arrival=2.842ns required=2.400ns skew=0.05ns\n").encode("ascii")
    with open(dest, "wb") as fh:
        for chunk in range(WORKLOAD_A_LINES // 1000):
            base = chunk * 1000 + 1
            end = base + 999
            overrides = [ln for ln in special if base <= ln <= end]
            if not overrides:
                fh.write(tpl_blob)
            else:
                lines = list(tpl)
                for ln in overrides:
                    lines[ln - base] = special[ln]
                fh.write(b"".join(lines))
    return dest.stat().st_size


def _generate_workload_b_cr(dest: Path) -> int:
    frames = []
    for k in range(1000):
        fill = k % 40
        bar = "#" * fill + "." * (40 - fill)
        frames.append(
            f"\x1b[36m[PLACE]\x1b[0m [{bar}] step={k:04d}/500k iter={k:04d} "
            f"cells=1284000 wns=-0.120ns tns=-4.210ns eta=00:01s\r".encode("ascii")
        )
    chunk = b"".join(frames)
    final = (b"\x1b[32m[PLACE]\x1b[0m [========================================] "
             b"500000/500000 PROGRESS_DONE_FINAL_FRAME wns=-0.012ns\n")
    with open(dest, "wb") as fh:
        for _ in range(WORKLOAD_B_CR_FRAMES // 1000):
            fh.write(chunk)
        fh.write(final)
    return dest.stat().st_size


def _generate_workload_b_json(dest: Path) -> int:
    items = [
        f'{{"id":"c_{k:04d}","type":"NAND2_X1","pins":{{"A":"n_{k:04d}","B":"n_{k + 1:04d}","Y":"n_{k + 2:04d}"}}}},'.encode("ascii")
        for k in range(1000)
    ]
    chunk = b"".join(items)
    target = b'{"id":"c_target","type":"DFF_CRITICAL_ERR","pins":{"D":"n_crit","Q":"n_out"}},'
    header = b'{"netlist":"soc_top","cells":['
    footer = b'{"id":"c_end","type":"BUF_X1"}]}'
    target_pos = int(WORKLOAD_B_JSON_BYTES * 0.92)
    written = 0
    emitted_target = False
    with open(dest, "wb") as fh:
        fh.write(header)
        written += len(header)
        while written + len(chunk) < WORKLOAD_B_JSON_BYTES - len(footer) - len(target):
            fh.write(chunk)
            written += len(chunk)
            if not emitted_target and written >= target_pos:
                fh.write(target)
                written += len(target)
                emitted_target = True
        if not emitted_target:
            fh.write(target)
        fh.write(footer)
    return dest.stat().st_size


def _generate_churn_files(ws: Path, subdir: str, count: int) -> list[str]:
    base_dir = ws / subdir
    base_dir.mkdir(parents=True, exist_ok=True)
    head_lines = [
        f"[INFO] [CHURN-{k:04d}] stage=verify net=u_soc/bus_{k:04d} slack=+0.250ns\n".encode("ascii")
        for k in range(1799)
    ]
    tail_lines = [
        f"[INFO] [CHURN-{k:04d}] stage=verify net=u_soc/bus_{k:04d} slack=+0.250ns\n".encode("ascii")
        for k in range(1800, WORKLOAD_C_LINES_PER_FILE)
    ]
    head_blob = b"".join(head_lines)
    tail_blob = b"".join(tail_lines)
    rels: list[str] = []
    for idx in range(count):
        dp = base_dir / f"d{idx // 100:02d}"
        if idx % 100 == 0:
            dp.mkdir(exist_ok=True)
        fp = dp / f"f{idx:04d}.log"
        hit = f"[WARN] [CHURN-1800] CHURN_TARGET_HIT file=f{idx:04d} status=ok\n".encode("ascii")
        with open(fp, "wb") as fh:
            fh.write(head_blob)
            fh.write(hit)
            fh.write(tail_blob)
        rels.append(f"{subdir}/d{idx // 100:02d}/f{idx:04d}.log")
    return rels


class BenchEnv:
    """Manages KernelBridge, Tools, ExecutionPolicy, and pre-warmed asyncio loop."""

    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp.resolve(strict=True)
        self.ws = self.tmp / "workspace"
        self.spill_dir = self.tmp / "spill"
        self.mount_dir = self.tmp / "mount_reports"
        (self.ws / "src").mkdir(parents=True)
        self.mount_dir.mkdir(parents=True)
        (self.ws / "src" / "top.sv").write_text("module top; endmodule\n", encoding="utf-8")
        (self.ws / "other_small.log").write_text("[INFO] benign workspace log\n", encoding="utf-8")
        (self.mount_dir / "INDEX.md").write_text("# Reports\n- timing.rpt\n", encoding="utf-8")
        (self.mount_dir / "summary.rpt").write_text("[INFO] benign summary\n", encoding="utf-8")
        self.db: KernelBridge | None = None
        self.tools: Tools | None = None
        self.loop: asyncio.AbstractEventLoop | None = None

    def __enter__(self) -> "BenchEnv":
        self.db = KernelBridge(":memory:")
        policy = make_execution_policy(
            read_roots=[self.mount_dir], workspace=self.ws, spill_dir=self.spill_dir,
        )
        self.tools = Tools(
            db=self.db, workspace=self.ws, spill_dir=self.spill_dir, policy=policy,
        )
        self.loop = asyncio.new_event_loop()
        self.loop.run_until_complete(asyncio.to_thread(lambda: None))
        return self

    def __exit__(self, *exc) -> None:
        if self.loop is not None:
            self.loop.close()
        if self.db is not None:
            self.db.close()

    def read(self, file_path: str, *, offset: int = 1, limit: int = 80) -> str:
        assert self.tools is not None
        return self.tools._read({"file_path": file_path, "offset": offset, "limit": limit})

    def grep(self, pattern: str, *, path: str | None = None, include: str | None = None) -> str:
        assert self.tools is not None and self.loop is not None
        args: dict[str, object] = {"pattern": pattern}
        if path is not None:
            args["path"] = path
        if include is not None:
            args["include"] = include
        return self.loop.run_until_complete(self.tools._search("grep", args))


def _bench_read_cold_and_warm(env: BenchEnv, file_path: str, disk_path: Path,
                              offsets: list[int]) -> dict:
    t0 = time.perf_counter()
    cold_out = env.read(file_path, offset=WORKLOAD_A_COLD_OFFSET, limit=80)
    cold_ms = round(_ms(t0), 2)
    assert cold_out.startswith(f"{WORKLOAD_A_COLD_OFFSET}: "), f"unexpected cold read: {cold_out[:80]!r}"
    lats: list[float] = []
    for off in offsets:
        ts = time.perf_counter()
        wout = env.read(file_path, offset=off, limit=80)
        lats.append(_ms(ts))
        assert wout.startswith(f"{off}: "), f"unexpected warm read at {off}: {wout[:80]!r}"
    warm_median_ms = round(statistics.median(lats), 2)
    warm_total_ms = round(sum(lats), 2)
    sample = offsets if warm_median_ms < 50.0 else offsets[:3]
    _, warm_peak_kb, _ = _measure_peak(lambda: [env.read(file_path, offset=o, limit=80) for o in sample])
    _bump_mtime(disk_path)
    _, cold_peak_kb, _ = _measure_peak(lambda: env.read(file_path, offset=WORKLOAD_A_COLD_OFFSET, limit=80))
    return {
        "cold_read": {"wall_ms": cold_ms, "peak_kb": cold_peak_kb},
        "warm_read_20": {
            "median_ms": warm_median_ms, "total_ms": warm_total_ms,
            "peak_kb": warm_peak_kb, "peak_sample_n": len(sample),
        },
    }


def bench_workload_a(env: BenchEnv) -> dict:
    spill_log = env.spill_dir / "logs" / "bash-00000000000000000000000000000001.log"
    ws_log = env.ws / "eda_timing.log"
    mount_rpt = env.mount_dir / "timing.rpt"
    t_gen = time.perf_counter()
    size_bytes = _generate_workload_a_log(spill_log)
    shutil.copyfile(spill_log, ws_log)
    shutil.copyfile(spill_log, mount_rpt)
    gen_ms = round(_ms(t_gen), 2)

    rng = random.Random(20270101)
    offsets = [rng.randint(50_000, WORKLOAD_A_LINES - 10_000) for _ in range(WORKLOAD_A_WARM_COUNT)]

    try:
        def _run_preview():
            with open(spill_log, "rb") as stream:
                return _bash_preview(stream, spill_log, MAX_BASH_BYTES)

        (prev_txt, truncated), prev_ms, prev_peak_kb = _measure_wall_and_peak(_run_preview)
        assert truncated is True and len(prev_txt) > 0

        read_spill = _bench_read_cold_and_warm(env, str(spill_log), spill_log, offsets)
        read_ws = _bench_read_cold_and_warm(env, "eda_timing.log", ws_log, offsets)

        grep_cases = (
            ("spill", {"path": str(spill_log)}, spill_log),
            ("workspace_explicit", {"path": "eda_timing.log"}, ws_log),
            ("workspace_dir_include_log", {"include": "*.log"}, ws_log),
            ("mount_explicit", {"path": str(mount_rpt)}, mount_rpt),
            ("mount_dir", {"path": str(env.mount_dir)}, mount_rpt),
        )
        grep_results: dict[str, dict] = {}
        for label, kwargs, target_disk in grep_cases:
            out, wall_ms, peak_kb = _measure_wall_and_peak(
                lambda kw=kwargs: env.grep(WORKLOAD_A_PATTERN, **kw),
                pre_peak_hook=lambda p=target_disk: _bump_mtime(p),
            )
            parsed = _parse_grep_result(str(out), WORKLOAD_A_BLOCK_LINES)
            grep_results[label] = {
                "wall_ms": wall_ms,
                "peak_kb": peak_kb,
                "peak_mb": round(peak_kb / 1024.0, 2),
                **parsed,
            }
        return {
            "size_mb": round(size_bytes / (1024.0 * 1024.0), 2),
            "lines": WORKLOAD_A_LINES,
            "synth_ms": gen_ms,
            "bash_preview": {
                "wall_ms": prev_ms,
                "peak_kb": prev_peak_kb,
                "peak_mb": round(prev_peak_kb / 1024.0, 2),
                "truncated": truncated,
            },
            "read_spill": read_spill,
            "read_workspace": read_ws,
            "grep": grep_results,
        }
    finally:
        for p in (spill_log, ws_log, mount_rpt):
            p.unlink(missing_ok=True)


def _b_metric(wall_ms: float, peak_kb: float, **extra) -> dict:
    return {
        "wall_ms": wall_ms,
        "peak_kb": peak_kb,
        "peak_mb": round(peak_kb / 1024.0, 2),
        "bounded_lt_2mb": peak_kb < 2048.0,
        **extra,
    }


def bench_workload_b(env: BenchEnv) -> dict:
    spill_cr = env.spill_dir / "logs" / "bash-00000000000000000000000000000002.log"
    ws_json = env.ws / "minified_netlist.json"
    spill_json = env.spill_dir / "logs" / "bash-00000000000000000000000000000003.log"
    cr_bytes = _generate_workload_b_cr(spill_cr)
    json_bytes = _generate_workload_b_json(ws_json)
    shutil.copyfile(ws_json, spill_json)

    try:
        def _prev(p: Path):
            with open(p, "rb") as stream:
                return _bash_preview(stream, p, MAX_BASH_BYTES)

        (cr_prev, cr_trunc), ms, kb = _measure_wall_and_peak(lambda: _prev(spill_cr))
        assert "PROGRESS_DONE_FINAL_FRAME" in cr_prev
        cr_preview_m = _b_metric(ms, kb, truncated=cr_trunc)

        cr_rd, ms, kb = _measure_wall_and_peak(
            lambda: env.read(str(spill_cr), offset=1, limit=20),
            pre_peak_hook=lambda: _bump_mtime(spill_cr),
        )
        assert "PROGRESS_DONE_FINAL_FRAME" in str(cr_rd)
        cr_read_m = _b_metric(ms, kb)

        cr_gp, ms, kb = _measure_wall_and_peak(
            lambda: env.grep("PROGRESS_DONE_FINAL_FRAME", path=str(spill_cr)),
            pre_peak_hook=lambda: _bump_mtime(spill_cr),
        )
        cr_grep_m = _b_metric(ms, kb, **_parse_grep_result(str(cr_gp), (1,)))

        (js_prev, js_trunc), ms, kb = _measure_wall_and_peak(lambda: _prev(spill_json))
        assert js_trunc is True and len(js_prev) > 0
        js_preview_m = _b_metric(ms, kb, truncated=js_trunc)

        js_rd_ws, ms, kb = _measure_wall_and_peak(
            lambda: env.read("minified_netlist.json", offset=1, limit=20),
            pre_peak_hook=lambda: _bump_mtime(ws_json),
        )
        assert str(js_rd_ws).startswith('1: {"netlist":"soc_top"')
        js_read_ws_m = _b_metric(ms, kb)

        js_rd_sp, ms, kb = _measure_wall_and_peak(
            lambda: env.read(str(spill_json), offset=1, limit=20),
            pre_peak_hook=lambda: _bump_mtime(spill_json),
        )
        assert str(js_rd_sp).startswith('1: {"netlist":"soc_top"')
        js_read_sp_m = _b_metric(ms, kb)

        js_gp_ws, ms, kb = _measure_wall_and_peak(
            lambda: env.grep("DFF_CRITICAL_ERR", path="minified_netlist.json"),
            pre_peak_hook=lambda: _bump_mtime(ws_json),
        )
        js_grep_ws_m = _b_metric(ms, kb, **_parse_grep_result(str(js_gp_ws), (1,)))
        js_gp_sp, ms, kb = _measure_wall_and_peak(
            lambda: env.grep("DFF_CRITICAL_ERR", path=str(spill_json)),
            pre_peak_hook=lambda: _bump_mtime(spill_json),
        )
        js_grep_sp_m = _b_metric(ms, kb, **_parse_grep_result(str(js_gp_sp), (1,)))

        return {
            "cr_progress_bar": {
                "size_mb": round(cr_bytes / (1024.0 * 1024.0), 2),
                "cr_frames": WORKLOAD_B_CR_FRAMES,
                "bash_preview": cr_preview_m,
                "read": cr_read_m,
                "grep": cr_grep_m,
            },
            "minified_json": {
                "size_mb": round(json_bytes / (1024.0 * 1024.0), 2),
                "bash_preview": js_preview_m,
                "read_workspace": js_read_ws_m,
                "read_spill": js_read_sp_m,
                "grep_workspace": js_grep_ws_m,
                "grep_spill": js_grep_sp_m,
            },
        }
    finally:
        for p in (spill_cr, ws_json, spill_json):
            p.unlink(missing_ok=True)


def bench_workload_c(env: BenchEnv) -> dict:
    wall_dir = env.ws / "churn_wall"
    mem_dir = env.ws / "churn_mem"
    try:
        rels_wall = _generate_churn_files(env.ws, "churn_wall", WORKLOAD_C_FILES)
        per_file_kb = round((env.ws / rels_wall[0]).stat().st_size / 1024.0, 2)
        t_rd = time.perf_counter()
        for rel in rels_wall:
            out = env.read(rel, offset=1500, limit=20)
            assert out.startswith("1500: ")
        read_wall_ms = round(_ms(t_rd), 2)
        t_gp = time.perf_counter()
        for rel in rels_wall:
            out = env.grep("CHURN_TARGET_HIT", path=rel)
            assert ":1800: " in out
        grep_wall_ms = round(_ms(t_gp), 2)
        shutil.rmtree(wall_dir, ignore_errors=True)

        rels_mem = _generate_churn_files(env.ws, "churn_mem", WORKLOAD_C_FILES)

        def _churn_mem():
            for rel in rels_mem:
                r = env.read(rel, offset=1500, limit=20)
                assert r.startswith("1500: ")
                g = env.grep("CHURN_TARGET_HIT", path=rel)
                assert ":1800: " in g
            return len(rels_mem)

        _, peak_kb, retained_kb = _measure_peak(_churn_mem)
        return {
            "files": WORKLOAD_C_FILES,
            "per_file_kb": per_file_kb,
            "read_wall_ms": read_wall_ms,
            "grep_wall_ms": grep_wall_ms,
            "total_wall_ms": round(read_wall_ms + grep_wall_ms, 2),
            "peak_kb": peak_kb,
            "peak_mb": round(peak_kb / 1024.0, 2),
            "retained_kb": retained_kb,
            "retained_mb": round(retained_kb / 1024.0, 3),
            "bounded_lt_1mb": retained_kb < 1024.0,
        }
    finally:
        shutil.rmtree(wall_dir, ignore_errors=True)
        shutil.rmtree(mem_dir, ignore_errors=True)


def _fmt_mem(kb: float) -> str:
    return f"{kb:.1f} KB ({kb / 1024.0:.2f} MB)"


def _print_summary(report: dict) -> None:
    a, b, c = report["workload_a"], report["workload_b"], report["workload_c"]
    print(f"\n=== Steward Large-Log Benchmark (Python {report['python']}, {report['platform']}) ===")
    print(f"\n## Workload A: {a['size_mb']} MiB / {a['lines']:,}-line ANSI EDA log (5 sparse blocks)")
    print("| Operation | Wall Time | Peak Heap (`tracemalloc`) | Notes / Hits |")
    print("|---|---:|---:|---|")
    bp = a["bash_preview"]
    print(f"| `_bash_preview` | {bp['wall_ms']:.1f} ms | {_fmt_mem(bp['peak_kb'])} | truncated={bp['truncated']} |")
    for tag, rd in (("spill", a["read_spill"]), ("workspace", a["read_workspace"])):
        cr, wr = rd["cold_read"], rd["warm_read_20"]
        print(f"| `read` ({tag}, cold off=1.2M) | {cr['wall_ms']:.1f} ms | {_fmt_mem(cr['peak_kb'])} | limit=80 |")
        print(f"| `read` ({tag}, 20x warm rand) | med {wr['median_ms']:.1f} / tot {wr['total_ms']:.1f} ms "
              f"| {_fmt_mem(wr['peak_kb'])} | sample={wr['peak_sample_n']} |")
    for label, g in a["grep"].items():
        status = "(no matches)" if g["no_matches"] else f"{g['blocks_found']} blocks ({g['hits']} hits)"
        print(f"| `grep` ({label}) | {g['wall_ms']:.1f} ms | {_fmt_mem(g['peak_kb'])} | {status} |")

    cr, js = b["cr_progress_bar"], b["minified_json"]
    print(f"\n## Workload B: {cr['size_mb']} MiB \\r-bar ({cr['cr_frames']:,} frames) + {js['size_mb']} MiB minified JSON")
    print("| Operation | Wall Time | Peak Heap (`tracemalloc`) | < 2 MB? | Notes / Hits |")
    print("|---|---:|---:|:---:|---|")
    for label, m in (
        ("cr-bar `_bash_preview`", cr["bash_preview"]),
        ("cr-bar `read(1, 20)`", cr["read"]),
        ("cr-bar `grep` (spill)", cr["grep"]),
        ("min-json `_bash_preview`", js["bash_preview"]),
        ("min-json `read(1, 20)` (ws)", js["read_workspace"]),
        ("min-json `read(1, 20)` (spill)", js["read_spill"]),
        ("min-json `grep` (ws)", js["grep_workspace"]),
        ("min-json `grep` (spill)", js["grep_spill"]),
    ):
        note = ""
        if "no_matches" in m:
            note = "(no matches)" if m["no_matches"] else f"{m['blocks_found']} ({m['hits']} hits)"
        print(f"| {label} | {m['wall_ms']:.1f} ms | {_fmt_mem(m['peak_kb'])} | "
              f"{'YES' if m['bounded_lt_2mb'] else 'NO'} | {note} |")

    print(f"\n## Workload C: {c['files']:,}-file multi-file read+grep churn ({c['per_file_kb']} KB/file)")
    print(f"- Wall time: read={c['read_wall_ms']:.1f} ms, grep={c['grep_wall_ms']:.1f} ms, total={c['total_wall_ms']:.1f} ms")
    print(f"- Peak heap: {_fmt_mem(c['peak_kb'])}")
    print(f"- Retained heap after gc.collect(): {_fmt_mem(c['retained_kb'])} (< 1 MB: {'YES' if c['bounded_lt_1mb'] else 'NO'})")


def main() -> None:
    parser = argparse.ArgumentParser(description="Steward large-log & streaming benchmark")
    parser.add_argument("--json", type=Path, default=None, help="Write full JSON report to path")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="steward-bench-logs-") as raw_tmp:
        with BenchEnv(Path(raw_tmp)) as env:
            report = {
                "platform": sys.platform,
                "python": sys.version.split()[0],
                "cpu_count": os.cpu_count(),
                "workload_a": bench_workload_a(env),
                "workload_b": bench_workload_b(env),
                "workload_c": bench_workload_c(env),
            }
    _print_summary(report)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
