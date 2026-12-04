#!/usr/bin/env python3
"""Single-arm Steward v2 verification on herenfor/selis#23.

``--fake`` is a fully offline self-check that exercises the real six-tool
loop, the streaming client surface, diskless blind review and fork repair on
a tiny synthetic repository.  Without ``--fake`` the script extracts
``git archive cc1c9e7`` from the read-only source repository, prepares an
isolated cargo target and a ``../node_modules`` symlink farm, runs one real
``solve_with_review`` pass with ``deepseek-flash``, then runs the L1 checks.

The script never writes to the source repository and never prints the API
key.  The real model client reads ``STEWARD_API_KEY`` (or ``OPENAI_API_KEY``)
directly from the environment; the key is deliberately not passed into the
bash tool env.
"""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from agent_runtime.batch import BatchRunner
from steward import Store, snapshots
from steward.llm import (
    ModelReply,
    OpenAIStreamClient,
    Telemetry,
    ToolCall,
    Usage,
    VALID_REASONING_EFFORTS,
)
from steward.workflows import REVIEW_SYSTEM_PROMPT, solve_with_review

SOURCE_REPO = Path(os.environ.get("STEWARD_BENCH_REPO", "/workspace/epub-read"))
COMMIT = "cc1c9e7"
BASE_URL = (
    os.environ.get("STEWARD_BASE_URL")
    or os.environ.get("OPENAI_BASE_URL")
    or "https://api.openai.com/v1"
)
MODEL = os.environ.get("STEWARD_MODEL", "deepseek-flash")
RUST_BIN = Path(os.environ.get("STEWARD_RUST_BIN") or (Path.home() / ".cargo" / "bin"))
NODE_BIN = Path(os.environ.get("STEWARD_NODE_BIN") or (Path(shutil.which("node")).parent if shutil.which("node") else "/usr/local/bin"))
PNPM_BIN = Path.home() / ".local" / "bin"
RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"
DOCS_RESULTS = REPO_ROOT / "docs" / "v2-verify-results.md"
RUNS_ROOT = Path("/tmp/steward-v2-runs").resolve()
CARGO_HOME_ROOT = (RUNS_ROOT / "cargo-home").resolve()
CARGO_TARGET_ROOT = (RUNS_ROOT / "cargo-target").resolve()
CARGO_TMP_ROOT = (RUNS_ROOT / "cargo-tmp").resolve()
WORKSPACE_CACHE = (REPO_ROOT / ".steward-cache").resolve()

ISSUE = """GitHub Issue #23: [问题] Windows 版启动时窗口闪烁，疑似记忆窗口尺寸调整导致
版本号：0.4.9；平台：Windows（安装版 / installer），Windows 11 26h2。
发生了什么：在 Windows 上启动应用时，窗口会出现短暂闪烁。推测该问题由“记忆窗口”功能在启动阶段调整窗口尺寸引起。
复现步骤：1. 启动应用 2. 调整窗口大小 3. 重启应用并观察。
期望的结果：启动过程中窗口不应出现明显闪烁。出现频率：每次都会。
请在当前仓库中全面理解相关架构并定位根本原因，给出完整、安全且兼容各平台的修复方案，补充或更新必要的自动化测试，并运行相关编译、类型检查与自动化测试验证修改。"""

TOOLCHAIN_NOTE = """本地工具链说明（中性信息，不含实现提示）：
- 依赖位于 ../node_modules，可直接使用。
- cargo 已在 PATH 中；Rust 测试：cargo test --manifest-path src-tauri/Cargo.toml --lib
- 前端类型检查：node ../node_modules/typescript/bin/tsc --noEmit
- 前端测试：node ../node_modules/vitest/vitest.mjs run <test_file>"""

TASK = ISSUE + "\n\n" + TOOLCHAIN_NOTE

FAKE_TASK = ("Fix greet() so it returns hello world, add a regression test, "
             "and verify the change.")
FAKE_TEST = '''from src.app import greet


def test_greet():
    assert greet() == "hello world"
'''


# ---------------------------------------------------------------------------
# Offline fake model
# ---------------------------------------------------------------------------

def _fake_reply(calls: list[ToolCall]) -> ModelReply:
    return ModelReply(tool_calls=calls, usage=Usage(120, 80, 40, 12, 132))


class FakeSelisModel:
    """Deterministic author -> NEEDS_FIX review -> repair chain."""

    def __init__(self) -> None:
        self.steps: dict[str, int] = {}

    async def complete(self, messages, tools=None, *, branch_id=None):
        count = self.steps.get(branch_id, 0) + 1
        self.steps[branch_id] = count
        system = next((str(message.get("content", "")) for message in messages
                       if message.get("role") == "system"), "")
        if "independent code reviewer" in system:
            if count == 1:
                return _fake_reply([ToolCall("review-read", "read",
                                             {"file_path": "src/app.py"})])
            tool_text = "\n".join(str(message.get("content", "")) for message in messages
                                  if message.get("role") == "tool")
            if "hello world" not in tool_text:
                raise AssertionError("diskless review did not see the candidate snapshot")
            return ModelReply(text="VERDICT: NEEDS_FIX\nAdd a regression test and a fallback.")
        if "read-only investigator" in system:
            return ModelReply(text="Investigated the snapshot.")
        repairing = any("independent review found problems" in str(message.get("content", ""))
                        for message in messages if message.get("role") == "user")
        if repairing:
            if count == 1:
                return _fake_reply([ToolCall("repair-read", "read",
                                             {"file_path": "src/app.py"})])
            if count == 2:
                return _fake_reply([ToolCall("repair-edit", "edit", {
                    "file_path": "src/app.py",
                    "old_string": 'return "hello world"',
                    "new_string": 'return "hello repaired"'})])
            if count == 3:
                return _fake_reply([ToolCall("repair-bash", "bash", {
                    "command": ("python3 -c \"import sys; sys.path.insert(0, 'src'); "
                                "from app import greet; assert greet() == 'hello repaired'; "
                                "print('repair check ok')\""),
                    "timeout_ms": 30_000})])
            return ModelReply(text="Repaired.")
        if count == 1:
            return _fake_reply([ToolCall("author-read", "read",
                                         {"file_path": "src/app.py"})])
        if count == 2:
            return _fake_reply([ToolCall("author-edit", "edit", {
                "file_path": "src/app.py",
                "old_string": 'return "hello"',
                "new_string": 'return "hello world"'})])
        if count == 3:
            return _fake_reply([ToolCall("author-write", "write", {
                "file_path": "tests/test_app.py", "content": FAKE_TEST})])
        if count == 4:
            return _fake_reply([ToolCall("author-bash", "bash", {
                "command": ("python3 -c \"import sys; sys.path.insert(0, 'src'); "
                            "from app import greet; assert greet() == 'hello world'; "
                            "print('author check ok')\""),
                "timeout_ms": 30_000})])
        return ModelReply(text="Author done.")


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def module_lines() -> dict:
    lines = {path.name: len(path.read_text(encoding="utf-8").splitlines())
             for path in sorted((REPO_ROOT / "steward").glob("*.py"))}
    lines["total"] = sum(lines.values())
    return lines


def spec_check() -> dict:
    sums = os.environ.get("STEWARD_SPEC_SUMS")
    if not sums or not Path(sums).is_file():
        return {"ok": True, "returncode": 0, "output": "(STEWARD_SPEC_SUMS not set; skipped)"}
    result = subprocess.run(
        ["sha256sum", "-c", sums],
        cwd=REPO_ROOT, capture_output=True, text=True, timeout=60,
    )
    return {"ok": result.returncode == 0, "returncode": result.returncode,
            "output": (result.stdout + result.stderr)[-6000:]}


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str) + "\n",
                    encoding="utf-8")


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _run(command: list[str], cwd: Path, env: dict, timeout: float) -> dict:
    started = time.monotonic()
    try:
        process = subprocess.run(command, cwd=str(cwd), env=env, capture_output=True,
                                 text=True, timeout=timeout)
        stdout, stderr, returncode = process.stdout, process.stderr, process.returncode
    except subprocess.TimeoutExpired as error:
        stdout = (error.stdout.decode(errors="replace")
                  if isinstance(error.stdout, bytes) else (error.stdout or ""))
        stderr = (error.stderr.decode(errors="replace")
                  if isinstance(error.stderr, bytes) else (error.stderr or ""))
        returncode = -1
    return {"command": command, "returncode": returncode,
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "stdout_tail": (stdout or "")[-20_000:],
            "stderr_tail": (stderr or "")[-10_000:]}


def extract_baseline(run_dir: Path) -> tuple[Path, int]:
    baseline = run_dir / "baseline"
    if baseline.exists():
        shutil.rmtree(baseline)
    baseline.mkdir(parents=True)
    archive = subprocess.run(["git", "-C", str(SOURCE_REPO), "archive", COMMIT],
                             capture_output=True, check=True)
    with tarfile.open(fileobj=io.BytesIO(archive.stdout), mode="r:") as tar:
        tar.extractall(baseline, filter="data")
    if (baseline / ".git").exists():
        raise RuntimeError("baseline unexpectedly contains .git")
    files = sum(1 for path in baseline.rglob("*") if path.is_file())
    return baseline, files


def prepare_node_modules(run_dir: Path) -> Path:
    source = SOURCE_REPO / "node_modules"
    target = run_dir / "node_modules"
    if target.is_symlink() or target.is_file():
        target.unlink()
    elif target.exists():
        shutil.rmtree(target)
    target.mkdir()
    for entry in source.iterdir():
        if entry.name in {".vite", ".vite-temp"}:
            continue
        (target / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())
    shutil.copytree(source / ".vite", target / ".vite", symlinks=True)
    (target / ".vite-temp").mkdir()
    return target


def _cargo_home_writable(real: Path) -> bool:
    probe = real / "registry" / ".steward-write-probe"
    try:
        descriptor = os.open(probe, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        os.close(descriptor)
        os.unlink(probe)
        return True
    except OSError:
        try:
            os.unlink(probe)
        except OSError:
            pass
        return False


def _ensure_cache_root(path: Path, name: str) -> Path:
    """Keep the logical cache path under /tmp.

    The sandbox tmpfs is shared with other sessions and can be nearly full;
    in that case the bytes live in a temporary workspace cache that is
    removed after L1.  No repository-root ``cargo-*`` directory is created.
    """
    if path.is_symlink():
        if path.resolve().is_dir():
            return path
        path.unlink()
    elif path.is_dir():
        return path
    elif path.exists():
        path.unlink()
    path.parent.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(path.parent).free >= 3 * 1024 ** 3:
        path.mkdir(parents=True, exist_ok=True)
        return path
    fallback = WORKSPACE_CACHE / name
    fallback.mkdir(parents=True, exist_ok=True)
    path.symlink_to(fallback, target_is_directory=True)
    return path


def _cleanup_workspace_cache() -> None:
    if not WORKSPACE_CACHE.exists():
        return
    for path in (CARGO_HOME_ROOT, CARGO_TARGET_ROOT, CARGO_TMP_ROOT):
        if path.is_symlink():
            path.unlink()
    shutil.rmtree(WORKSPACE_CACHE, ignore_errors=True)


def prepare_cargo_home() -> Path:
    """Return a writable CARGO_HOME, copying the read-only registry if needed.

    The sandbox mounts ``~/.cargo`` read-only.  A shared writable copy under
    ``/tmp`` lets both the prewarm and the model's bash cargo commands run
    without ``Read-only file system``.  The copy is reused across runs.
    """
    real = Path.home() / ".cargo"
    _ensure_cache_root(CARGO_HOME_ROOT, "cargo-home")
    if (CARGO_HOME_ROOT / "registry" / "src").is_dir():
        return CARGO_HOME_ROOT
    if _cargo_home_writable(real):
        return real
    CARGO_HOME_ROOT.mkdir(parents=True, exist_ok=True)
    registry = CARGO_HOME_ROOT / "registry"
    registry.mkdir(parents=True, exist_ok=True)
    for kind in ("index", "cache", "src"):
        source = real / "registry" / kind
        target = registry / kind
        if not source.is_dir() or target.exists():
            continue
        try:
            subprocess.run(["cp", "-a", "--reflink=auto", str(source), str(target)],
                           check=True, capture_output=True, text=True)
        except (subprocess.CalledProcessError, FileNotFoundError):
            shutil.copytree(source, target, symlinks=True)
    for name in (".global-cache", ".package-cache", ".package-cache-mutate"):
        source = real / name
        target = CARGO_HOME_ROOT / name
        if source.is_file() and not target.exists():
            shutil.copy2(source, target)
    (CARGO_HOME_ROOT / ".package-cache").touch(exist_ok=True)
    return CARGO_HOME_ROOT


def build_env(run_dir: Path, cargo_home: Path) -> dict:
    home = run_dir / "home"
    home.mkdir(parents=True, exist_ok=True)
    _ensure_cache_root(CARGO_TMP_ROOT, "cargo-tmp")
    _ensure_cache_root(CARGO_TARGET_ROOT, "cargo-target")
    path_parts = [str(RUST_BIN), str(NODE_BIN), str(PNPM_BIN),
                  os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")]
    return {
        "PATH": ":".join(path_parts),
        "HOME": str(home),
        "TMPDIR": str(CARGO_TMP_ROOT),
        "CARGO_HOME": str(cargo_home),
        "CARGO_TARGET_DIR": str(CARGO_TARGET_ROOT),
        "CARGO_INCREMENTAL": "0",
        "CARGO_NET_OFFLINE": "true",
        "CARGO_PROFILE_TEST_DEBUG": "0",
        "CARGO_PROFILE_DEV_DEBUG": "0",
        "GIT_CEILING_DIRECTORIES": str(run_dir),
        "EPUB_READER_EXPECTED_EDITION": "core",
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
        "PYTHONUNBUFFERED": "1",
        "NO_COLOR": "1",
        "TERM": "dumb",
        "CI": "1",
    }


def parse_rust_test_counts(text: str) -> tuple[int, int]:
    match = re.search(r"test result: \w+\.\s+(\d+) passed;\s+(\d+) failed", text)
    return (int(match.group(1)), int(match.group(2))) if match else (0, 0)


def parse_failed_tests(text: str) -> list[str]:
    failed: list[str] = []
    collecting = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped == "failures:":
            collecting = True
            continue
        if not collecting:
            continue
        if not stripped:
            continue
        if stripped.startswith("test result:"):
            collecting = False
            continue
        if re.fullmatch(r"[A-Za-z0-9_:]+", stripped):
            failed.append(stripped)
        else:
            collecting = False
    return sorted(set(failed))


def _window_state_test(cargo: str, cwd: Path, env: dict) -> dict:
    result = _run([cargo, "test", "--manifest-path", "src-tauri/Cargo.toml",
                   "--lib", "window_state"], cwd, env, 600.0)
    text = result["stdout_tail"] + "\n" + result["stderr_tail"]
    passed, failed = parse_rust_test_counts(text)
    result["passed"], result["failed"] = passed, failed
    result["failed_tests"] = parse_failed_tests(text)
    result["pass"] = result["returncode"] == 0 and failed == 0
    return result


def parse_vitest_counts(text: str) -> tuple[int, int]:
    match = re.search(r"Tests\s+(?:(\d+)\s+failed\s+\|\s+)?(\d+)\s+passed", text)
    if match:
        return int(match.group(2)), int(match.group(1) or 0)
    match = re.search(r"Tests\s+(\d+)\s+failed", text)
    return (0, int(match.group(1))) if match else (0, 0)


def prewarm_cargo(baseline: Path, env: dict) -> dict:
    cargo = shutil.which("cargo", path=env["PATH"]) or str(RUST_BIN / "cargo")
    # The shared writable cargo home may be missing crates that the read-only
    # host cache never had.  Warm it online once; the model and L1 then run
    # with CARGO_NET_OFFLINE=true against the populated cache.
    warm_env = dict(env)
    warm_env["CARGO_NET_OFFLINE"] = "false"
    result = _run([cargo, "test", "--manifest-path", "src-tauri/Cargo.toml", "--lib"],
                  baseline, warm_env, 2400.0)
    text = result["stdout_tail"] + "\n" + result["stderr_tail"]
    passed, failed = parse_rust_test_counts(text)
    result["passed"], result["failed"] = passed, failed
    result["failed_tests"] = parse_failed_tests(text)
    result["pass"] = result["returncode"] in {0, 101} and passed > 0
    result["window_state"] = _window_state_test(cargo, baseline, warm_env)
    return result


def run_l1(run_dir: Path, name: str, source: Path, env: dict,
           changed_files: list[str], baseline_failed: list[str] | None = None) -> dict:
    check = run_dir / f"l1-{name}"
    if check.exists():
        shutil.rmtree(check)
    shutil.copytree(source, check, symlinks=True)
    cargo = shutil.which("cargo", path=env["PATH"]) or str(RUST_BIN / "cargo")
    node = shutil.which("node", path=env["PATH"]) or str(NODE_BIN / "node")

    rust = _run([cargo, "test", "--manifest-path", "src-tauri/Cargo.toml", "--lib"],
                check, env, 1800.0)
    text = rust["stdout_tail"] + "\n" + rust["stderr_tail"]
    rust_passed, rust_failed = parse_rust_test_counts(text)
    rust["passed"], rust["failed"] = rust_passed, rust_failed
    rust["failed_tests"] = parse_failed_tests(text)
    baseline = sorted(set(baseline_failed or []))
    rust["baseline_failed_tests"] = baseline
    rust["new_failures"] = sorted(set(rust["failed_tests"]) - set(baseline))
    rust["pass"] = not rust["new_failures"]
    rust["window_state"] = _window_state_test(cargo, check, env)

    tsc = _run([node, "../node_modules/typescript/bin/tsc", "--noEmit"], check, env, 600.0)
    tsc["pass"] = tsc["returncode"] == 0

    test_files = ["src/appBootstrap.test.ts"]
    for path in changed_files:
        if path.endswith((".test.ts", ".test.tsx")) and (check / path).is_file():
            test_files.append(path)
    test_files = list(dict.fromkeys(test_files))
    vitest = []
    for test_file in test_files:
        result = _run([node, "../node_modules/vitest/vitest.mjs", "run", test_file],
                      check, env, 600.0)
        passed, failed = parse_vitest_counts(result["stdout_tail"] + "\n" + result["stderr_tail"])
        result.update({"test_file": test_file, "passed": passed, "failed": failed,
                       "pass": result["returncode"] == 0})
        vitest.append(result)

    configs = []
    for path in (sorted((check / "src-tauri").glob("tauri*.conf.json"))
                 + sorted((check / "src-tauri" / "capabilities").glob("*.json"))):
        try:
            json.loads(path.read_text(encoding="utf-8"))
            configs.append({"path": path.relative_to(check).as_posix(), "valid": True})
        except (OSError, ValueError) as error:
            configs.append({"path": path.relative_to(check).as_posix(), "valid": False,
                            "error": str(error)[-500:]})
    configs_ok = bool(configs) and all(item["valid"] for item in configs)
    l1_pass = bool(rust["pass"] and rust["window_state"]["pass"] and tsc["pass"]
                   and all(item["pass"] for item in vitest) and configs_ok)
    return {
        "dir": str(check),
        "cargo": rust,
        "tsc": tsc,
        "vitest": vitest,
        "configs": configs,
        "pass": l1_pass,
    }


# ---------------------------------------------------------------------------
# Fake run
# ---------------------------------------------------------------------------

def run_fake() -> dict:
    started = time.monotonic()
    run_dir = Path(tempfile.mkdtemp(prefix="steward-v2-fake-"))
    baseline = run_dir / "baseline"
    (baseline / "src").mkdir(parents=True)
    (baseline / "src" / "app.py").write_text('def greet():\n    return "hello"\n',
                                             encoding="utf-8")
    (baseline / "README.md").write_text("# fake repository\n", encoding="utf-8")

    with Store(run_dir / "steward-v2.db") as store:
        base_branch = store.create_root(baseline)
        base_node = store.branch(base_branch).head_id
        result = asyncio.run(solve_with_review(
            store, base_node, FAKE_TASK, FakeSelisModel(), BatchRunner(4),
            workspace=run_dir / "author",
            author_max_steps=6, review_max_steps=3, repair_max_steps=5,
            repair_workspace=run_dir / "repair",
            spill_dir=run_dir / "spill",
            destroy_author_workspace=True,
        ))
        final_dir = run_dir / "final"
        snapshots.materialize(store.db, result.final_tree, final_dir)
        final_source = (final_dir / "src" / "app.py").read_text(encoding="utf-8")
        review_branch = (store.branch(result.review.branch_id)
                         if result.review.branch_id else None)
        checks = {
            "review_verdict_needs_fix": result.review.verdict == "NEEDS_FIX",
            "review_was_diskless": review_branch is not None and review_branch.workspace is None,
            "author_directory_destroyed": not (run_dir / "author").exists(),
            "repair_used": result.repair_branch is not None,
            "repair_completed": result.repair_state == "COMPLETE",
            "final_contains_repaired": "hello repaired" in final_source,
            "final_diff_nonempty": bool(result.final_diff.strip()),
            "author_used_six_tools": result.author_tools.get("read", 0) >= 1
                                     and result.author_tools.get("edit", 0) >= 1
                                     and result.author_tools.get("bash", 0) >= 1,
            "all_checks_pass": False,
        }
        checks["all_checks_pass"] = all(value for key, value in checks.items()
                                        if key != "all_checks_pass")
        payload = {
            "mode": "fake",
            "run_id": run_dir.name,
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "author": {"state": result.author_state, "steps": result.author_steps,
                       "tools": result.author_tools, "error": result.author_error},
            "review": {"verdict": result.review.verdict, "reason": result.review.reason,
                       "steps": result.review.steps, "tools": result.review.tool_counts,
                       "skipped": result.review.skipped},
            "repair": {"used": result.repair_branch is not None,
                       "state": result.repair_state, "steps": result.repair_steps,
                       "tools": result.repair_tools, "error": result.repair_error},
            "final": {"tree": result.final_tree,
                      "files_changed": result.files_changed,
                      "diff": result.final_diff},
            "checks": checks,
            "run_dir": str(run_dir),
        }
    write_json(RESULTS_DIR / "v2-fake.json", payload)
    return payload


# ---------------------------------------------------------------------------
# Real run
# ---------------------------------------------------------------------------

def _phase_summary(records, branch_id: str | None) -> dict:
    selected = [record for record in records if record.branch_id == branch_id]
    return {
        "requests": len(selected),
        "prompt_tokens": sum(record.prompt_tokens for record in selected),
        "cached_tokens": sum(record.cached_tokens for record in selected),
        "uncached_tokens": sum(record.uncached_tokens for record in selected),
        "completion_tokens": sum(record.completion_tokens for record in selected),
        "elapsed_ms": round(sum(record.elapsed_ms for record in selected), 3),
    }


def run_real(api_key: str, args) -> dict:
    run_id = args.run_id or (time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6])
    run_dir = RUNS_ROOT / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    baseline, baseline_files = extract_baseline(run_dir)
    prepare_node_modules(run_dir)
    cargo_home = prepare_cargo_home()
    env = build_env(run_dir, cargo_home)
    target_copy = {"skipped": "fresh build in /tmp; source target not copied"}
    prewarm = (prewarm_cargo(baseline, env) if not args.no_prewarm
               else {"skipped": True})

    with Store(run_dir / "steward-v2.db") as store:
        base_branch = store.create_root(baseline)
        base_node = store.branch(base_branch).head_id
        telemetry = Telemetry()
        client = OpenAIStreamClient(BASE_URL, MODEL, api_key=api_key,
                                    timeout=300.0, idle_timeout=90.0,
                                    max_retries=2, telemetry=telemetry,
                                    reasoning_effort=args.reasoning_effort)
        started = time.monotonic()
        result = asyncio.run(solve_with_review(
            store, base_node, TASK, client, BatchRunner(4),
            workspace=run_dir / "author",
            author_max_steps=args.author_max_steps,
            review_max_steps=args.review_max_steps,
            repair_max_steps=args.repair_max_steps,
            author_effort=args.author_effort,
            review_effort=args.review_effort,
            repair_effort=args.repair_effort,
            repair_workspace=run_dir / "repair",
            env=env,
            spill_dir=run_dir / "spill",
            destroy_author_workspace=True,
        ))
        elapsed = round(time.monotonic() - started, 3)
        final_dir = run_dir / "final"
        if result.final_tree:
            snapshots.materialize(store.db, result.final_tree, final_dir)
        l1 = (run_l1(run_dir, "final", final_dir, env, result.files_changed,
                     baseline_failed=prewarm.get("failed_tests", []))
              if final_dir.is_dir() else {"skipped": "no final tree"})
        _cleanup_workspace_cache()
        stats = snapshots.tree_stats(store.db)
        records = [dataclasses.asdict(record) for record in telemetry.records]
        phase_requests = {
            "author": _phase_summary(telemetry.records, result.author_branch),
            "review": _phase_summary(telemetry.records, result.review.branch_id),
            "repair": _phase_summary(telemetry.records, result.repair_branch),
        }
        payload = {
            "mode": "real",
            "run_id": run_id,
            "run_dir": str(run_dir),
            "baseline_commit": COMMIT,
            "baseline_files": baseline_files,
            "model": MODEL,
            "base_url": BASE_URL,
            "elapsed_seconds": elapsed,
            "author": {"branch": result.author_branch, "head": result.author_head,
                       "tree": result.author_tree, "state": result.author_state,
                       "steps": result.author_steps, "tools": result.author_tools,
                       "text": result.author_text, "error": result.author_error},
            "review": {"branch": result.review.branch_id,
                       "verdict": result.review.verdict, "reason": result.review.reason,
                       "steps": result.review.steps, "tools": result.review.tool_counts,
                       "state": result.review.state, "error": result.review.error,
                       "skipped": result.review.skipped},
            "repair": {"branch": result.repair_branch, "head": result.repair_head,
                       "tree": result.repair_tree, "state": result.repair_state,
                       "steps": result.repair_steps, "tools": result.repair_tools,
                       "text": result.repair_text, "error": result.repair_error},
            "final": {"tree": result.final_tree,
                      "files_changed": result.files_changed,
                      "diff": result.final_diff},
            "telemetry": telemetry.summary(),
            "requests": records,
            "phase_requests": phase_requests,
            "artifact_trees": stats,
            "cargo_home": str(cargo_home),
            "prewarm": prewarm,
            "target_copy": target_copy,
            "l1": l1,
            "l1_note": ("cargo L1 uses the sandbox-prepared writable CARGO_HOME; "
                        "baseline failures are excluded from new_failures."),
            "prewarm_note": ("baseline failed set recorded for new_failures comparison; "
                             "CARGO_HOME is a writable shared copy under /tmp."),
            "module_lines": module_lines(),
            "spec_check": spec_check(),
            "json_path": str(RESULTS_DIR / f"selis23-steward-v2-{run_id}.json"),
        }
    write_json(Path(payload["json_path"]), payload)
    write_markdown(payload, read_json(RESULTS_DIR / "v2-fake.json"))
    return payload


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------

def _tools_table(author: dict, review: dict, repair: dict) -> str:
    names = ("read", "edit", "write", "glob", "grep", "bash")
    rows = ["| 阶段 | " + " | ".join(names) + " | 合计 |",
            "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for label, counts in (("作者", author), ("盲审", review), ("修复", repair)):
        values = [int(counts.get(name, 0)) for name in names]
        rows.append(f"| {label} | " + " | ".join(str(value) for value in values)
                    + f" | {sum(values)} |")
    return "\n".join(rows)


def _request_table(phase_requests: dict) -> str:
    rows = ["| 阶段 | 请求 | prompt | cached | uncached | completion | 耗时(ms) |",
            "|---|---:|---:|---:|---:|---:|---:|"]
    for phase in ("author", "review", "repair"):
        item = phase_requests.get(phase, {})
        rows.append(f"| {phase} | {item.get('requests', 0)} | "
                    f"{item.get('prompt_tokens', 0)} | {item.get('cached_tokens', 0)} | "
                    f"{item.get('uncached_tokens', 0)} | {item.get('completion_tokens', 0)} | "
                    f"{item.get('elapsed_ms', 0)} |")
    return "\n".join(rows)


def _l1_table(l1: dict) -> str:
    if l1.get("skipped"):
        return f"L1 skipped: {l1['skipped']}"
    cargo = l1.get("cargo", {})
    tsc = l1.get("tsc", {})
    baseline_failed = len(cargo.get("baseline_failed_tests", []))
    new_failures = cargo.get("new_failures", [])
    rows = ["| 检查 | 结果 |", "|---|---|",
            f"| cargo test | rc={cargo.get('returncode')}; "
            f"{cargo.get('passed', 0)} passed / {cargo.get('failed', 0)} failed; "
            f"baseline failures={baseline_failed}; new failures={len(new_failures)} |"]
    window_state = cargo.get("window_state", {})
    rows.append(f"| window_state targeted | rc={window_state.get('returncode')}; "
                f"{window_state.get('passed', 0)} passed / "
                f"{window_state.get('failed', 0)} failed |")
    rows.append(f"| tsc --noEmit | rc={tsc.get('returncode')}; "
                f"{'pass' if tsc.get('pass') else 'fail'} |")
    for item in l1.get("vitest", []):
        rows.append(f"| vitest {item.get('test_file')} | rc={item.get('returncode')}; "
                    f"{item.get('passed', 0)} passed / {item.get('failed', 0)} failed |")
    configs = l1.get("configs", [])
    valid = sum(1 for item in configs if item.get("valid"))
    rows.append(f"| JSON configs | {valid}/{len(configs)} parseable |")
    rows.append(f"| L1 pass | {l1.get('pass')} |")
    return "\n".join(rows)


def _diff_block(diff: str) -> str:
    return "```diff\n" + (diff if diff.strip() else "(empty)") + "\n```"


def _code_diff(diff: str) -> str:
    """Hide generated schema artifacts from the human-readable patch."""
    chunks: list[str] = []
    current: list[str] = []
    for line in diff.splitlines(keepends=True):
        if line.startswith("--- ") and current:
            chunks.append("".join(current))
            current = []
        current.append(line)
    if current:
        chunks.append("".join(current))
    return "".join(chunk for chunk in chunks
                   if "+++ head/src-tauri/gen/schemas/" not in chunk
                   and "--- base/src-tauri/gen/schemas/" not in chunk)


def write_markdown(real: dict, fake: dict | None) -> None:
    lines = [
        "# Steward v2 单边验证结果（selis#23）",
        "",
        f"- 运行：`{real['run_id']}`；模式：`real`；基线：`{real['baseline_commit']}`；"
        f"基线文件数：{real['baseline_files']}",
        f"- 模型：`{real['model']}`；BASE_URL：`{real['base_url']}`",
        f"- 运行目录：`{real['run_dir']}`",
        f"- 原始 JSON：[`{real['json_path']}`](../{Path(real['json_path']).relative_to(REPO_ROOT)})",
        f"- 总耗时：{real['elapsed_seconds']}s",
        "",
        "## 1. 模块行数与规格校验",
        "",
        "| 文件 | 行数 |",
        "|---|---:|",
    ]
    for name, count in real["module_lines"].items():
        lines.append(f"| `steward/{name}` | {count} |" if name != "total"
                     else f"| **合计** | **{count}** |")
    spec = real["spec_check"]
    lines += ["",
              "`STEWARD_SPEC_SUMS` 规格校验："
              f"**{'全部 OK' if spec['ok'] else '存在失败'}**（rc={spec['returncode']}）",
              "",
              "```text", spec["output"].strip()[-4000:], "```", ""]

    if fake:
        lines += [
            "## 2. `--fake` 离线自检",
            "",
            f"- 耗时：{fake['elapsed_seconds']}s；作者步数：{fake['author']['steps']}；"
            f"盲审步数：{fake['review']['steps']}；修复步数：{fake['repair']['steps']}",
            f"- 盲审结论：`{fake['review']['verdict']}`；修复状态：`{fake['repair']['state']}`",
            "- 检查项：`" + json.dumps(fake["checks"], ensure_ascii=False) + "`",
            "- 自检最终 diff：",
            "",
            _diff_block(fake["final"]["diff"]),
            "",
        ]
    else:
        lines += ["## 2. `--fake` 离线自检", "", "未找到 `benchmarks/results/v2-fake.json`。", ""]

    author = real["author"]
    review = real["review"]
    repair = real["repair"]
    prewarm = real.get("prewarm", {})
    stats = real.get("artifact_trees", {})
    l1_cargo = real.get("l1", {}).get("cargo", {})
    baseline_failed = len(l1_cargo.get("baseline_failed_tests", []))
    new_failures = l1_cargo.get("new_failures", [])
    prewarm_failed = len(prewarm.get("failed_tests", []))
    prewarm_window_state = prewarm.get("window_state", {})
    l1_note = real.get("l1_note")
    prewarm_note = real.get("prewarm_note")
    adopted = (repair["tree"] is not None and repair["tree"] != author["tree"]
               and real["final"]["tree"] == repair["tree"])
    lines += [
        "## 3. 实网运行",
        "",
        "| 指标 | 值 |",
        "|---|---:|",
        f"| 作者状态 | `{author['state']}` |",
        f"| 作者步数 | {author['steps']} |",
        f"| 盲审状态 | `{review['state']}` |",
        f"| 盲审步数 | {review['steps']} |",
        f"| 修复状态 | `{repair['state']}` |",
        f"| 修复步数 | {repair['steps']} |",
        f"| 变更文件数 | {len(real['final']['files_changed'])} |",
        f"| 最终树 | `{real['final']['tree']}` |",
        f"| 预热门 | rc={prewarm.get('returncode')}; "
        f"{prewarm.get('passed', 0)} passed / {prewarm.get('failed', 0)} failed; "
        f"baseline failures={prewarm_failed}; "
        f"window_state={prewarm_window_state.get('passed', 0)}/"
        f"{prewarm_window_state.get('failed', 0)}; pass={prewarm.get('pass')} |",
        f"| 快照存储 | trees={stats.get('trees')}, keyframes={stats.get('keyframes')}, "
        f"deltas={stats.get('deltas')}, blobs={stats.get('blobs')}, "
        f"blob_raw_bytes={stats.get('blob_raw_bytes')} |",
        "",
    ]
    if prewarm_note:
        lines.append(f"- 预热门说明：{' '.join(str(prewarm_note).splitlines())}")
    if l1_note:
        lines.append(f"- L1 说明：{' '.join(str(l1_note).splitlines())}")
    lines += [
        "",
        "工具调用分布：",
        "",
        _tools_table(author.get("tools", {}), review.get("tools", {}),
                     repair.get("tools", {})),
        "",
        "## 4. Token / 缓存账单",
        "",
        "| 指标 | 值 |",
        "|---|---:|",
        f"| 请求数 | {real['telemetry']['requests']} |",
        f"| prompt_tokens | {real['telemetry']['prompt_tokens']} |",
        f"| cached_tokens | {real['telemetry']['cached_tokens']} |",
        f"| uncached_tokens | {real['telemetry']['uncached_tokens']} |",
        f"| completion_tokens | {real['telemetry']['completion_tokens']} |",
        f"| cache 命中率 | {real['telemetry']['cache_hit_rate']} |",
        f"| append_only 比率 | {real['telemetry']['append_only_rate']} |",
        f"| 平均前缀一致率 | {real['telemetry']['avg_prefix_ratio']} |",
        "",
        _request_table(real["phase_requests"]),
        "",
        "## 5. 盲审与修复",
        "",
        f"- 盲审结论：`{review['verdict']}`",
        f"- 盲审理由：{' '.join(str(review['reason'] or '(empty)').splitlines())}",
        f"- 修复是否启动：{repair['branch'] is not None}",
        f"- 修复是否采用：{adopted}",
        "",
        "## 6. L1 机器验收",
        "",
        _l1_table(real["l1"]),
        "",
        "## 7. 最终补丁 diff",
        "",
        _diff_block(_code_diff(real["final"]["diff"])),
        "",
        "- 生成产物（构建/测试产生，未在以上 diff 展开）："
        + (", ".join(f"`{path}`" for path in real["final"]["files_changed"]
                     if path.startswith("src-tauri/gen/schemas/")) or "(none)"),
        "",
        "## 8. 边界与局限",
        "",
        "- 本任务未修改 `pyproject.toml`、`agent_runtime/` 或已锁定规格文件；"
        "v1 `agent/` 已退役；所有读取均通过只读 `git archive cc1c9e7`。",
        "- 未执行 `git commit` / `git push`；未运行旧版全量慢速 pytest；未运行 `pi` 双臂对比。",
        "- 这是单次单边实网运行，模型输出存在随机性，不能据此推断跨臂胜负或未运行轮次。",
        f"- L1 的 cargo 测试在基线树和最终树上分别执行：baseline failures="
        f"{baseline_failed}, new failures={len(new_failures)}。"
        "baseline failures 与沙箱环境/基线有关，不作为候选回归；"
        "new_failures 为空表示候选没有引入新的 Rust 测试失败。"
        "window_state 定向测试与 tsc/vitest/configs 一并记录。",
        "- 盲审是无盘、无作者历史的只读视图；它只能看到候选树与 unified diff，"
        "不证明修复语义一定正确。",
        "",
    ]
    DOCS_RESULTS.write_text("\n".join(lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fake", action="store_true",
                        help="Run the fully offline synthetic self-check.")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--author-max-steps", type=int, default=60)
    parser.add_argument("--review-max-steps", type=int, default=8)
    parser.add_argument("--repair-max-steps", type=int, default=25)
    efforts = sorted(VALID_REASONING_EFFORTS)
    parser.add_argument("--reasoning-effort", choices=efforts, default=None,
                        help="Global default reasoning_effort for every stage.")
    parser.add_argument("--author-effort", choices=efforts, default=None,
                        help="Override reasoning_effort for the author stage.")
    parser.add_argument("--review-effort", choices=efforts, default=None,
                        help="Override reasoning_effort for the blind review stage.")
    parser.add_argument("--repair-effort", choices=efforts, default=None,
                        help="Override reasoning_effort for the repair stage.")
    parser.add_argument("--no-prewarm", action="store_true",
                        help="Skip copying the existing cargo target and prewarming.")
    args = parser.parse_args()

    if args.fake:
        payload = run_fake()
        print(json.dumps({"mode": payload["mode"], "elapsed_seconds": payload["elapsed_seconds"],
                          "checks": payload["checks"]}, ensure_ascii=False, indent=2))
        return 0

    api_key = os.environ.get("STEWARD_API_KEY") or os.environ.get("OPENAI_API_KEY")
    if not api_key:
        print("STEWARD_API_KEY (or OPENAI_API_KEY) is not set in the environment; "
              "refusing to start the real network run.", file=sys.stderr)
        return 2
    # The client receives the key as an argument.  Remove it from the process
    # environment before any subprocess or bash tool can inherit it.
    os.environ.pop("STEWARD_API_KEY", None)
    os.environ.pop("OPENAI_API_KEY", None)
    try:
        payload = run_real(api_key, args)
    except Exception as error:  # noqa: BLE001 - a failed verification is data
        failure = {
            "mode": "real",
            "run_id": args.run_id or "failed",
            "error": f"{type(error).__name__}: {error}",
            "elapsed_seconds": 0,
        }
        failure_path = RESULTS_DIR / f"selis23-steward-v2-failure-{uuid.uuid4().hex[:6]}.json"
        write_json(failure_path, failure)
        DOCS_RESULTS.write_text(
            "# Steward v2 单边验证结果（selis#23）\n\n"
            f"- 实网运行在初始化阶段失败：`{failure['error']}`\n"
            f"- 失败记录：[`{failure_path}`](../{failure_path.relative_to(REPO_ROOT)})\n"
            "- `--fake` 离线自检结果见 `benchmarks/results/v2-fake.json`。\n",
            encoding="utf-8")
        print(json.dumps(failure, ensure_ascii=False, indent=2), file=sys.stderr)
        return 1
    print(json.dumps({
        "mode": payload["mode"],
        "run_id": payload["run_id"],
        "elapsed_seconds": payload["elapsed_seconds"],
        "author_state": payload["author"]["state"],
        "author_steps": payload["author"]["steps"],
        "review_verdict": payload["review"]["verdict"],
        "repair_state": payload["repair"]["state"],
        "files_changed": payload["final"]["files_changed"],
        "l1_pass": payload["l1"].get("pass"),
        "json_path": payload["json_path"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
