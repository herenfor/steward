"""变异测试：把 agent_runtime/ 复制到临时目录，每次只改一处（一个“变异”），跑一遍 tests/，看测试能不能发现。

好的测试：每个变异都至少让一个测试失败（“杀死”变异）。存活的变异说明测试有漏洞。
运行（项目根目录）：.venv/bin/python tools/mutate.py            全部变异
                    .venv/bin/python tools/mutate.py batch.py   只跑 batch.py 里的变异（收尾某一站时用）
每个变异只跑和它所在文件相关的测试（见 RELATED）：别的测试文件根本不用这个文件，不可能发现它。
不并行跑：测试里有耗时断言，机器忙时可能偶发失败，会把本该存活的变异误判为“已杀死”，掩盖测试漏洞。
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# (名字, 文件, 原文, 替换后)
MUTANTS = [
    ("工具异常不捕获（漏出包装函数）", "batch.py",
     "                elif inner.exception() is not None:                 # 只有工具的异常记为 FAILED\n"
     "                    rec.transition(TaskState.FAILED, error=inner.exception(), cleanup=Cleanup.DONE)\n",
     "                elif inner.exception() is not None:\n"
     "                    raise inner.exception()\n"),
    ("超时被记成 FAILED", "batch.py",
     "rec.transition(TaskState.TIMEOUT, cleanup=cleanup)",
     "rec.transition(TaskState.FAILED, cleanup=cleanup)"),
    ("超时把排队时间也算进去", "batch.py",
     "await asyncio.wait({inner}, timeout=spec.timeout)",
     "await asyncio.wait({inner}, timeout=spec.timeout - (time.monotonic() - rec.submitted_at))"),
    ("排队时被取消不写状态", "batch.py",
     "            if inner is None:\n                cleanup = Cleanup.NOT_STARTED\n",
     "            if inner is None:\n                raise\n"),
    ("取消时把所有记录强制改成 CANCELLED", "batch.py",
     "            await self._wait_forwarding_cancels(tasks)\n",
     "            try:\n"
     "                await self._wait_forwarding_cancels(tasks)\n"
     "            except asyncio.CancelledError:\n"
     "                for r in self.records.values():\n"
     "                    r.state = TaskState.CANCELLED\n"
     "                raise\n"),
    ("清理不等宽限期，直接报告完成", "batch.py",
     "        inner.cancel()\n        done, _ = await asyncio.wait({inner}, timeout=self._grace)\n"
     "        return Cleanup.DONE if done else Cleanup.INCOMPLETE\n",
     "        inner.cancel()\n        return Cleanup.DONE\n"),
    ("清理一直等下去（没有宽限期上限）", "batch.py",
     "done, _ = await asyncio.wait({inner}, timeout=self._grace)",
     "done, _ = await asyncio.wait({inner})"),
    ("超时先写状态再清理", "batch.py",
     "                    cleanup = await self._stop(inner)\n"
     "                    rec.transition(TaskState.TIMEOUT, cleanup=cleanup)\n",
     "                    rec.transition(TaskState.TIMEOUT)\n"
     "                    rec.cleanup = await self._stop(inner)\n"),
    ("一次只运行 1 个", "batch.py",
     "self._sem = asyncio.Semaphore(max_concurrency)",
     "self._sem = asyncio.Semaphore(1)"),
    ("汇总把失败也算成成功", "batch.py",
     "counts = Counter(r.state for r in records)",
     "counts = Counter(TaskState.SUCCEEDED if r.state is TaskState.FAILED else r.state for r in records)"),
    ("状态机允许最终状态被覆盖", "task_state.py",
     "    (TaskState.RUNNING, TaskState.CANCELLED),   # 执行中被外部取消\n",
     "    (TaskState.RUNNING, TaskState.CANCELLED),   # 执行中被外部取消\n"
     "    (TaskState.TIMEOUT, TaskState.CANCELLED),\n"),
    ("状态机误拒排队取消", "task_state.py",
     "    (TaskState.PENDING, TaskState.CANCELLED),   # 排队时被外部取消\n", ""),
    ("耗时从提交时算起", "task_state.py",
     "        if new is TaskState.RUNNING:\n            self.started_at = now\n",
     "        if new is TaskState.RUNNING:\n            self.started_at = self.submitted_at\n"),
    # ---- ProcessExecutor（process.py）----
    ("只给直接子进程发信号，不发给进程组", "process.py",
     "os.killpg(self.pgid, sig)", "os.kill(self.pgid, sig)"),
    ("正常退出后不清理残留进程", "process.py",
     "= await _stop_group(group, grace, drain_grace, hurry)\n",
     "= await _stop_group(group, grace, drain_grace, hurry) if status == \"TIMEOUT\" else (False, False, True)\n"),
    ("不创建独立进程组", "process.py",
     "env=env, start_new_session=True)", "env=env)"),
    ("用 proc.wait() 判断直接子进程退出", "process.py",
     "    while proc.returncode is None:\n        await asyncio.sleep(0.01)\n",
     "    await proc.wait()\n"),
    ("有进程逃逸时一直等读取", "process.py",
     "timeout=max(0.0, deadline - asyncio.get_running_loop().time()))", "timeout=None)"),
    ("归属检查不排除 Runtime 自己的组", "process.py",
     "if pgid <= 1 or pgid == os.getpgrp():", "if pgid <= 1:"),
    ("清理结果总是报告完成", "process.py",
     "cleanup = Cleanup.DONE if group_clean and not pending else Cleanup.INCOMPLETE", "cleanup = Cleanup.DONE"),
    ("输出保留开头而不是结尾", "process.py",
     "del self.data[:len(self.data) - self.limit]", "del self.data[self.limit:]"),
    # ---- 第 5 站：SIGTERM → 宽限期 → SIGKILL ----
    ("超时直接 SIGKILL，不先发 SIGTERM", "process.py",
     "    if grace > 0 and not hurry.is_set():\n", "    if False:\n"),
    ("SIGTERM 只发给直接子进程", "process.py",
     "        group.terminate()\n", "        os.kill(group.pgid, signal.SIGTERM)\n"),
    ("发完 SIGTERM 白等满宽限期", "process.py",
     "        if await _group_gone(group, loop.time() + grace, hurry):",
     "        await asyncio.sleep(grace)\n        if not group.has_members():"),
    ("宽限期没有真正等待收尾", "process.py",
     "_group_gone(group, loop.time() + grace, hurry)", "_group_gone(group, loop.time() + min(grace, 0.05), hurry)"),
    ("超时一律报告 returncode=-9", "process.py",
     "CommandResult(status, proc.returncode,", "CommandResult(status, -9 if status == \"TIMEOUT\" else proc.returncode,"),
    ("没升级到 SIGKILL 也报告升级了", "process.py",
     "            return True, False, True\n", "            return True, True, True\n"),
    ("不检查负数宽限期", "process.py",
     "    if grace < 0:\n", "    if False:\n"),
    # ---- 第 6 站：外部取消 ----
    ("取消时不清理，直接抛出", "process.py",
     "        status, cancelled = \"CANCELLED\", True\n", "        raise\n"),
    ("清理完把取消吞掉", "process.py",
     "    if cancelled:\n        raise asyncio.CancelledError()", "    if False:\n        raise asyncio.CancelledError()"),
    ("清理期间再次取消就放弃清理", "process.py",
     "            cancelled = True\n            hurry.set()", "            raise"),
    ("清理期间再次取消不升级 SIGKILL", "process.py",
     "            hurry.set()", "            pass"),
    ("取消时不写记录本", "process.py",
     "        record.result = result", "        pass"),
    ("清理不用 shield，被取消直接打断", "process.py",
     "result = await asyncio.shield(finishing)", "result = await finishing"),
    # ---- 第 8 站：子进程任务接入 BatchRunner ----
    ("非 0 退出也记成 SUCCEEDED", "batch.py",
     "                elif r.returncode == 0:\n", "                elif True:\n"),
    ("超时不交给工人，只靠兜底", "batch.py",
     "run_command(spec.argv, spec.timeout,", "run_command(spec.argv, 999,"),
    ("成功时不抄清理结果", "batch.py",
     "rec.transition(TaskState.SUCCEEDED, result=r, cleanup=r.cleanup)",
     "rec.transition(TaskState.SUCCEEDED, result=r, cleanup=Cleanup.DONE)"),
    ("取消时清理结果一律记 DONE", "batch.py",
     "                cleanup = cmd.result.cleanup\n", "                cleanup = Cleanup.DONE\n"),
    ("失败时不记录原因", "batch.py",
     "error=CommandFailed(r), ", ""),
    ("没有兜底计时", "batch.py",
     "record=cmd), backstop)", "record=cmd), None)"),
    # ---- 第 9 站：整批二次取消 ----
    ("取消转发交回 TaskGroup（只转发第一次）", "batch.py",
     "            await self._wait_forwarding_cancels(tasks)\n", ""),
    ("每次取消都转发给所有子任务", "batch.py",
     "                    if t.cancelling() < received:\n                        t.cancel()\n",
     "                    t.cancel()\n"),
    ("协程清理途中再被取消，照样等满 grace", "batch.py",
     "                try:\n                    cleanup = await self._stop(inner)\n"
     "                except asyncio.CancelledError:                      # 取消清理途中再次被取消：不再等\n"
     "                    cleanup = self._cleanup_now(inner)\n",
     "                cleanup = await self._stop(inner)\n"),
    ("超时清理途中被取消，重新等一遍 grace", "batch.py",
     "            elif stopping:", "            elif False:"),
    ("协程工具自己结束时不记清理结果", "batch.py",
     "rec.transition(TaskState.SUCCEEDED, result=inner.result(), cleanup=Cleanup.DONE)",
     "rec.transition(TaskState.SUCCEEDED, result=inner.result())"),
    # ---- 第 9 站：小模型初稿里的三个错误（B2~B4），由假进程组测试抓 ----
    ("hurry 一进来就 SIGKILL 时不报告发过停止信号", "process.py",
     "    return True, True, await", "    return not hurry.is_set(), True, await"),
    ("grace=0 仍先发 SIGTERM", "process.py",
     "    if grace > 0 and not hurry.is_set():\n", "    if not hurry.is_set():\n"),
    ("SIGKILL 后确认组清空时多等一个 grace", "process.py",
     "loop.time() + drain_grace)", "loop.time() + grace + drain_grace)"),
]


# 每个源文件会被哪些测试文件用到（含间接使用：batch.py 导入了 process.py 和 task_state.py）
RELATED = {
    "process.py": ["test_process.py", "test_batch_commands.py"],
    "batch.py": ["test_batch.py", "test_batch_commands.py"],
    "task_state.py": ["test_batch.py", "test_batch_commands.py"],
}


def run_tests(pkg_parent: str, test_files: list[str] | None = None) -> dict[str, str]:
    targets = [os.path.join(ROOT, "tests", f) for f in test_files] if test_files else [os.path.join(ROOT, "tests")]
    with tempfile.TemporaryDirectory() as tmp:
        report = os.path.join(tmp, "r.xml")
        env = dict(os.environ, PYTHONPATH=pkg_parent)
        subprocess.run(
            [sys.executable, "-m", "pytest", *targets, "-q", "-x",
             "-p", "no:cacheprovider", f"--junitxml={report}", "--rootdir", pkg_parent, "-o", "pythonpath=", "-o", "timeout=10"],
            env=env, cwd=pkg_parent, capture_output=True, text=True, timeout=120,
        )
        failed = {}
        for case in ET.parse(report).iter("testcase"):
            bad = case.find("failure")
            if bad is None:
                bad = case.find("error")
            if bad is not None:
                msg = (bad.get("message") or "").splitlines()
                failed[case.get("name")] = msg[0][:80] if msg else ""
        return failed


def main() -> None:
    only = set(sys.argv[1:])
    mutants = [m for m in MUTANTS if not only or m[1] in only]
    assert mutants, f"没有找到 {only} 里的变异"
    print("原始代码：", "全部通过" if not run_tests(ROOT) else "有失败！先修好原始代码")
    survivors = 0
    for name, fname, old, new in mutants:
        with tempfile.TemporaryDirectory() as tmp:
            shutil.copytree(os.path.join(ROOT, "agent_runtime"), os.path.join(tmp, "agent_runtime"))
            path = os.path.join(tmp, "agent_runtime", fname)
            src = open(path, encoding="utf-8").read()
            assert src.count(old) == 1, f"变异「{name}」找不到要替换的原文"
            if "time.monotonic()" in new and "import time" not in src:
                src = src.replace("import asyncio\n", "import asyncio\nimport time\n", 1)
            open(path, "w", encoding="utf-8").write(src.replace(old, new))
            failed = run_tests(tmp, RELATED[fname])
        if failed:
            first = next(iter(failed.items()))
            print(f"  已杀死  {name:<24} ← {first[0]}: {first[1]}")
        else:
            survivors += 1
            print(f"  存活！  {name:<24} ← 没有任何测试失败")
    print(f"\n{len(mutants)} 个变异，存活 {survivors} 个")


if __name__ == "__main__":
    main()
