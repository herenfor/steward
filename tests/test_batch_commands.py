"""子进程任务接入 BatchRunner（CommandSpec）的验收测试，设计见 docs/runtime.md「接入 BatchRunner」。

所有检查都在 run() 返回的那一刻做：报告必须和那一刻的现场一致，不能靠“过一会儿再看”。
运行：.venv/bin/python -m pytest tests/test_batch_commands.py -v
"""
import asyncio
import os
import signal
import sys
import time
import uuid

import pytest

import agent_runtime.batch as batch
from agent_runtime.batch import BatchRunner, CommandFailed, CommandSpec, RuntimeBug, TaskSpec
from agent_runtime.task_state import Cleanup, TaskRecord, TaskState

# 拿锁的建索引工具：收到 SIGTERM 后要花 1 秒收尾（删锁）再退出（和早期故障复现一致）
SLOW_LOCK_TOOL = r"""
import os, signal, sys, time
lock = sys.argv[1]
open(lock, "w").close()
def stop(signum, frame):
    time.sleep(1)
    os.remove(lock)
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
time.sleep(30)
"""


# 不听话的工具：收到 SIGTERM 只记一笔“TERM”，然后接着睡（处理函数返回后 sleep 会继续）
LOGGING_STUBBORN_TOOL = r"""
import signal, sys, time
log = sys.argv[1]
signal.signal(signal.SIGTERM, lambda *a: open(log, "a").write("TERM\n"))
time.sleep(30)
"""


# 收尾很慢、收尾途中又放出一个逃出进程组的子进程（第 9 站故障注入 F1）
ESCAPING_SLOW_LOCK_TOOL = r"""
import os, signal, subprocess, sys, time
lock = sys.argv[1]
open(lock, "w").close()
def stop(signum, frame):
    subprocess.Popen(["setsid", "sleep", "30"])
    time.sleep(1)
    os.remove(lock)
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
time.sleep(30)
"""


def tagged_pids(tag):
    pids = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                with open(f"/proc/{d}/environ", "rb") as f:
                    if f"PAR_TEST_TAG={tag}".encode() in f.read().split(b"\0"):
                        pids.append(int(d))
            except (FileNotFoundError, PermissionError, ProcessLookupError):
                pass
    return pids


@pytest.fixture
def tag():
    t = uuid.uuid4().hex
    yield t
    for pid in tagged_pids(t):             # 测试收尾：只结束带本测试标记的进程
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.fixture
def env(tag):
    return {**os.environ, "PAR_TEST_TAG": tag}


def run_batch(specs, max_concurrency=4):
    return asyncio.run(asyncio.wait_for(BatchRunner(max_concurrency).run(specs), 10))


def by_id(report):
    return {r.task_id: r for r in report.records}


# ---------- 09 号故障：直接接进 BatchRunner 后，报告和现场对不上 ----------

def test_failed_build_and_slow_cleanup_index_match_reality(tag, env, tmp_path):
    # 验收清单第 1 条（用户提出）：build → FAILED，index → TIMEOUT，锁释放，没有残留进程
    lock = str(tmp_path / "index.lock")
    report = run_batch([
        CommandSpec("build", ["sh", "-c", "echo 'error: missing ;' >&2; exit 3"], timeout=1, env=env),
        CommandSpec("index", [sys.executable, "-c", SLOW_LOCK_TOOL, lock], timeout=1, env=env),
    ])
    # 以下全部是 run() 返回那一刻的现场
    lock_exists, alive = os.path.exists(lock), tagged_pids(tag)
    r = by_id(report)
    assert r["build"].state is TaskState.FAILED
    assert r["build"].result.returncode == 3
    assert isinstance(r["build"].error, CommandFailed)
    assert "error: missing ;" in str(r["build"].error)
    assert (r["index"].state, r["index"].cleanup, r["index"].result.returncode) == (TaskState.TIMEOUT, Cleanup.DONE, 0)
    assert not lock_exists
    assert alive == []


def test_short_worker_grace_kills_slow_cleanup_and_says_so(tag, env, tmp_path):
    # 用户清单里的 grace=0.5 如果是工人的 grace：工具收尾要 1 秒，来不及，锁留下；记录必须如实写出被强杀
    lock = str(tmp_path / "index.lock")
    report = run_batch([CommandSpec("index", [sys.executable, "-c", SLOW_LOCK_TOOL, lock], timeout=1, env=env, grace=0.5)])
    r = by_id(report)["index"]
    assert (r.state, r.cleanup) == (TaskState.TIMEOUT, Cleanup.DONE)
    assert r.result.returncode == -9 and r.result.group_killed is True
    assert os.path.exists(lock)
    assert tagged_pids(tag) == []


# ---------- 结果翻译 ----------

def test_success_is_succeeded_with_clean_cleanup(env):
    r = by_id(run_batch([CommandSpec("echo", ["echo", "hi"], timeout=5, env=env)]))["echo"]
    assert (r.state, r.cleanup) == (TaskState.SUCCEEDED, Cleanup.DONE)
    assert r.result.stdout == b"hi\n"


def test_killed_by_outside_signal_is_failed(env):
    # 像被 OOM killer 杀掉：不是 Runtime 叫停的，记 FAILED，returncode 如实是 -9
    r = by_id(run_batch([CommandSpec("oom", ["sh", "-c", "kill -9 $$"], timeout=5, env=env)]))["oom"]
    assert r.state is TaskState.FAILED
    assert r.result.returncode == -9


def test_escaped_process_success_is_succeeded_but_incomplete(env):
    # 命令成功但有进程逃出进程组：结果状态和清理情况分开记
    r = by_id(run_batch([CommandSpec("svc", ["sh", "-c", "setsid sleep 1 & echo hi"], timeout=5, env=env)]))["svc"]
    assert (r.state, r.cleanup) == (TaskState.SUCCEEDED, Cleanup.INCOMPLETE)
    assert r.result.stdout == b"hi\n"


# ---------- 整批被取消 ----------

def test_batch_cancel_cleans_running_command_and_records_queued(tag, env, tmp_path):
    lock = str(tmp_path / "index.lock")
    runner = BatchRunner(max_concurrency=1)
    specs = [
        CommandSpec("index", [sys.executable, "-c", SLOW_LOCK_TOOL, lock], timeout=10, env=env),
        CommandSpec("queued", ["echo", "never"], timeout=5, env=env),
    ]

    async def scenario():
        t = asyncio.create_task(runner.run(specs))
        await asyncio.sleep(0.5)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t
        return os.path.exists(lock), tagged_pids(tag)     # 取消抛出来的那一刻的现场

    lock_exists, alive = asyncio.run(asyncio.wait_for(scenario(), 10))
    index, queued = runner.records["index"], runner.records["queued"]
    assert (index.state, index.cleanup) == (TaskState.CANCELLED, Cleanup.DONE)
    assert index.result.status == "CANCELLED" and index.result.returncode == 0   # 工具自己收尾退出
    assert (queued.state, queued.cleanup) == (TaskState.CANCELLED, Cleanup.NOT_STARTED)
    assert not lock_exists
    assert alive == []


def test_batch_cancel_takes_incomplete_cleanup_from_record(env):
    # 取消时清理没完成（setsid 逃逸的进程拿着 pipe）：记录必须写 INCOMPLETE，不能想当然写 DONE
    runner = BatchRunner(max_concurrency=1)

    async def scenario():
        t = asyncio.create_task(runner.run([CommandSpec("svc", ["sh", "-c", "setsid sleep 3 & sleep 30"], timeout=10, env=env)]))
        await asyncio.sleep(0.3)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t

    asyncio.run(asyncio.wait_for(scenario(), 10))
    assert (runner.records["svc"].state, runner.records["svc"].cleanup) == (TaskState.CANCELLED, Cleanup.INCOMPLETE)


def test_second_batch_cancel_kills_every_running_command_at_once(tag, env, tmp_path):
    # 第 9 站验收矩阵发现：第二次取消被 TaskGroup 吞掉，等满 grace 才 SIGKILL（实测 2.31 秒）
    logs = [str(tmp_path / f"term{i}.log") for i in (1, 2)]
    runner = BatchRunner(max_concurrency=2)
    specs = [CommandSpec(f"svc{i}", [sys.executable, "-c", LOGGING_STUBBORN_TOOL, logs[i - 1]],
                         timeout=10, env=env, grace=2.0) for i in (1, 2)]
    specs.append(CommandSpec("queued", ["echo", "never"], timeout=5, env=env))

    async def scenario():
        t = asyncio.create_task(runner.run(specs))
        start = time.perf_counter()
        await asyncio.sleep(0.3)
        t.cancel()                                     # 第一次 Esc：先 SIGTERM，开始等 grace
        await asyncio.sleep(0.3)
        t.cancel()                                     # 第二次 Esc：不等了，立刻 SIGKILL
        with pytest.raises(asyncio.CancelledError):
            await t
        return time.perf_counter() - start, tagged_pids(tag)   # 取消抛出来的那一刻

    took, alive = asyncio.run(asyncio.wait_for(scenario(), 10))
    assert took < 1.2                                  # 修复前约 2.3 秒（0.3 + grace 2）
    for i in (1, 2):
        r = runner.records[f"svc{i}"]
        assert (r.state, r.cleanup, r.result.returncode) == (TaskState.CANCELLED, Cleanup.DONE, -9)
        with open(logs[i - 1]) as f:
            assert f.read() == "TERM\n"                # 用户的反证：第一次取消先发了 SIGTERM，不是一上来就杀
    queued = runner.records["queued"]
    assert (queued.state, queued.cleanup, queued.result) == (TaskState.CANCELLED, Cleanup.NOT_STARTED, None)
    assert alive == []


def test_runtime_bug_still_stops_commands_gracefully(tag, env, tmp_path, monkeypatch):
    # 快速失败时 TaskGroup 已经取消过子任务一次，run() 不能再转发一次，否则会被当成第二次 Esc 直接 SIGKILL
    original = TaskRecord.transition

    def buggy(self, new, **kw):
        if self.task_id == "buggy" and new is TaskState.SUCCEEDED:
            raise KeyError("runtime bug")
        return original(self, new, **kw)

    monkeypatch.setattr(TaskRecord, "transition", buggy)

    async def soon():
        await asyncio.sleep(0.3)

    lock = str(tmp_path / "index.lock")
    runner = BatchRunner(max_concurrency=2)
    with pytest.raises(ExceptionGroup):
        asyncio.run(asyncio.wait_for(runner.run([
            CommandSpec("index", [sys.executable, "-c", SLOW_LOCK_TOOL, lock], timeout=10, env=env),
            TaskSpec("buggy", soon, timeout=5),
        ]), 10))
    r = runner.records["index"]
    assert (r.state, r.cleanup, r.result.returncode) == (TaskState.CANCELLED, Cleanup.DONE, 0)   # 工具自己收尾退出
    assert not os.path.exists(lock)


# ---------- 和协程任务混在同一批 ----------

def test_mixed_batch_shares_concurrency_limit(env):
    async def coro_tool():
        await asyncio.sleep(0.3)
        return "ok"

    start = time.perf_counter()
    report = run_batch([
        CommandSpec("c1", ["sleep", "0.3"], timeout=5, env=env),
        TaskSpec("t1", coro_tool, timeout=5),
        CommandSpec("c2", ["sleep", "0.3"], timeout=5, env=env),
    ], max_concurrency=1)
    elapsed = time.perf_counter() - start
    assert [r.state for r in report.records] == [TaskState.SUCCEEDED] * 3
    assert by_id(report)["t1"].result == "ok"
    assert elapsed >= 0.85                                 # 一次只跑一个：三个任务排队执行


# ---------- 兜底计时 ----------

def test_backstop_turns_hanging_executor_into_runtime_bug(monkeypatch):
    async def never_returns(*args, **kwargs):              # 模拟 run_command 自身有 bug：一直不返回
        await asyncio.sleep(100)

    monkeypatch.setattr(batch, "run_command", never_returns)
    start = time.perf_counter()
    with pytest.raises(ExceptionGroup) as eg:
        run_batch([CommandSpec("x", ["true"], timeout=0.1, grace=0.1)])
    assert eg.group_contains(RuntimeBug)
    assert time.perf_counter() - start < 0.1 + 0.1 + 0.5 + 1.0 + 0.5


# ---------- 故障注入（第 9 站） ----------

def test_escape_during_slow_cleanup_is_reported_incomplete(tag, env, tmp_path):
    # F1：超时 → 工具收尾 1 秒，收尾途中放出逃逸进程，然后 exit 0
    lock = str(tmp_path / "index.lock")
    start = time.perf_counter()
    report = run_batch([CommandSpec("index", [sys.executable, "-c", ESCAPING_SLOW_LOCK_TOOL, lock],
                                    timeout=1, env=env, grace=2)])
    took = time.perf_counter() - start
    lock_exists, alive = os.path.exists(lock), tagged_pids(tag)    # run() 返回这一刻的现场
    r = by_id(report)["index"]
    assert r.state is TaskState.TIMEOUT                # 是 Runtime 因为超时叫停的，不看工具退出码
    assert r.cleanup is Cleanup.INCOMPLETE             # 逃逸进程还拿着 stdout，等不到 EOF
    assert r.result.returncode == 0                    # 组长收到 SIGTERM 后自己收尾、exit(0)
    assert r.result.group_killed is False              # 组长在 grace 内退出，组里已经没有进程，不用升级
    assert r.result.group_stopped is True              # 超时那一刻组长还在，发过 SIGTERM
    assert lock_exists is False                        # 收尾做完了：锁已删除
    assert len(alive) == 1                             # 逃逸的 sleep 30 还活着，Runtime 报 INCOMPLETE 是实话
    assert 2.5 <= took < 3                             # 超时 1 + 收尾 1 + 等 EOF 0.5；没等 EOF 会偏小，等满 grace 会偏大


def test_stubborn_waves_then_double_cancel(tag, env):
    # F2：12 个忽略 SIGTERM 的命令，并发上限 4，分三波排队；第二波跑到一半时连按两次 Esc
    runner = BatchRunner(max_concurrency=4)
    specs = [CommandSpec(f"t{i}", ["sh", "-c", "trap '' TERM; sleep 30"], timeout=0.5, env=env, grace=0.5)
             for i in range(12)]

    async def scenario():
        t = asyncio.create_task(runner.run(specs))
        start = time.perf_counter()
        await asyncio.sleep(1.2)
        t.cancel()                                     # 第一次 Esc
        await asyncio.sleep(0.2)
        t.cancel()                                     # 第二次 Esc
        with pytest.raises(asyncio.CancelledError):
            await t
        return time.perf_counter() - start, tagged_pids(tag)   # 取消抛出来的那一刻

    took, alive = asyncio.run(asyncio.wait_for(scenario(), 10))
    wave1 = [runner.records[f"t{i}"] for i in range(0, 4)]
    wave2 = [runner.records[f"t{i}"] for i in range(4, 8)]
    wave3 = [runner.records[f"t{i}"] for i in range(8, 12)]
    # 时间线：第一波 0 s 开始，0.5 s 超时，SIGTERM 被忽略，等满 grace，1.0 s SIGKILL；
    # 第二波 1.0 s 开始，1.2 s 第一次 Esc 发 SIGTERM（被忽略）并开始等 grace，1.4 s 第二次 Esc 截断 grace、立刻 SIGKILL；
    # 第三波一直在排队
    assert 1.4 <= took < 1.6           # 第二次 Esc 在 1.4 s 才发出；第二次 Esc 被吞的话要等 grace 到 1.7 s 才 SIGKILL
    for r in wave1:                    # 超时后被 SIGKILL：Runtime 确认组空、读到 EOF，清理记 DONE
        assert (r.state, r.cleanup, r.result.returncode) == (TaskState.TIMEOUT, Cleanup.DONE, -9)
    for r in wave2:                    # cleanup 照抄 run_command：SIGKILL 后组空、没有逃逸、读到 EOF
        assert (r.state, r.cleanup, r.result.returncode) == (TaskState.CANCELLED, Cleanup.DONE, -9)
    for r in wave3:                    # 从没进入 RUNNING：没有结果，也没有要清理的东西
        assert (r.state, r.cleanup, r.result) == (TaskState.CANCELLED, Cleanup.NOT_STARTED, None)
    assert alive == []                 # 全部被 SIGKILL，没有进程逃出进程组
