"""ProcessExecutor（agent_runtime/process.py）的验收测试，设计见 docs/runtime.md。

“有没有残留进程”不读被测代码的任何字段，而是独立检查：启动时给命令加一个唯一的环境变量标记，
子孙进程会继承它，测试扫描 /proc 找带标记的进程。测试自己收尾时也只结束带标记的进程。
运行：.venv/bin/python -m pytest tests/test_process.py -v
"""
import asyncio
import os
import signal
import sys
import time
import uuid

import pytest

import agent_runtime.process as process
from agent_runtime.process import CommandRecord, OwnedGroup, _stop_group, run_command
from agent_runtime.task_state import Cleanup

LIMIT = 64 * 1024


def tagged_pids(tag):
    pids = []
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open(f"/proc/{d}/environ", "rb") as f:
                if f"PAR_TEST_TAG={tag}".encode() in f.read().split(b"\0"):
                    pids.append(int(d))
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            pass
    return pids


def alive_after(tag, wait=0.2):
    time.sleep(wait)                       # 给内核一点时间收尸
    return tagged_pids(tag)


@pytest.fixture
def tag():
    t = uuid.uuid4().hex
    yield t
    for pid in tagged_pids(t):             # 测试收尾：只结束带本测试标记的进程
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def run(argv, timeout, tag, **kw):
    env = {**os.environ, "PAR_TEST_TAG": tag}
    start = time.perf_counter()
    r = asyncio.run(asyncio.wait_for(run_command(argv, timeout, env=env, max_output=LIMIT, **kw), 8))
    return r, time.perf_counter() - start


def seq_bytes(n):
    return "".join(f"{i}\n" for i in range(1, n + 1)).encode()


# ---------- 05 号故障：后台进程拿着 pipe ----------

def test_background_holding_pipe_done_fast_and_cleaned(tag):
    r, elapsed = run(["sh", "-c", "sleep 20 & echo 服务已启动"], 5, tag)
    assert (r.status, r.returncode) == ("DONE", 0)       # 方案甲：由 sh 的退出决定
    assert r.stdout == "服务已启动\n".encode()
    assert elapsed < 1.5                                   # 不白等到超时
    assert (r.group_stopped, r.group_killed) == (True, False)
    assert r.cleanup is Cleanup.DONE
    assert alive_after(tag) == []                          # 独立确认：sleep 已不在


def test_background_not_holding_pipe_is_still_cleaned(tag):
    # sleep 不拿 pipe，EOF 照常到达；但按方案甲，残留进程同样要被清理
    r, elapsed = run(["sh", "-c", "sleep 20 >/dev/null 2>&1 & echo 服务已启动"], 5, tag)
    assert (r.status, r.returncode) == ("DONE", 0)
    assert elapsed < 1.5
    assert (r.group_stopped, r.group_killed) == (True, False)
    assert alive_after(tag) == []


def test_timeout_kills_whole_group(tag):
    r, elapsed = run(["sh", "-c", "sleep 20 & sleep 30"], 1, tag)
    assert (r.status, r.returncode) == ("TIMEOUT", -15)
    assert elapsed < 2
    assert r.cleanup is Cleanup.DONE
    assert alive_after(tag) == []


def test_timeout_kills_all_levels_of_descendants(tag):
    # 验收清单第 1 条（用户提出）：孙进程、曾孙进程都要被杀掉
    env = {**os.environ, "PAR_TEST_TAG": tag}
    argv = ["sh", "-c", "sh -c 'sleep 20 & sleep 21' & sleep 30"]

    async def scenario():
        task = asyncio.create_task(run_command(argv, 1, env=env))
        await asyncio.sleep(0.5)
        running = len(tagged_pids(tag))       # 前提：多层进程确实都启动了
        return running, await task

    running, r = asyncio.run(asyncio.wait_for(scenario(), 8))
    assert running >= 4                         # 外层 sh、内层 sh、sleep 20、sleep 21（还可能有 sleep 30）
    assert r.status == "TIMEOUT"
    assert alive_after(tag) == []


def test_cleanup_does_not_touch_concurrent_task():
    # 验收清单第 6 条（用户提出“不相关的进程”，具体化）：A 超时被清理，同时运行的 B 不受影响
    tag_a, tag_b = uuid.uuid4().hex, uuid.uuid4().hex
    env_a = {**os.environ, "PAR_TEST_TAG": tag_a}
    env_b = {**os.environ, "PAR_TEST_TAG": tag_b}

    async def scenario():
        a = asyncio.create_task(run_command(["sh", "-c", "sleep 20 & sleep 30"], 1, env=env_a))
        b = asyncio.create_task(run_command(["sh", "-c", "sleep 3 & sleep 2.5; echo B完成"], 5, env=env_b))
        await asyncio.sleep(0.5)
        b_before = len(tagged_pids(tag_b))
        ra = await a                            # 约 1 秒：A 超时并被清理
        await asyncio.sleep(0.2)
        b_after = len(tagged_pids(tag_b))
        return ra, await b, b_before, b_after

    try:
        ra, rb, b_before, b_after = asyncio.run(asyncio.wait_for(scenario(), 8))
        assert ra.status == "TIMEOUT"
        assert alive_after(tag_a) == []
        assert b_before >= 2 and b_after == b_before   # A 清理前后，B 的进程一个没少
        assert (rb.status, rb.returncode) == ("DONE", 0)
        assert rb.stdout == "B完成\n".encode()
    finally:
        for t in (tag_a, tag_b):
            for pid in tagged_pids(t):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def test_escaped_process_reported_incomplete(tag):
    # setsid 让 sleep 逃出进程组，还拿着 pipe：Runtime 不能卡住，要如实报告清理未完成
    r, elapsed = run(["sh", "-c", "setsid sleep 3 & echo hi"], 5, tag)
    assert (r.status, r.returncode) == ("DONE", 0)
    assert r.stdout == b"hi\n"
    assert elapsed < 1.5
    assert r.cleanup is Cleanup.INCOMPLETE
    assert alive_after(tag, wait=0) != []                  # 前提：确实有进程逃出去了


def test_plain_command_has_nothing_to_clean(tag):
    r, _ = run(["echo", "hello"], 5, tag)
    assert (r.status, r.returncode, r.stdout) == ("DONE", 0, b"hello\n")
    assert (r.group_stopped, r.group_killed) == (False, False)
    assert r.cleanup is Cleanup.DONE


# ---------- 归属检查 ----------

def test_process_group_preflight_runs_before_spawn(monkeypatch):
    monkeypatch.setattr(process.os, "killpg", None)
    with pytest.raises(RuntimeError, match="POSIX process-group capabilities"):
        asyncio.run(run_command(["true"], 1))


def test_refuses_runtime_own_group():
    with pytest.raises(RuntimeError):
        OwnedGroup(os.getpgrp())


@pytest.mark.parametrize("pgid", [0, 1, -5])
def test_refuses_invalid_group(pgid):
    with pytest.raises(RuntimeError):
        OwnedGroup(pgid)


def test_runs_in_its_own_group_not_runtimes(tag):
    # 子进程报告自己的组号；它必须不同于 Runtime 自己的组
    code = "import os; print(os.getpgrp(), os.getpid())"
    r, _ = run([sys.executable, "-c", code], 5, tag)
    child_pgid, child_pid = map(int, r.stdout.split())
    assert child_pgid == child_pid != os.getpgrp()


# ---------- 04 号故障的回归：大输出与超时输出 ----------

def test_large_output_done_with_exact_tail(tag):
    expected = seq_bytes(52000)                            # 约 300 KB
    r, elapsed = run(["seq", "1", "52000"], 5, tag)
    assert (r.status, r.returncode) == ("DONE", 0)
    assert r.stdout_total == len(expected)
    assert r.stdout == expected[-LIMIT:]
    assert r.stdout_truncated is True
    assert elapsed < 2


def test_timeout_while_still_writing(tag):
    r, elapsed = run(["yes"], 1, tag)
    assert (r.status, r.returncode) == ("TIMEOUT", -15)
    assert elapsed < 2
    assert len(r.stdout) == LIMIT and r.stdout_total > LIMIT
    assert set(r.stdout.split(b"\n")) <= {b"y", b""}
    assert alive_after(tag) == []


# ---------- 06 号故障：超时直接 SIGKILL，工具来不及删锁 ----------

# 和早期故障复现里的工具一样：拿锁、捕获 SIGTERM 后删锁退出
LOCK_TOOL = r"""
import os, signal, sys, time
lock = sys.argv[1]
if os.path.exists(lock):
    print("锁文件已存在，拒绝启动", flush=True)
    sys.exit(1)
open(lock, "w").close()

def stop(signum, frame):
    os.remove(lock)
    print("收到停止请求，已删锁", flush=True)
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)

print("开始建索引", flush=True)
time.sleep(30)
"""

# 收尾要花一点时间的工具：收到 SIGTERM 后 0.5 秒才写完标记文件退出
SLOW_CLEANUP_TOOL = r"""
import signal, sys, time
def stop(signum, frame):
    time.sleep(0.5)
    open(sys.argv[1], "w").close()
    sys.exit(0)
signal.signal(signal.SIGTERM, stop)
time.sleep(30)
"""


def test_tool_cleans_up_on_sigterm_and_retry_starts(tag, tmp_path):
    # 验收清单「工具配合 SIGTERM，能自己收尾」（用户提出）
    lock = str(tmp_path / "index.lock")
    argv = [sys.executable, "-c", LOCK_TOOL, lock]
    r, elapsed = run(argv, 1, tag, grace=5)
    assert (r.status, r.returncode) == ("TIMEOUT", 0)      # Runtime 叫停了它；它自己收尾正常退出
    assert r.stdout == "开始建索引\n收到停止请求，已删锁\n".encode()   # 宽限期里的输出也要读到
    assert not os.path.exists(lock)
    assert (r.group_stopped, r.group_killed) == (True, False)
    assert elapsed < 2                                     # 工具很快退出，不白等满 grace
    assert alive_after(tag) == []

    r2, _ = run(argv, 1, tag, grace=5)                     # 用户重试：能正常开始
    assert r2.stdout.startswith("开始建索引\n".encode())


def test_tool_without_handler_ends_by_sigterm(tag):
    # 没写处理函数：SIGTERM 的默认动作就是结束进程，returncode = -15
    r, elapsed = run(["sleep", "30"], 1, tag, grace=5)
    assert (r.status, r.returncode) == ("TIMEOUT", -15)
    assert r.group_killed is False
    assert elapsed < 2


def test_tool_ignoring_sigterm_is_killed_after_grace(tag):
    # 验收清单「工具不配合，宽限期一到就 SIGKILL」（用户提出）
    # trap '' TERM：sh 忽略 SIGTERM；被忽略的信号会继承给 sleep
    r, elapsed = run(["sh", "-c", "trap '' TERM; sleep 30"], 1, tag, grace=1)
    assert (r.status, r.returncode) == ("TIMEOUT", -9)
    assert (r.group_stopped, r.group_killed) == (True, True)
    assert 1.9 < elapsed < 3                               # timeout + grace，不多也不少
    assert r.cleanup is Cleanup.DONE
    assert alive_after(tag) == []


def test_waits_for_slow_background_cleanup_after_leader_exits(tag, tmp_path):
    # sh 收到 SIGTERM 立刻退出；后台工具收尾要 0.5 秒。要等整组都退出，不能看见 sh 退出就 SIGKILL
    marker = str(tmp_path / "cleaned")
    script = f"{sys.executable} -c '{SLOW_CLEANUP_TOOL}' {marker} & sleep 30"
    r, elapsed = run(["sh", "-c", script], 1, tag, grace=3)
    assert (r.status, r.returncode) == ("TIMEOUT", -15)
    assert os.path.exists(marker)                          # 后台工具完成了收尾
    assert r.group_killed is False
    assert r.cleanup is Cleanup.DONE
    assert elapsed < 2.5
    assert alive_after(tag) == []


def test_background_ignoring_sigterm_is_killed_after_grace(tag):
    # sh 已经退出，后台进程忽略 SIGTERM：宽限期一到，SIGKILL 整组
    r, elapsed = run(["sh", "-c", "(trap '' TERM; sleep 30) & sleep 30"], 1, tag, grace=1)
    assert (r.status, r.returncode) == ("TIMEOUT", -15)
    assert r.group_killed is True
    assert 1.9 < elapsed < 3
    assert alive_after(tag) == []


def test_zero_grace_kills_immediately(tag, tmp_path):
    # grace=0：不发 SIGTERM，直接 SIGKILL（等于第 3 站的行为），所以锁会留下
    lock = str(tmp_path / "index.lock")
    r, elapsed = run([sys.executable, "-c", LOCK_TOOL, lock], 1, tag, grace=0)
    assert (r.status, r.returncode) == ("TIMEOUT", -9)
    assert os.path.exists(lock)
    assert elapsed < 2


def test_negative_grace_rejected_before_start(tag):
    with pytest.raises(ValueError):
        run(["sh", "-c", "sleep 30"], 1, tag, grace=-1)
    assert alive_after(tag, wait=0) == []                  # 根本没有启动进程


# ---------- 07 号故障：外部取消（Esc）时没有清理 ----------

# 收尾很慢的拿锁工具：收到 SIGTERM 后要 2 秒才删掉锁
SLOW_LOCK_TOOL = LOCK_TOOL.replace("def stop(signum, frame):\n", "def stop(signum, frame):\n    time.sleep(2)\n")


def run_cancelled(argv, tag, cancel_at, timeout=10, **kw):
    """启动命令，在 cancel_at 列出的每个时刻（从启动算起，秒）调用一次 cancel()。
    返回 (是否抛出了 CancelledError, 记录本里的结果, 总耗时, 最后一次取消到结束的耗时)。"""
    env = {**os.environ, "PAR_TEST_TAG": tag}
    rec = CommandRecord()

    async def scenario():
        start = time.perf_counter()
        task = asyncio.create_task(run_command(argv, timeout, env=env, record=rec, **kw))
        last = start
        for t in cancel_at:
            await asyncio.sleep(max(0.0, start + t - time.perf_counter()))
            task.cancel()
            last = time.perf_counter()
        try:
            await task
            raised = False
        except asyncio.CancelledError:
            raised = True
        end = time.perf_counter()
        return raised, end - start, end - last

    raised, elapsed, after_last = asyncio.run(asyncio.wait_for(scenario(), 8))
    return raised, rec.result, elapsed, after_last


def test_cancel_lets_tool_clean_up_and_retry_starts(tag, tmp_path):
    lock = str(tmp_path / "index.lock")
    argv = [sys.executable, "-c", LOCK_TOOL, lock]
    raised, r, elapsed, _ = run_cancelled(argv, tag, [1], grace=5)
    assert raised                                          # 取消没有被吞掉
    assert (r.status, r.returncode) == ("CANCELLED", 0)    # 记录本里有结果：工具自己收尾退出
    assert (r.group_stopped, r.group_killed, r.cleanup) == (True, False, Cleanup.DONE)
    assert not os.path.exists(lock)
    assert elapsed < 1.5
    assert alive_after(tag) == []

    r2, _ = run(argv, 1, tag, grace=5)                     # 验收清单「取消之后用户重试」（用户提出）
    assert r2.stdout.startswith("开始建索引\n".encode())


def test_cancel_uncooperative_tool_killed_after_grace(tag):
    # 验收清单「工具不配合 SIGTERM」（用户提出）
    raised, r, elapsed, _ = run_cancelled(["sh", "-c", "trap '' TERM; sleep 30"], tag, [0.5], grace=1)
    assert raised
    assert (r.status, r.returncode) == ("CANCELLED", -9)
    assert (r.group_stopped, r.group_killed, r.cleanup) == (True, True, Cleanup.DONE)
    assert 1.4 < elapsed < 2.5                             # 取消时刻 + grace
    assert alive_after(tag) == []


def test_second_cancel_escalates_to_sigkill(tag, tmp_path):
    # 验收清单「第二次取消」（用户提出）：第二次 Esc 立刻 SIGKILL。
    # 代价：工具收尾要 2 秒，被打断后锁会留下，Runtime 要如实记录 group_killed=True
    lock = str(tmp_path / "index.lock")
    raised, r, _, after_last = run_cancelled([sys.executable, "-c", SLOW_LOCK_TOOL, lock], tag, [0.5, 1.0], grace=5)
    assert raised
    assert after_last < 0.5                                # 第二次取消后 0.5 秒内就看到 CancelledError
    assert (r.status, r.returncode) == ("CANCELLED", -9)
    assert r.group_killed is True
    assert os.path.exists(lock)
    assert alive_after(tag) == []


def test_further_cancels_do_not_abandon_cleanup(tag):
    # 第三次、第四次取消：清理照样做完，不会半途放弃
    raised, r, _, after_last = run_cancelled(["sh", "-c", "trap '' TERM; sleep 30"], tag,
                                             [0.5, 1.0, 1.01, 1.02], grace=5)
    assert raised
    assert after_last < 0.5
    assert (r.group_killed, r.cleanup) == (True, Cleanup.DONE)
    assert alive_after(tag, wait=0) == []                  # 抛出取消的那一刻，组里已经没有进程


def test_cancel_during_leftover_cleanup_keeps_done_and_still_raises(tag):
    # 验收清单「命令已经正常结束之后才取消」（用户提出，按决策 1 修正）：
    # sh 已经正常退出（DONE），Runtime 正在等后台进程收尾时用户按 Esc。结果仍是 DONE，取消照样往外抛
    raised, r, _, after_last = run_cancelled(["sh", "-c", "(trap '' TERM; sleep 30) & echo hi"], tag, [0.5], grace=5)
    assert raised
    assert (r.status, r.returncode, r.stdout) == ("DONE", 0, b"hi\n")
    assert r.group_killed is True                          # 清理期间被取消：立刻 SIGKILL
    assert after_last < 0.5
    assert alive_after(tag) == []


def test_cancel_during_timeout_cleanup(tag):
    # 已经超时、正在等宽限期时被取消：状态仍记 TIMEOUT（先发生的原因），立刻 SIGKILL，取消往外抛
    raised, r, _, after_last = run_cancelled(["sh", "-c", "trap '' TERM; sleep 30"], tag, [1.0], timeout=0.5, grace=5)
    assert raised
    assert (r.status, r.returncode) == ("TIMEOUT", -9)
    assert after_last < 0.5
    assert alive_after(tag) == []


def test_cancel_without_record_still_cleans_up(tag, tmp_path):
    lock = str(tmp_path / "index.lock")
    env = {**os.environ, "PAR_TEST_TAG": tag}

    async def scenario():
        task = asyncio.create_task(run_command([sys.executable, "-c", LOCK_TOOL, lock], 10, env=env))
        await asyncio.sleep(1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(asyncio.wait_for(scenario(), 8))
    assert not os.path.exists(lock)
    assert alive_after(tag) == []


# ---------- 第 7 站：泄漏检查（早期泄漏检查的回归） ----------

def test_no_leak_of_tasks_or_fds_across_outcomes(tag):
    # 各种结局连跑 3 轮，Runtime 进程里不能越积越多：未结束的 Task、打开的 fd
    env = {**os.environ, "PAR_TEST_TAG": tag}

    async def cancelled_after(argv, times, **kw):
        task = asyncio.create_task(run_command(argv, 10, env=env, **kw))
        for t in times:
            await asyncio.sleep(t)
            task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    scenarios = [
        lambda: run_command(["sh", "-c", "sleep 20 & echo hi"], 5, env=env),
        lambda: run_command(["sh", "-c", "trap '' TERM; sleep 30"], 0.2, env=env, grace=0.2),
        lambda: run_command(["sh", "-c", "setsid sleep 0.5 & echo hi"], 5, env=env),
        lambda: cancelled_after(["sleep", "30"], [0.2]),
        lambda: cancelled_after(["sh", "-c", "trap '' TERM; sleep 30"], [0.2, 0.1], grace=5),
    ]

    async def scenario():
        before = (len(asyncio.all_tasks()), len(os.listdir("/proc/self/fd")))
        for _ in range(3):
            for run_one in scenarios:
                await run_one()
        after = (len(asyncio.all_tasks()), len(os.listdir("/proc/self/fd")))
        return before, after

    before, after = asyncio.run(asyncio.wait_for(scenario(), 15))
    assert after == before
    assert alive_after(tag, wait=0.6) == []                # 逃出去的 setsid sleep 0.5 也已自己结束


# ---------- 第 9 站：用假进程组直接测 _stop_group（小模型初稿的 B2/B3/B4） ----------

class FakeGroup:
    """外观和 OwnedGroup 一样的假进程组：不发真信号，只把调用记下来；组空不空由测试规定。"""

    def __init__(self, dies_on_kill):
        self.calls = []                    # 依次记下 "terminate" / "kill"
        self.members = True                # 一开始组里有进程
        self.dies_on_kill = dies_on_kill   # True：收到 kill 立刻清空；False：什么信号都杀不掉

    def has_members(self):
        return self.members

    def terminate(self):
        self.calls.append("terminate")

    def kill(self):
        self.calls.append("kill")
        if self.dies_on_kill:
            self.members = False


def stop_fake(group, grace, drain_grace, hurry_set=False):
    """直接调用 _stop_group。返回 (三个返回值, 耗时)，耗时用和 deadline 同一个时钟 loop.time()。"""
    async def scenario():
        hurry = asyncio.Event()
        if hurry_set:
            hurry.set()
        loop = asyncio.get_running_loop()
        start = loop.time()
        result = await _stop_group(group, grace, drain_grace, hurry)
        return result, loop.time() - start

    return asyncio.run(asyncio.wait_for(scenario(), 5))


def test_stop_group_hurry_at_entry_kills_directly():
    # T1（B2）：进来时 hurry 已经举起
    group = FakeGroup(dies_on_kill=True)
    result, took = stop_fake(group, grace=1, drain_grace=0.5, hurry_set=True)
    assert group.calls == ["kill"]
    stopped, killed, clean = result
    assert (stopped, killed, clean) == (True, True, True)


def test_stop_group_zero_grace_kills_directly():
    # T2（B3）：grace=0
    group = FakeGroup(dies_on_kill=True)
    result, took = stop_fake(group, grace=0, drain_grace=0.5)
    assert group.calls == ["kill"]
    stopped, killed, clean = result
    assert (stopped, killed, clean) == (True, True, True)


def test_stop_group_unkillable_waits_grace_plus_drain():
    # T3（B4）：组一直不空
    group = FakeGroup(dies_on_kill=False)
    result, took = stop_fake(group, grace=0.3, drain_grace=0.2)
    assert group.calls == ["terminate","kill"]
    stopped, killed, clean = result
    assert (stopped, killed, clean) == (True, True, False)
    assert 0.5 <= took <0.7
