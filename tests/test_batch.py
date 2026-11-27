"""A/B/C 设计题的验收测试（标准见 docs/runtime.md）。

每个测试的名字对应一条验收标准。测试代码由 AI 编写；标准由用户起草或审查。
运行：.venv/bin/python -m pytest tests -v
"""
import asyncio
import itertools
import time

import pytest

from agent_runtime.batch import BatchRunner, TaskSpec
from agent_runtime.task_state import ALLOWED, Cleanup, IllegalTransition, TaskRecord, TaskState

S = TaskState


# ---------- 假工具 ----------

def ok(value, delay):
    async def tool():
        await asyncio.sleep(delay)
        return value
    return tool


def fail(exc, delay):
    async def tool():
        await asyncio.sleep(delay)
        raise exc
    return tool


def slow(delay=100):
    return ok("never", delay)


def stubborn(stop_event):
    """不听话的工具：收到 CancelledError 后吞掉它继续运行，直到测试结束时 stop_event 被设置。"""
    async def tool():
        while not stop_event.is_set():
            try:
                await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                pass
        return "finally stopped"
    return tool


def abc_specs():
    return [
        TaskSpec("A", ok("A-result", 0.1), timeout=1.0),
        TaskSpec("B", slow(), timeout=0.2),
        TaskSpec("C", fail(ValueError("C broke"), 0.1), timeout=1.0),
    ]


async def cancel_after(task, delay):
    await asyncio.sleep(delay)
    task.cancel()


# ---------- 「最终状态正确」 ----------

def test_final_states_correct():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        report = await runner.run(abc_specs())
        return {r.task_id: r.state for r in report.records}

    assert asyncio.run(scenario()) == {"A": S.SUCCEEDED, "B": S.TIMEOUT, "C": S.FAILED}


# ---------- 「记录的信息完整」 ----------

def test_record_details_complete():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        report = await runner.run(abc_specs())
        return {r.task_id: r for r in report.records}

    recs = asyncio.run(scenario())
    assert recs["A"].result == "A-result"
    assert isinstance(recs["C"].error, ValueError) and str(recs["C"].error) == "C broke"
    assert recs["B"].timeout == 0.2
    assert 0.2 <= recs["B"].elapsed < 0.3
    assert recs["B"].cleanup is Cleanup.DONE
    assert recs["A"].cleanup is Cleanup.DONE and recs["C"].cleanup is Cleanup.DONE   # 第 9 站：工具自己结束也记 DONE（用户决定）
    assert [r.task_id for r in recs.values()] == ["A", "B", "C"]


def test_elapsed_excludes_queue_time():
    """用户设计：名额 n，任务 n+1，最后一个任务排队 0.2 秒；所有任务的已运行时间都应是 0.2 秒。"""
    n = 2
    tool_started = {}                                       # 由工具自己记录开始时间，不依赖被测代码

    def stamped(name):
        async def tool():
            tool_started[name] = time.monotonic()
            await asyncio.sleep(0.2)
            return name
        return tool

    async def scenario():
        runner = BatchRunner(max_concurrency=n)
        t_submit = time.monotonic()
        report = await runner.run([TaskSpec(f"T{i}", stamped(f"T{i}"), timeout=1.0) for i in range(n + 1)])
        return t_submit, report.records

    t_submit, recs = asyncio.run(scenario())
    last = recs[-1]
    assert tool_started[last.task_id] - t_submit >= 0.2    # 前提检查：最后一个任务确实排过队
    for r in recs:
        assert 0.2 <= r.elapsed < 0.3, f"{r.task_id} 的已运行时间是 {r.elapsed:.3f}"


# ---------- 「一个失败不连累其他」 ----------

def test_one_failure_does_not_affect_others():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        report = await runner.run([
            TaskSpec("C", fail(ValueError("boom"), 0), timeout=1.0),
            TaskSpec("A", ok("A-result", 0.3), timeout=1.0),
        ])   # 不应抛出异常
        return runner.records["A"]

    a = asyncio.run(scenario())
    assert a.state is S.SUCCEEDED and a.result == "A-result"


# ---------- 「确实是并发执行」 ----------

def test_really_concurrent():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        t0 = time.monotonic()
        report = await runner.run([TaskSpec(f"T{i}", ok(f"r{i}", 0.2), timeout=1.0) for i in range(3)])
        return time.monotonic() - t0, report

    elapsed, report = asyncio.run(scenario())
    assert [r.state for r in report.records] == [S.SUCCEEDED] * 3
    assert [r.result for r in report.records] == ["r0", "r1", "r2"]
    assert 0.2 <= elapsed < 0.3


# ---------- 「排队时间不算进时限」 ----------

def test_queue_time_not_counted_in_timeout():
    async def scenario():
        runner = BatchRunner(max_concurrency=1)
        report = await runner.run([
            TaskSpec("first", ok("1", 0.1), timeout=0.15),
            TaskSpec("second", ok("2", 0.1), timeout=0.15),   # 先排队 0.1 秒
        ])
        return [r.state for r in report.records]

    assert asyncio.run(scenario()) == [S.SUCCEEDED, S.SUCCEEDED]


# ---------- 「取消后结果不丢」 ----------

def test_results_survive_cancellation():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        batch = asyncio.create_task(runner.run([
            TaskSpec("A", ok("A-result", 0.1), timeout=1.0),
            TaskSpec("B", slow(), timeout=10.0),
        ]))
        asyncio.create_task(cancel_after(batch, 0.2))
        with pytest.raises(asyncio.CancelledError):
            await batch
        return runner.records["A"]

    a = asyncio.run(scenario())
    assert a.state is S.SUCCEEDED and a.result == "A-result"


# ---------- 「汇总和详情一致」 ----------

def test_summary_matches_details():
    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        return await runner.run(abc_specs())

    report = asyncio.run(scenario())
    from collections import Counter
    actual = Counter(r.state for r in report.records)
    assert report.summary == {s: actual.get(s, 0) for s in S}
    assert report.summary[S.SUCCEEDED] == 1
    assert report.summary[S.FAILED] == 1
    assert report.summary[S.TIMEOUT] == 1
    assert report.summary[S.CANCELLED] == 0


# ---------- 「外部取消」（用户起草） ----------

def test_external_cancel():
    async def scenario():
        runner = BatchRunner(max_concurrency=2)
        batch = asyncio.create_task(runner.run([
            TaskSpec("quick", ok("q", 0.05), timeout=1.0),
            TaskSpec("long1", slow(), timeout=10.0),
            TaskSpec("long2", slow(), timeout=10.0),
            TaskSpec("queued", slow(), timeout=10.0),
        ]))
        await asyncio.sleep(0.2)
        states = {i: r.state for i, r in runner.records.items()}
        # 前提检查：此刻确实有任务在运行、有任务在排队、有任务已完成
        assert states == {"quick": S.SUCCEEDED, "long1": S.RUNNING, "long2": S.RUNNING, "queued": S.PENDING}

        t0 = time.monotonic()
        batch.cancel()
        with pytest.raises(asyncio.CancelledError):
            await batch
        return time.monotonic() - t0, runner.records

    took, recs = asyncio.run(scenario())
    assert took < 0.5
    assert recs["quick"].state is S.SUCCEEDED and recs["quick"].result == "q"
    for i in ("long1", "long2", "queued"):
        assert recs[i].state is S.CANCELLED
    assert recs["long1"].cleanup is Cleanup.DONE
    assert recs["long2"].cleanup is Cleanup.DONE
    assert recs["queued"].cleanup is Cleanup.NOT_STARTED


# ---------- 「清理有效且记录如实」（用户起草） ----------

def test_stubborn_tool_cleanup_reported_incomplete():
    async def scenario():
        stop = asyncio.Event()
        runner = BatchRunner(max_concurrency=2, grace=0.2)
        batch = asyncio.create_task(runner.run([TaskSpec("stubborn", stubborn(stop), timeout=10.0)]))
        await asyncio.sleep(0.1)
        t0 = time.monotonic()
        batch.cancel()
        try:
            with pytest.raises(asyncio.CancelledError):
                await batch
            return time.monotonic() - t0, runner.records["stubborn"]
        finally:
            stop.set()                     # 测试结束时让不听话的工具停下，避免泄漏到别的测试
            await asyncio.sleep(0.1)

    took, rec = asyncio.run(scenario())
    assert 0.2 <= took < 0.5               # 等了宽限期，但没有一直等下去
    assert rec.state is S.CANCELLED
    assert rec.cleanup is Cleanup.INCOMPLETE


def test_second_cancel_stops_waiting_for_stubborn_tool():
    """用户决定（第 9 站）：清理不听话的协程时再次取消，不再等，立刻记 CANCELLED + INCOMPLETE 并把取消抛出去。"""
    async def scenario():
        stop = asyncio.Event()
        runner = BatchRunner(max_concurrency=1, grace=2.0)
        batch = asyncio.create_task(runner.run([TaskSpec("stubborn", stubborn(stop), timeout=10.0)]))
        await asyncio.sleep(0.1)
        t0 = time.monotonic()
        batch.cancel()
        await asyncio.sleep(0.2)
        batch.cancel()
        try:
            with pytest.raises(asyncio.CancelledError):   # 是取消，不是 RuntimeBug 的 ExceptionGroup
                await batch
            return time.monotonic() - t0, runner.records["stubborn"]
        finally:
            stop.set()
            await asyncio.sleep(0.1)

    took, rec = asyncio.run(scenario())
    assert took < 0.5                      # 不等满 grace 的 2 秒
    assert (rec.state, rec.cleanup) == (S.CANCELLED, Cleanup.INCOMPLETE)


def test_stubborn_tool_timeout_reported_incomplete():
    """第 9 站验收矩阵补的一格：超时后工具不配合，等满 grace 就记 TIMEOUT + INCOMPLETE，不一直等下去。"""
    async def scenario():
        stop = asyncio.Event()
        runner = BatchRunner(max_concurrency=1, grace=0.2)
        t0 = time.monotonic()
        try:
            report = await runner.run([TaskSpec("stubborn", stubborn(stop), timeout=0.1)])
            return time.monotonic() - t0, report.records[0]
        finally:
            stop.set()
            await asyncio.sleep(0.1)

    took, rec = asyncio.run(scenario())
    assert 0.3 <= took < 0.6               # 0.1 秒超时 + 0.2 秒宽限期
    assert (rec.state, rec.cleanup) == (S.TIMEOUT, Cleanup.INCOMPLETE)


def test_cooperative_timeout_cleanup_done():
    async def scenario():
        runner = BatchRunner(max_concurrency=1)
        report = await runner.run([TaskSpec("B", slow(), timeout=0.1)])
        return report.records[0]

    rec = asyncio.run(scenario())
    assert rec.state is S.TIMEOUT and rec.cleanup is Cleanup.DONE


# ---------- 「状态机合法」（用户起草） ----------

@pytest.mark.parametrize("src,dst", list(itertools.product(TaskState, TaskState)))
def test_state_machine_all_36_pairs(src, dst):
    rec = TaskRecord("x", timeout=1.0)
    rec.state = src                        # 直接设置起点，只为测试 transition 本身
    if (src, dst) in ALLOWED:
        rec.transition(dst)
        assert rec.state is dst
    else:
        with pytest.raises(IllegalTransition):
            rec.transition(dst)
        assert rec.state is src


def test_allowed_transitions_exactly_six():
    assert ALLOWED == {
        (S.PENDING, S.RUNNING), (S.PENDING, S.CANCELLED),
        (S.RUNNING, S.SUCCEEDED), (S.RUNNING, S.FAILED),
        (S.RUNNING, S.TIMEOUT), (S.RUNNING, S.CANCELLED),
    }


@pytest.mark.parametrize("repeat", range(20))
def test_cancel_just_before_timeout(repeat):
    """原名 test_timeout_and_cancel_at_same_moment，名不副实（用户审查发现）：
    取消从测试代码执行时开始计 0.2 秒，超时要等任务真正开始运行后才开始计 0.2 秒，
    所以取消总是略早到达。这里测的其实是“取消略早于超时”。"""
    async def scenario():
        runner = BatchRunner(max_concurrency=1)
        batch = asyncio.create_task(runner.run([TaskSpec("B", slow(), timeout=0.2)]))
        loop = asyncio.get_running_loop()
        loop.call_at(loop.time() + 0.2, batch.cancel)
        with pytest.raises(asyncio.CancelledError):
            await batch
        return runner.records["B"]

    rec = asyncio.run(scenario())
    assert rec.state is S.CANCELLED         # 只写入一个最终状态，外部取消优先
    assert [s for s, _ in rec.history] == [S.PENDING, S.RUNNING, S.CANCELLED]


def test_cancel_during_timeout_cleanup():
    """用户决定：超时后正在清理不听话的工具时用户按 Esc → 最终 CANCELLED，调用者收到 CancelledError，
    结果仍可按 ID 查到。"""
    async def scenario():
        stop = asyncio.Event()
        runner = BatchRunner(max_concurrency=1, grace=0.3)
        batch = asyncio.create_task(runner.run([TaskSpec("B", stubborn(stop), timeout=0.2)]))
        while runner.records.get("B") is None or runner.records["B"].state is not S.RUNNING:
            await asyncio.sleep(0.01)
        t_running = time.monotonic()
        await asyncio.sleep(0.3 - (time.monotonic() - t_running))   # 0.2s 超时触发，0.3s 时仍在清理
        assert runner.records["B"].state is S.RUNNING               # 前提检查：TIMEOUT 还没写入
        batch.cancel()
        t0 = time.monotonic()
        try:
            with pytest.raises(asyncio.CancelledError):
                await batch
            return time.monotonic() - t0, runner.records["B"]
        finally:
            stop.set()
            await asyncio.sleep(0.1)

    took, rec = asyncio.run(scenario())
    assert took < 0.15                     # 第 9 站：已经在清理了，取消到来就不再重新等一遍 grace
    assert rec.state is S.CANCELLED
    assert rec.cleanup is Cleanup.INCOMPLETE
    assert [s for s, _ in rec.history] == [S.PENDING, S.RUNNING, S.CANCELLED]


# ---------- 补充：Runtime 自身的 bug 快速失败 ----------

def test_runtime_bug_fails_fast(monkeypatch):
    """设计决定：Runtime 自身出 bug 时取消整批（方案三选 TaskGroup 的理由）。"""
    original = TaskRecord.transition

    def buggy(self, new, **kw):
        if self.task_id == "buggy" and new is S.SUCCEEDED:
            raise KeyError("runtime bug")      # 模拟 Runtime 自己的代码出错
        return original(self, new, **kw)

    monkeypatch.setattr(TaskRecord, "transition", buggy)

    async def scenario():
        runner = BatchRunner(max_concurrency=3)
        with pytest.raises(ExceptionGroup):
            await runner.run([
                TaskSpec("buggy", ok("x", 0.05), timeout=1.0),
                TaskSpec("other", slow(), timeout=10.0),
            ])
        return runner.records["other"]

    other = asyncio.run(scenario())
    assert other.state is S.CANCELLED
