"""第 10 站回归测试：任务落盘到 SQLite 后，表里的每一行要和真实发生的事对得上。

场景由 AI 列出、断言由用户写。每个测试跑一批命令，然后直接读数据库文件看那一行。
"""
import asyncio
import sqlite3

import pytest

from agent_runtime.batch import BatchRunner, CommandSpec
from agent_runtime.store import open_store
from agent_runtime.task_state import Cleanup, TaskState


def run_with_store(db_path, specs, max_concurrency=4):
    """带数据库跑一批命令，跑完返回报告。"""
    db = open_store(db_path)
    try:
        runner = BatchRunner(max_concurrency, store=db)
        return asyncio.run(asyncio.wait_for(runner.run(specs), 10))
    finally:
        db.close()


def row(db_path, task_id):
    """读出某个任务那一行，变成字典：row(...)["state"] 就是 state 列的值；没有这一行返回 None。"""
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    r = db.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
    db.close()
    return dict(r) if r else None


# ---------- 场景 ①：命令正常结束 ----------

def test_success_row_is_complete(tmp_path):
    db_path = tmp_path / "tasks.db"
    run_with_store(db_path, [CommandSpec("ok", ["true"], timeout=5)])
    r = row(db_path, "ok")
    print(r)
    assert r["state"] == 'SUCCEEDED'
    assert r["returncode"] == 0
    assert r["cleanup"] == 'DONE'
    assert r["pgid"] is not None
    assert r["leader_start"] is not None
    assert r["started_at"] is not None


# ---------- 场景 ②：命令超时 ----------

def test_timeout_row(tmp_path):
    db_path = tmp_path / "tasks.db"
    run_with_store(db_path, [CommandSpec("slow", ["sleep", "5"], timeout=0.5)])
    r = row(db_path, "slow")
    print(r)
    assert r["state"] == 'TIMEOUT'
    assert r["returncode"] == -15
    assert r["cleanup"] == 'DONE'
    assert r["pgid"] is not None


# ---------- 场景 ③：命令自己失败 ----------

def test_failed_row(tmp_path):
    db_path = tmp_path / "tasks.db"
    run_with_store(db_path, [CommandSpec("bad", ["sh", "-c", "exit 3"], timeout=5)])
    r = row(db_path, "bad")
    print(r)
    assert r["state"] == 'FAILED'
    assert r["returncode"] == 3
    assert r["cleanup"] == 'DONE'
    assert r["pgid"] is not None


# ---------- 场景 ④：排队中被取消 ----------

def test_queued_cancel_row(tmp_path):
    db_path = tmp_path / "tasks.db"
    db = open_store(db_path)
    runner = BatchRunner(max_concurrency=1, store=db)
    specs = [
        CommandSpec("running", ["sleep", "5"], timeout=10),
        CommandSpec("queued", ["true"], timeout=5),
    ]

    async def scenario():
        t = asyncio.create_task(runner.run(specs))
        await asyncio.sleep(0.3)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t

    try:
        asyncio.run(asyncio.wait_for(scenario(), 10))
        r = row(db_path, "queued")
        print(r)
        assert r is None
        assert runner.records["queued"].state is TaskState.CANCELLED
        assert runner.records["queued"].cleanup is Cleanup.NOT_STARTED
    finally:
        db.close()


# ---------- 场景 ⑤：运行中被取消 ----------

def test_running_cancel_row(tmp_path):
    db_path = tmp_path / "tasks.db"
    db = open_store(db_path)
    runner = BatchRunner(max_concurrency=4, store=db)

    async def scenario():
        t = asyncio.create_task(runner.run([CommandSpec("run", ["sleep", "5"], timeout=10)]))
        await asyncio.sleep(0.3)
        t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t

    try:
        asyncio.run(asyncio.wait_for(scenario(), 10))
        r = row(db_path, "run")
        print(r)
        # TODO（用户写）：运行中被取消的任务，这一行的 state / returncode / cleanup / pgid 分别是什么？
    finally:
        db.close()