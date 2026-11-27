"""任务表的读写（第 10 站）：把任务记录写到磁盘上，Runtime 被 kill -9 之后记录仍在。

- 表结构由用户手写（schema.sql）；关键 SQL 的语义由用户决定，语句和管道由 AI 写。
- SQL 里用 `:名字` 占位，值由 sqlite3 按名字填进去，不要用字符串拼接（防注入、防引号出错）。
- 每次写完立刻 commit：没有 commit 的写入，进程一死就没了（事务留到第 11 站）。
"""
import sqlite3
from pathlib import Path

SCHEMA = Path(__file__).with_name("schema.sql")

# ---- 三句关键 SQL：语义（改哪些行、查哪些状态）由用户决定，语句由 AI 写 ----

# 启动进程之前：插入一行 STARTING。可用的名字：:task_id :token :boot_id :argv :timeout
INSERT_STARTING = """
INSERT INTO tasks (task_id, state, token, boot_id, argv, timeout)
VALUES (:task_id, 'STARTING', :token, :boot_id, :argv, :timeout)
"""

# 进程启动之后：补上进程信息，状态改成 RUNNING；只改仍是 STARTING 的行（已被取消的不改回 RUNNING）。可用的名字：:task_id :pgid :leader_start :started_at
MARK_RUNNING = """
UPDATE tasks
SET pgid = :pgid, leader_start = :leader_start, started_at = :started_at, state = 'RUNNING'
WHERE task_id = :task_id AND state = 'STARTING'
"""

# 重启时：取出所有还没结束的任务（UNKNOWN 等人来判断，不自动处理），返回 task_id, state, token, pgid, leader_start, boot_id 六列
LOAD_UNFINISHED = """
SELECT task_id, state, token, pgid, leader_start, boot_id
FROM tasks
WHERE state IN ('STARTING', 'PENDING', 'RUNNING')
"""

# 任务结束时：写上结果。只改还没结束的行，终态不会被覆盖（和 MARK_RUNNING 同一个原则）
FINISH = """
UPDATE tasks
SET state = :state, returncode = :returncode, cleanup = :cleanup
WHERE task_id = :task_id AND state IN ('STARTING', 'RUNNING')
"""

TOKEN_ENV = "AGENT_RUNTIME_TOKEN"   # 子进程环境变量里的记号：重启后靠它在 /proc/*/environ 里找回进程

# ---- 管道（AI 写） ----

def boot_id() -> str:
    with open("/proc/sys/kernel/random/boot_id") as f:
        return f.read().strip()


def start_time(pid: int) -> int:
    """/proc/<pid>/stat 第 22 项：进程启动时刻（开机后的时钟滴答数）。命令名可能含空格和括号，从最后一个 ')' 之后数。"""
    with open(f"/proc/{pid}/stat") as f:
        return int(f.read().rsplit(")", 1)[1].split()[19])


def open_store(path: str | Path) -> sqlite3.Connection:
    """打开（不存在就创建）数据库文件；表不存在时按 schema.sql 建表。"""
    db = sqlite3.connect(path)
    exists = db.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'tasks'").fetchone()
    if not exists:
        db.executescript(SCHEMA.read_text(encoding="utf-8"))
    return db


def insert_starting(db, task_id, token, boot_id, argv, timeout):
    db.execute(INSERT_STARTING, {"task_id": task_id, "token": token, "boot_id": boot_id,
                                 "argv": argv, "timeout": timeout})
    db.commit()


def mark_running(db, task_id, pgid, leader_start, started_at) -> bool:
    """返回是否真的改到了一行（rowcount == 1）。"""
    cur = db.execute(MARK_RUNNING, {"task_id": task_id, "pgid": pgid,
                                    "leader_start": leader_start, "started_at": started_at})
    db.commit()
    return cur.rowcount == 1


def finish(db, task_id, state, returncode, cleanup) -> bool:
    cur = db.execute(FINISH, {"task_id": task_id, "state": state, "returncode": returncode, "cleanup": cleanup})
    db.commit()
    return cur.rowcount == 1


def load_unfinished(db) -> list[tuple]:
    return db.execute(LOAD_UNFINISHED).fetchall()
