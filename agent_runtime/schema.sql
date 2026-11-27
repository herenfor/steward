CREATE TABLE tasks (          -- 建一张叫 tasks 的表
    task_id         TEXT PRIMARY KEY, 
    pgid            INTEGER,           
    state  TEXT NOT NULL CHECK (state IN ('STARTING','PENDING','RUNNING','SUCCEEDED','FAILED','TIMEOUT','CANCELLED','UNKNOWN')),
    token           TEXT NOT NULL,
    leader_start    INTEGER,
    boot_id         TEXT NOT NULL,
    argv            TEXT,
    started_at      REAL,
    timeout         REAL,
    returncode      INTEGER,
    cleanup  TEXT CHECK (cleanup IN ('NOT_STARTED','DONE','INCOMPLETE'))
) STRICT;                      -- 分号结束一句。STRICT 的作用见下面