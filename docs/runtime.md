# 执行层语义

> `agent_runtime/` 的约定。`steward/` 上层依赖这些语义，改之前先读这里。

## 平台与进程归属

Steward 要求 POSIX（Linux、macOS；Windows 请在 WSL2 内运行 Linux 版）。`steward doctor` 的 `platform` 项检查 `dir_fd` 文件操作、`O_DIRECTORY`、`O_NOFOLLOW`、`O_NONBLOCK`、`fcntl.flock` 和进程组能力。缺少必需能力时退出码为 1，不降级到不安全的路径操作。`agent_runtime.process.run_command` 在创建子进程前独立检查 `os.getpgrp`、`os.killpg`、`SIGTERM` 和 `SIGKILL`。Linux `/proc` 可增强逃逸进程发现，不是启动条件。

| 需要的生命周期 | 做法 | 清理边界 |
|---|---|---|
| 单次调用 | 前台 `bash` / `CommandSpec` | 直接子进程退出即清理整组；`&` 不能让服务常驻。 |
| 当前会话 | `stdio` MCP | 会话持有进程组，跨调用复用，关闭或 `reap` 时清理。 |
| 独立服务 | 外部进程管理器托管；Python `TaskSpec` 只发有超时的请求 | 修改服务状态须声明 `Write.EXTERNAL`，仅主干可写。取消请求不等于停止服务或撤销副作用。 |

## 三个字段，别混

| 字段 | 回答的问题 | 谁决定 |
|---|---|---|
| `state` | Runtime 为什么结束它 | Runtime 自己的原因：工具自身异常、超时、外部取消 |
| `cleanup` | 现场收拾干净了吗 | 清理结果：DONE / INCOMPLETE / NOT_STARTED |
| `returncode` | 直接子进程自己怎么死的 | 抄进程真实值，Runtime 不改写 |

命令成功但留下逃逸进程 → `SUCCEEDED + INCOMPLETE`。不能记成 FAILED，否则上层会把已经成功的副作用重试一遍。

## 状态机

```
PENDING → RUNNING / CANCELLED
RUNNING → SUCCEEDED / FAILED / TIMEOUT / CANCELLED
```

- 终态不可再改；多个结局同时到达先到先得。
- 外部取消优先于超时（超时还没写终态时，最终记 CANCELLED）。
- Runtime 自身 bug（含非法转换）→ 整批快速失败（`RuntimeBug`）：此时记录不可信，继续跑没有意义。

## 子进程

- 每条命令一个独立进程组（`start_new_session=True`），组号 = 直接子进程的 pid。
- 结束判定只看直接子进程（方案甲）：它退出就定结果，随后清理整组，不白等、不留孤儿。
- 清理：整组 SIGTERM → 宽限期（`grace`，默认 2 秒）→ 整组 SIGKILL → 最多再等 `drain_grace`（0.5 秒）读完剩余输出。
- 归属检查：拒绝组号 ≤ 1 或等于 Runtime 自己的组；只按组号发信号，从不按进程名匹配。
- 输出：Runtime 自己持续读，只留最后 64 KiB，同时记总字节数和是否截断。后代拿着 pipe 也不会卡死。

这与模型预览是两层预算。Steward 的 `bash` 将原始输出写入临时文件，**8 KiB** UTF-8 预览已计入状态说明、截断位置、`read offset=` 提示和 `[exit code: N]`。截断时发布原始日志；`Cleanup.INCOMPLETE` 时不发布，也不把子进程的成功当成验证通过。`Tools.bash_hint` 只追加独立的上下文建议，不改写观察、收据或日志。

## 取消

- 外部取消先清理，把结果写进记录本，再把 `CancelledError` 原样抛出。吞掉取消等于拒绝被取消。
- 清理途中再次取消：立刻升级 SIGKILL，仍要确认组清空，之后的取消一律忽略。
- 整批取消时，每一次取消都转发给还没结束的任务（`TaskGroup` 只转发第一次）。

## 落盘（SQLite，Linux 进程识别）

- spawn 前写 `STARTING`；spawn 后补 `pgid` / `leader_start` / `started_at` 并改成 `RUNNING`（只改仍是 STARTING 的行）；结束时写终态（只改非终态行，终态不被覆盖）。
- `token` 同时写进 STARTING 行和子进程环境变量，重启后扫 `/proc/*/environ` 找回。
- 同一次开机内 `pid + starttime`（`/proc/<pid>/stat` 第 22 项）唯一，`boot_id` 区分开机。
- 「写了 STARTING 但进程还没起来」和「起来了但 pgid 还没写回去」在表里一模一样 → 只能标 UNKNOWN：不重跑、不发信号。
- 找不到进程 ≠ 没跑过：`/proc` 只看活进程，短命令可能已经结束，退出码被收养者回收后永久丢失。

## 已知局限

- 进程组信号无法触达 `setsid` 逃逸者。Linux 上 `steward reap` 可借助 `/proc` 查找继承标记的进程；无法确认已知逃逸者被清理时，不能宣称围栏成功。
- 组全空后组号理论上可能被复用；窗口短，风险低。
- 协程工具无法强制终止（吞掉 `CancelledError` 就停不下来）→ 不可信的工具一律作为子进程运行。
- 工具收到 SIGTERM 后又起新进程，宽限期后会被 SIGKILL，它们自己没机会收尾。
- 用到了 asyncio 的内部属性 `_transport`，Python 升级时需要回归测试。
