# Steward 文档总览（`docs/`）

`docs/` 顶层仅存放**使用指南、架构手记与规范契约**；所有**跨底座跑分、文件系统压测与生产遥测实证报告**均独立归档于 **[`docs/benchmarks/`](benchmarks/README.md)**。

## 1. 上手指南与离线手册

- **[`harness-integration.zh.md`](harness-integration.zh.md)**（[English](harness-integration.md)）— 一键将 Steward 挂载进 Claude Code、OpenAI Codex、DeepSeek Harness (`dsh`) 与 Google Antigravity 的分工与配置指南。
- **[`manual.html`](manual.html)** — 100% 离线单文件交互式操作手册（支持参数检索、命令构建器与架构图解）。
- **[`../llms.txt`](../llms.txt)** — 面向外部 Agent 的零漂移机器可读契约。

## 2. 架构设计与协议契约

- **[`engineering-notes.md`](engineering-notes.md)** — 微内核设计取舍、Byte-0 前缀钉死、双水位因果折叠与世界线并发边界。
- **[`domain-pack-contract.md`](domain-pack-contract.md)** — 仓外只读挂载（`--read-dir`）、声明式领域包（`--pack`, `steward.pack.v1`）、只读技能包（`steward skill`）与无盘探针（`STEWARD_PROBE`）。
- **[`acp-contract.md`](acp-contract.md)** & **[`acp-integration.md`](acp-integration.md)** — Agent Client Protocol (ACP v1) stdio 服务契约、热更新（`_steward/reconfigure`）与宿主集成说明。
- **[`mcp-and-auth-contract.md`](mcp-and-auth-contract.md)** — `stdio` / Streamable HTTP MCP 客户端、Byte-0 元工具折叠与 OAuth 2.1 凭据库。
- **[`rust-kernel-contract.md`](rust-kernel-contract.md)** — Rust `steward-kernel-bridge` 内容寻址 Bonsai 快照树、K-路 Myers `merge_trees` 与多模态感知桥接契约。
- **[`runtime.md`](runtime.md)** — 进程组隔离、会话收割围栏（`steward.reap.v1`）与信号终止语义。

## 3. 实测基准与评测归档

- **[`benchmarks/README.md`](benchmarks/README.md)** — 全部实测基准总目录（`v2.16` 800K 多模态 3D 建模与 33MB 仿真日志跨框架对决、`v2.14` 内核 `OverlayFS` 与 `120 MiB` 流式大日志、`v2.9` 开源 Python PR 盲测与 `8 KiB` Spill 线缆取证、`v2.8` `15.4B` 生产遥测研究及早期历史归档）。
