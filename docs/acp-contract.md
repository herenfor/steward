# Steward ACP contract

`steward acp` serves JSON-RPC 2.0 over stdio: one UTF-8 object per line, one flushed line per response or notification. The host owns presentation, permissions and its external services. Steward owns the turn, causal graph and workspace publication. The protocol does not expose a database or a shell transport.

The **server** requires POSIX (Linux or macOS). Windows clients can launch the Linux build inside WSL2. Run `steward doctor` in that environment before connecting; use workspace and executable paths visible to the server.

## Negotiation

`initialize` returns `protocolVersion: 1`, `agentInfo: {name: "steward", version: VERSION}` and `agentCapabilities`:

| Capability | Value |
| --- | --- |
| `loadSession` | `true` |
| `sessionCapabilities` | `{"list":{},"resume":{},"fork":{},"close":{}}` |
| `promptCapabilities` | `{"image":true}` |
| `mcpCapabilities` | `{"http":true,"sse":false}` (`stdio` is unconditional ACP baseline; `http` covers Streamable HTTP + `dsbot`; legacy `sse` disabled) |
| `_meta.steering` | `{"supported":true}` |
| `_meta.steward.contractVersion` | `1` |
| `_meta.steward.methods` | `['_steward/status', '_steward/contract', '_steward/undo', '_steward/review', '_steward/race', '_steward/reap', '_steward/reconfigure', '_steward/trace', '_steward/telemetry', '_steward/events']` (ordered) |
| `_meta.steward` extensions | `hotplug: true, deskProtocolVersion: 2, writeDirs: true, foldTokens: true, softFoldTokens: true, readOnlyExec: true, askHost: true, milestones: true, hostTools: true, packTools: true, events: true, budget: true, artifacts: true` |
| `_meta.steward.runtime` | `{"overlayReady": bool, "telemetryEnabled": bool}` (single-threaded userns OverlayFS preflight + local telemetry state) |
| `_meta.steward.hostBridge` | `{"server":"dsbot","tools":["dsbot_list_tools","dsbot_call_tool"]}` |
| `_meta.steward.readMounts` | `true` (supports `_meta.steward.{readDirs, packs}` off-Bonsai mounts & diskless probes) |

Clients may negotiate `clientCapabilities._meta.steward.deskProtocolVersion` as `1` or `2` (and optionally cap per-session in `session/{new,load,resume,fork}` `_meta.steward.deskProtocolVersion`); unsupported versions return `-32602`. Read-only queries (`_steward/status`, `_steward/events`, `_steward/trace`, `_steward/telemetry`, `session/list`), preemption RPCs (`session/cancel`, `_steward/reap`), and client replies to reverse RPCs (`session/request_permission`, `_steward/ask_host`, `_steward/call_host_tool`) are dispatched without head-of-line blocking on `stdin`.

Invalid JSON: `-32700`. Invalid request: `-32600`. Unknown method: `-32601`. Invalid parameters, unknown sessions, mode violations and busy writes: `-32602`. Notifications have no reply. A client permission response carries the server's request ID, not the prompt ID.

## Sessions and identity

`?` marks an optional field. `configuration` contains `sessionId`, `modes`, `models` and `configOptions`. `load`, `resume` and `fork` accept a fresh `mcpServers` attachment just like `new`.

| Method | Parameters | Result / effect |
| --- | --- | --- |
| `session/new` | `cwd, mcpServers?, _meta.steward?` | Open a fresh root; validate mount and fold settings before capture; return configuration. |
| `session/load` | `sessionId, cwd?, mcpServers?, _meta.steward?` | Open; re-authorize mounts; replay raw user/assistant history, including user images; return configuration. |
| `session/resume` | same as `load` | Same resolution, mount re-authorization and configuration; **no replay**. |
| `session/fork` | `sessionId, cwd?, mcpServers?, _meta.steward?` | Open a new branch; inherit mounts and revalidate destination `cwd`; return configuration plus fork metadata, without replay. |
| `session/list` | `cwd?, cursor?` | `sessions: SessionInfo[]`, `nextCursor?`. No session opened. |
| `session/prompt` | `sessionId, prompt: ContentBlock[], _meta.steward.budget?` | One turn (optionally bounded by `{maxWallMs?, maxInputTokens?, maxTotalTokens?, maxModelCalls?}`); `stopReason`, `usage` for model turns, and (in `deskProtocolVersion: 2`) `_meta.steward` deliverable summary (`{state, stopDetail, error, branchId, headId, treeId, baseNode, baseTree, filesChanged, externalFilesChanged, deliverables, verification, budget?}`). Budget exhaustion maps to `stopDetail: "budget_reached"`. |
| `session/cancel` | `sessionId, clearInbox?: bool` | Cancel the active operation (`INCOMPLETE`); optionally clear unabsorbed steering inbox messages when `clearInbox: true`. |
| `session/close` | `sessionId` | Cancel, await cleanup, release store and spill directory. The DAG remains on disk. |

- Root: `config.new_session_id()` names `sessions/{db_sid}.db`. Fork: `{db_sid}.{branch_id}` names a branch in **that same database**. Forking a fork replaces the suffix; it never extends the ID.
- Accept `[A-Za-z0-9_.-]{1,120}` with no empty dot-separated segment. Resolve an existing exact database name first. Otherwise split at the first dot; both root database and branch must exist. A missing session is not created by opening it.
- Select the newest index entry matching the **whole** session ID, then the explicit branch, then the latest workspace branch. The index can point to a new active branch after undo or publication. An explicit fork ID remains addressable when its workspace index entry is displaced.
- A fork source may be open or closed. `_meta.steward.nodeId` must be on its raw chain (default: head). `carryHistory` is a boolean (default: `true`); `false` starts fresh history on the selected snapshot. Both paths preserve the source system prompt.
- Fork `cwd` defaults to the source branch's workspace. A missing or empty directory receives the selected node's tree. A non-empty directory is bound in place: no clearing or materialization. A symlink or non-directory target is invalid.
- Fork response `_meta.steward` contains `branchId, parentSessionId, fromNodeId`. The parent field is the requested session ID, not necessarily the root ID.
- Load/resume with a different existing `cwd` binds a branch in place. Without `cwd`, use the selected workspace. An open session ID cannot be reopened. Two IDs cannot own the same branch in the same database; reject the second open before recovering a `RUNNING` branch.

### Discovery and configuration

List the union of open IDs, workspace-index IDs and remaining database IDs, once each. An optional resolved `cwd` filters by branch workspace. Sort descending by `(updated_ms, session_id)` **before** slicing. `cursor` is a non-negative integer offset (decimal string on output), initially zero. Page size is 50; omit `nextCursor` at the end.

| `SessionInfo` | Source |
| --- | --- |
| `sessionId, cwd` | Session identity and resolved branch workspace. |
| `updatedAt` | UTC ISO-8601 timestamp. |
| `title?` | First genuine user task on the raw chain; first line, whitespace collapsed, at most 80 characters. Omit if absent. |
| `_meta.steward` | `{branchId, state}` of the selected branch. |

The saved entry caches the title. A fold receipt, stale-claim reminder or host context message is not a task. Replaying history is independent of listing and of the fold projection.

`session/set_config_option` takes `sessionId, configId, value` and returns `configOptions`. `session/set_mode(modeId)` and `session/set_model(modelId)` are dedicated setters on the same session. Configuration changes require an idle session.

Opening, loading, resuming, forking and displaying configuration make no network calls. The model picker lists the local whitelist as `<profile>/<model>` (model IDs may themselves contain `/`); a legacy single-model profile keeps its `<profile>` ID. An active raw model also appears in the picker. Each `models.availableModels` entry advertises `_meta.reasoningEfforts`, an ordered array of `{id, name}` pairs. `[]` means the host can hide the thinking selector. To populate a whitelist from an endpoint, use `steward config --discover`.

| Option | Invariant |
| --- | --- |
| `mode` | `read-only` uses snapshot tools. `read-only-exec` adds [per-command shell approval](acp-integration.md#read-only-diagnostics) in the physical workspace. `accept-edits` permits workspace edits and offers session approval for bash. `bypass` grants full access. Mode changes clear cached approvals. |
| `model` | A profile switch changes endpoint, credentials and model settings together. Per-model settings override the profile; CLI effort/output defaults apply when neither sets the field. A raw ID stays on the current connection. Switching applies the target default or carries the current effort to the nearest supported level (ties prefer non-disabled, then lower effort). |
| `thought_level` | Options refresh immediately on model switch: model `reasoning_efforts`, then profile `reasoning_efforts`, then the model family. Disabled is `none` (`off` accepted on input). Unsupported levels return `-32602`; an empty list rejects every level. Moving the slider never changes its options. |

## Turn notifications

`session/update` carries `{sessionId, update: {sessionUpdate, ...}, _meta: {steward: {seq, turnId?, nodeId?}}}` (and in `deskProtocolVersion: 2`, `update._meta.steward` carries the same monotonic per-session `seq` cursor). Tool updates correlate by `toolCallId`. Text-only `/compact`, `!undo`, `!review` are local commands; the same text with an image is a model prompt.

| `sessionUpdate` | Payload / order |
| --- | --- |
| `available_commands_update` | After opening, advertise `compact`. |
| `session_info_update` | `title, updatedAt` after turn metadata changes; after resume/fork when titled. |
| `user_message_chunk`, `agent_message_chunk` | Replayed user/assistant content; live assistant text is streamed without repeating the final answer. |
| `agent_thought_chunk` | Live reasoning text (tagged with `_meta.steward.role: "review"` during blind reviews). |
| `tool_call`, `tool_call_update` | Call with `name, title, kind, rawInput, status: "in_progress"` (unwrapping `RoutedTools` target names/inputs); completion status `completed` or `failed` with `_meta.steward: {failed, preview, exitCode?, spillPath?, editedPaths?, targetTool?, role?}`. |
| `compaction_update` | Same opaque `compactionId` in both notifications; `in_progress` emitted *before* folding / `:handoff` starts, followed by `completed` (or `failed`) when the fold settles. |
| `usage_update` | **Both** `used` and `size`, in tokens (`size` is `foldTokens` or `softFoldTokens`). In `deskProtocolVersion: 2`, also emitted on `session/{new,load,resume,fork}` and after each committed step/fold. |
| `steward_heartbeat` | When `milestones` or `deskProtocolVersion: 2` is active, forwards live model/tool liveness (`{phase, step, elapsedMs, attempt?, streamChars?, tools?}`). |
| `steward_inbox_update` | Reports steering inbox transitions (`status: "absorbed" \| "superseded" \| "cleared", messageIds, pendingCount`). |

- Ordinary gauge: last main-branch `prompt_tokens + completion_tokens` whenever a valid post-fold token gauge exists on the branch, not aggregate turn cost or a side-branch record. Immediately after folding (before the next main-branch completion), or without a gauge, estimate the current projected context. Do not display the discarded pre-fold level.
- `/compact` folds locally with the branch system prompt, effective baseline and commands from `_steward/contract` (including a lock persisted across resume), active tool surface and reasoning mode. Keep a hot tail when possible; target the soft low-water mark (`4 × tokens` bytes), minimum reclaim one byte. Report usage after success. No cut: `Nothing to compact.` and no compaction lifecycle.
- Turn `usage` is aggregate accounting: `inputTokens, outputTokens, cachedReadTokens, thoughtTokens, calls`. It is not the context gauge.

## Steering

`_session/steering` takes `sessionId, prompt, _meta?`. Each block must be non-blank text. Join blocks with a newline. `idleBehavior` lives under `_meta.steering`; boolean `supersedes` there takes precedence over `_meta.steward.supersedes` (default `false`).

| Session | `idleBehavior` | Outcome |
| --- | --- | --- |
| Regular turn running | `promptRequired` or `enqueue` | Append to branch inbox; `{outcome:"injected", messageId:"inbox-…"}`. |
| Idle | `promptRequired` (default) | `{outcome:"promptRequired"}`; no write. |
| Idle | `enqueue` | Same inbox write and result as a running turn. |
| Review, race or another non-steerable operation | either | `-32602`; no write. |

Unknown idle behavior is invalid. Supersession consumes older *pending* entries in that branch only. Injection acknowledges storage, not model consumption. The loop absorbs the inbox at the next step boundary without cancellation, a second prompt runner or edits to previously sent messages.

## Live capabilities

`steward skill list [--cwd DIR] [--discover-external] --output json` returns `steward.skills.v1`. Use `steward skill add [NAME] DIR [--disabled]`, then `enable NAME`, `disable NAME` or `remove NAME` (registry only). External discovery is inventory only. On new/load/resume, `_meta.steward.skills` replaces default selection: omit for valid enabled workspace, global and registered skills; specify exact names or directories (including disabled ones), or `[]` for none. This corresponds to repeatable `--skill` and `--no-skills`. Skills add only an on-demand SKILL.md catalog and read authority outside the workspace, never checks or PATH.

`_steward/reconfigure` takes `{sessionId, readDirs?, writeDirs?, foldTokens?, packs?, skills?, noSkills?, mcpServers?, hostTools?}`. Each array replaces its dimension on the latest desired epoch; omission preserves it. Ambient mounts remain in force. Invalid grants, nonempty skills with `noSkills:true`, attempts to change Desk flags or exceed `--no-skills` / `--no-mcp` return `-32602` without changing either epoch. `dsbot` is fixed at open. See the [integration examples](acp-integration.md) for writable roots and fold-window resets.

The result is `{epoch, status, activeEpoch, pendingEpoch, skills, readDirs, writeDirs, foldTokens, softFoldTokens, packs, mcpServers, hostTools, packTools}` (names for skills, servers, and tools). Idle changes are `applied`; while busy, one `queued` candidate supersedes the previous one. Only Trunk promotes it after a committed step (including parallel collapse), lease checkpoint or normal operation completion. `session/update` → `steward_capabilities_update` reports the catalog with `{epoch, previousEpoch, status:"applied", changed}`. Catalog changes append tail context, including `none` on removal. Cancellation, reap, close and disconnect discard pending grants. `_steward/status.capabilities` returns the active catalog, `effectiveFoldTokens`, `epoch`, `pendingEpoch`, `noSkills`, `mcpEnabled`, `askHost`, `milestones`, `hostWait` and only `{name,transport,toolCount}` per MCP server, from cache without discovery or credentials.

## Optional Desk channel

Set `askHost` and/or `milestones` to `true` **both** in `initialize` → `clientCapabilities._meta.steward` and the session open's `_meta.steward` (including fork). Each defaults off and is frozen per session. Replay never generates milestones. A negotiated `ask_host` is exclusive, Trunk-only and must be the sole call; it grants no permission and creates no effect or receipt. Only two distinct questions may be dispatched per turn. `fact`, `convention` and `capability` require prior local investigation; `product` and `irreversible` require two distinct options.

Reverse RPC `_steward/ask_host` (`ask-N`) carries `{sessionId, turnId, toolCallId, epoch, timeoutMs:900000, category, question, evidence, options}`. Supply a nonblank question (≤800 characters), 1–5 `{source,finding}` pairs (≤240/400), 0–4 options (≤300 each). Return `outcome:"answered"` with `source:"secretary"|"human"`, `answer` (retained up to 4096 characters), optional integer `selectedOption`; `"declined"` with optional `reason`; or `"retry"` with optional `epoch,note`. **After queuing a grant, reply retry rather than waiting for application**: the observation commits under the old epoch, then the swap precedes the next model request. Late replies are ignored.

`steward_milestone` updates carry `{schema:"steward.milestone.v1", turnId, sequence, kind, timestampMs, branchId, step, epoch, nodeId, treeId, data}`. Kinds: `turn.started`, `workspace.changed` (emitted on every committed step advancing `treeId` or `effectId`, carrying `filesChanged, externalFilesChanged, effectId, blastRadiusSummary`), `parallel.started` / `parallel.finished` (split, probe, race, carrying `slices` plans and admission/withholding verdicts), `verification.changed` (causal `not_configured`, `unknown`, `failed`, `passed`, including regressions), `host.waiting` / `host.resolved`, `lease.renewed`, `progress.stalled`, and exactly one `turn.finished` (including deliverable summary and `verificationDetail`) including cancellation or failure. These are observations, not control messages.

## External host boundary

| Surface | Contract |
| --- | --- |
| `dsbot` host bridge | HTTP server named `dsbot`, loopback hostname only. No proxy, redirect or standalone SSE transport. Exposed via fixed `dsbot_list_tools(query?, name?)` and `dsbot_call_tool(name, arguments?)` (`kind:"fetch"`, `_meta:{mcpServer:"dsbot"}`). |
| Generic `mcpServers` | Non-`dsbot` `stdio` (`command, args?, env?`) and Streamable `http` (`url, headers?`) servers mount onto the peripheral MCP Client bus (see [docs/mcp-and-auth-contract.md](mcp-and-auth-contract.md)); `type:"sse"` is rejected with `-32602`. Exposed via exactly two byte-constant meta-tools: `mcp_list(server?, query?, tool?, kind?)` and `mcp_call(server, tool?, arguments?, uri?)` (`kind:"fetch"`, `_meta:{mcpServer:"<server>"}` or `"*"`). |
| In-band `@host` & `@pack:<name>` | Declarative `_meta.steward.hostTools` (on `session/{new,load,resume,fork}` and `_steward/reconfigure`) and `pack.json` `tools` mount onto the same `mcp_list`/`mcp_call` bus as virtual servers `@host` and `@pack:<name>` (listed in `Active MCP servers: ...`; zero Byte-0 tool bloat). `@host` invokes reverse JSON-RPC `_steward/call_host_tool` (`host-N`, `{sessionId, turnId, epoch, toolCallId, name, arguments, timeoutMs}`) without holding `permission_lock` and parses MCP-shaped `{content, isError?}` replies. `@pack:<name>` executes verified pack binaries directly (no shell) with JSON args on stdin and `STEWARD_ARTIFACT_DIR` on writable Trunk turns. Both are Trunk-only (denied in probes, slices, and blind review); `read-only` allows `readOnly:true` `@host` tools only and denies `@pack:*`; `read-only-exec` allows `readOnly:true` `@pack:*` behind approval. `session/fork` never inherits live host approvals. |
| Approval & fencing | In `accept-edits`, external MCP, DS Bot, and approval-gated tool calls require `session/request_permission`. `allow_always` applies only to the same `(authority, operation, scope)` triple—unwrapping routed calls via `Tools.resolve_call` so `operation` is always the real target tool name (never the outer wrapper)—and clears on mode change, fork, rebind or close. Single-shot requests (`scope: null`) never offer `allow_always`. Permission prompts surface target subtool names and unwrapped `rawInput`. Lists, resources and `annotations.readOnlyHint: true` tools need no approval by default. `stdio` MCP subprocesses strip `SENSITIVE_ENV_KEYS`, avoid fd leakage, register in the `reap` process ledger, and are fenced on `session/close`, `_steward/reap`, EOF watchdog, and `steward reap`. |
| In-process `RoutedTools` | `route_tools(CustomTools, split_writes=True)` adds `<prefix>_write` alongside the default `<prefix>_help`/`<prefix>_call` for a domain catalog. `_call` rejects writes and approval requests. `_write` grants no authority: both routes unwrap to the same target, payload and `(authority, target, scope)` approval key. Declarations stay Byte-0 identical across `STEWARD_PROBE`, `STEWARD_SPLIT` and `recon -> race`; execution restrictions still apply. |
| Model tool array | Kernel definitions for the mode plus the fixed MCP pair even at zero servers unless `--no-mcp`, `dsbot_*` when attached and `ask_host` when negotiated. Never expand a mutable remote catalog into model tools. |

**Byte 0 is immutable.** Only new roots include enabled peripheral notes in their initial system prompt. Load, resume and fork do not retrofit that prompt or rewrite prior messages.

**Evidence and advice are distinct.** The 8 KiB `bash` and routed-call preview budget includes the exit-code footer. A Python embedder's `Tools.bash_hint` adds only tail context, not a tool update, receipt, approval or verification result.

Before appending a regular user turn on an attached branch, check its system prompt and visible `context` messages for each required note. If any is absent, append `[context(note), ..., user(prompt)]` in **one node**; otherwise append just the user message. Preserve images. The last message is always the unanswered user turn for preflight folding. Internal context is not replayed as a user chunk or considered by task extraction. A subsequent turn restores missing notes if a fold removed them.

A `:handoff` request pins the main step's tool definitions and disables tool choice. Its serialized tools are identical to the main request even with bridges or generic MCP servers attached. Review is file-only. Race candidates retain the attached definitions but may not dispatch external writes.

- **Read-only mounts & Domain Packs (`_meta.steward.{readDirs, packs}`):** `session/new`, `session/load` and `session/resume` accept optional string arrays `readDirs` and `packs` (merged with server CLI `--read-dir`/`--pack` and `config.json` ambient defaults; ambient entries overlapping `cwd` are skipped to permit self-editing a pack repo, whereas explicit `_meta` overlaps fail fast before snapshot capture). `session/fork` inherits the open source policy and revalidates destination `cwd` before materialization; switching `model` or `profile` never mutates authorized mounts, and grants are never recovered from transcript text. `_steward/contract(commands=[])` clears active checks without re-injecting pack defaults. See [docs/domain-pack-contract.md](domain-pack-contract.md).
- **Worldline split-fold & diskless probes (`depth <= 1`):** writable ACP turns support adaptive or `--split` worldline slicing (`--max-worldlines`, default `4`, `0` disables; `--worldline-timeout` or `config.json` `worldline_timeout` overrides effort-tiered hard cutoff `900s`/`1500s`/`2400s`, with a tool-free closing turn at the soft deadline). A hard-timed-out `INCOMPLETE` slice is withheld unless it has explicit, non-empty `verification_commands` and all of them passed locally on the final `tree_id`. Both writable and `read-only` turns support diskless read-only `STEWARD_PROBE` whenever mounts are attached or `--probe` is set. Concurrent worldlines and race candidates use independent per-branch `prompt_cache_key` / `session_id` while keeping pinned Byte-0 wire tool definitions and `X-Steward-Parent-Branch` affinity; model-facing collapse cards omit internal SQLite hex `branch=`/`tree=` IDs. When `dsbot` and/or generic MCP servers are attached, write-split children keep the identical wire tool schema while rejecting `dsbot_call_tool` and external MCP writes as trunk-only; probe children keep Trunk's exact wire definitions while denying all tools except `read`/`glob`/`grep` before dispatch or host approval. In `accept-edits`, child `bash` requests serialize through a session-level permission lock with branch-and-step-qualified UI `toolCallId`s and `[W{i}]` / `[P{i}]` titles (model call IDs stay unchanged); child text/thought deltas and child compaction events stay off the trunk stream. Collapse publishes optimistically via `B -> M -> P` and persists authored collapse metadata in `{sid}.db` so `!undo` / `_steward/undo` works across `session/fork` and multi-session `session/resume` without reverting unrelated live saves. Stream timeouts (`--timeout` / `--idle-timeout`) likewise scale by active effort (`240s`/`900s`, `high` `360s`/`1500s`, `xhigh`/`max`/`ultra` `600s`/`2400s`).

## Causal kernel primitives · contractVersion 1

All methods below require an open `sessionId`. IDs and tree references are opaque. Status and contract reads do not capture the live filesystem or advance the head.

| Method | Additional parameters | Result fields |
| --- | --- | --- |
| `_steward/status` (alias `_session/status`) | `baseTree?: string, includeDiff?: bool, maxDiffBytes?: integer, diffPaths?: string[], includeReceipts?: bool, includeFolds?: bool` | `sessionId, seq, streamId, branchId, headId, treeId, effectId, externalEffects, pendingEffects, baseNode, baseTree, state, mode, blastRadius, blastRadiusDetail, filesChanged, externalFilesChanged, pendingInbox, capabilities, verification, folds?, receipts?, diffTruncated, diff?` |
| `_steward/events` | `afterSeq?: integer >= 0` (`<= session.seq`) | `{sessionId, streamId, oldestSeq, seq, truncated, events}` from the bounded per-session replay ring buffer (`512` events / `2 MiB` UTF-8 max); served on the non-blocking read-only fast path. |
| `_steward/trace` | `branchId?: string, afterNodeId?: string, includeDiffs?: bool, maxDiffBytes?: integer` | `steward.trace.v1` structured causal DAG (`seq, incremental, after_node_id, session, summary, branches, nodes, children, branch_heads, runs`) without base64 image bloat |
| `_steward/telemetry` | `sessionId?: string, limit?: integer` | `{status, summary, errors, sessionRuns?}` sanitized local telemetry snapshot |
| `_steward/contract` | `commands?: string[]` | `commands, locked, baseline` |
| `_steward/undo` | `nodeId?, workspaceOnly?: bool` | `changed, undoneToNodeId, branchId, headId, treeId` |
| `_steward/review` | `task?, baseTree?, maxSteps?` | `verdict, reason, branchId, steps, coverageComplete, usage` (streams live `role:"review"` thoughts, tool calls, and heartbeats) |
| `_steward/race` | `prompt: string, candidates?, strategies?, reconSteps?, maxSteps?, shareDeps?` | `state, winnerBranch, branchId, treeId, verification, materialized, filesChanged, candidates, text, error, usage` (streams live `role:"recon"\|"candidate"` events) |
| `_steward/reap` | `graceMs?: integer >= 0` (default 500), `undo?: bool` (default false), `clearInbox?: bool` (default true) | `sessionId, cancelled, killedPgids, killedEscapedPids, fenced, recoveredBranches, undone, changed, workspaceUndone, uncommittedWorkspaceChanges, externalEffects, pendingEffects, clearedInbox, fullyUndone` |

- **Status:** compare the committed head against a known `baseTree` in the session store, or the saved baseline if omitted or `null`. Pass an earlier tree ID for cumulative changes across turns without changing the saved baseline. Return sorted changed paths, blast-radius summary, ordered fold and command-receipt records; include unified diff only on request. `verification` contains `commands, status, exitCode, locked`; status is `not_configured` with a `null` exit code when no checks are configured, otherwise exact checks are evaluated on the current tree after the last external-write boundary. Exploratory command receipts remain available separately in `receipts`. Reads are valid mid-turn.
- **Contract:** omission reads the effective commands and baseline, including any active branch lock. Setting requires idle; preserve each non-blank string exactly (1–3999 characters), deduplicate in first-seen order. `[]` clears the configured checks and the active lock.
- **Undo:** idle and writable. Reverse the last writable turn's delta to its saved `base_node/base_tree`, or use the immutable tree of an explicit ancestor. Apply against the live workspace, preserve unrelated changes, reject conflicting changes. Publish a fork in place; never rewind the old branch. `changed:false` means the target is already the head. `!undo` uses the same operation. If the span contains irreversible or pending external calls, undo refuses unless `workspaceOnly: true` (CLI: `steward undo --workspace-only`). This retains the external effects and invalidates pre-undo checks.
- **Review:** idle. Default to the last genuine user task and the entry's base tree. Blind review sees a bounded evidence bundle (snapshot root, mounted roots, diff, verification receipts and external-effect summary) and read-only snapshot tools; no disk checkout or author history. Verdicts are `APPROVED`, `NEEDS_FIX`, `NO_DIFF`, `INCOMPLETE_COVERAGE` or `ERROR`. `coverageComplete` is false when off-snapshot external effects are not represented by the Bonsai diff; a no-diff review with such effects returns `INCOMPLETE_COVERAGE` and requires human/host verification. `!review` renders the same verdict and reason as text.
- **Race:** idle and writable. Resolve at least two candidate strategies (default three); explicit count and strategy list must agree. `reconSteps` defaults to zero; positive values share read-only recon before candidates diverge. `shareDeps` defaults to true. Candidates run in isolated workspaces with the session's resolved checks. Only publication writes the winning delta back to the live workspace.
- **Race permissions:** in `accept-edits`, authorize each candidate bash call under the parent session before dispatching its batch. Call IDs are branch-qualified. A denial fails that candidate without executing the batch; `allow_always` applies to the session. `bypass` needs no host approval.
- **Publication:** a materialized winner moves the active branch, not the session ID, and records authored `(collapse_base, collapse_merged, collapse_parent)` metadata in SQLite so `_steward/undo`, `!undo`, CLI `steward undo`, and `reap --undo` invert only the candidate's authored delta while preserving concurrent editor saves. Verification of a candidate tree is not proof for a different merged tree. With no publication the original branch and its undo baseline remain active.

## Preemption and host disconnect

Use `_steward/reap` when a cancellation acknowledgement is not enough. It cancels the turn, escalates after `graceMs`, and checks for surviving command writers. The open store bridge stays available. Only `fenced: true` permits recovery and optional writable-mode undo. This fence covers managed local processes only. Reap with undo restores workspace files and probes whether uncommitted physical workspace divergence remains (`uncommittedWorkspaceChanges`); `fullyUndone` is false if external effects or uncommitted physical changes remain. `externalEffects` counts dispatched operations, including the `pendingEffects` subset without a committed result. Closing stdin triggers bounded cancellation and arms a separate 3.5-second kill watchdog. Cancelling a model request shuts down its active HTTP socket; it does not wait for the next SSE frame.

`session/list` opens stored sessions in true read-only mode (`Store(..., read_only=True)`, zero `live.json` or SQLite mutations), allowing safe cross-host inspection of active NFS sessions while writable opens enforce a per-root single-writer lock across independent OS processes.

After server death use `steward reap --session ID --output json` (`steward.reap.v1`). It operates on the root database, not just one open ACP fork. `--force` against a live ACP owner terminates the server process; prefer the RPC to stop just one session. Linux can find `setsid` escapees by inherited environment token; systems without `/proc` can signal recorded groups but cannot certify a known escape.

Model requests to `127.0.0.1`, `localhost` or `::1` carry non-empty `X-Steward-Session`, `X-Steward-Branch`, `X-Steward-Parent-Branch` and `X-Steward-Role` headers. External endpoints do not receive these IDs unless `STEWARD_CAUSAL_HEADERS=1` is explicitly set.
