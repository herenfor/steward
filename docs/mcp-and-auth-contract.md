# Steward MCP Client & OAuth 2.1 Contract · Phase 21

Steward's peripheral protocol and credential ring (`steward/mcp.py`, `steward/auth.py`) implements a zero-dependency Python stdlib **MCP Client bus** (`stdio` and Streamable HTTP) and an **open OAuth 2.1 credential vault** (`<state_dir>/auth.json`). Steward does not serve an inbound MCP server; external callers invoke Steward via the CLI or `steward acp`.

`TOOL_NAMES` stays fixed at 6 deterministic tools, and no remote MCP tool catalog is ever expanded into Byte-0 `tools=[...]`.

## 1. Transports & Process Fencing (MCP `2025-06-18` / `2025-03-26`)

**Who owns the process?** Steward cleans up the process group when a foreground `bash` command ends. Use session-owned `stdio` MCP to reuse a helper across calls. For a service that must outlive the session, supervise it independently and connect over Streamable HTTP, or have a Python `TaskSpec` make a bounded request with `Write.EXTERNAL` for mutations. Closing the client neither stops that service nor reverses its effects.

Clients negotiate `protocolVersion: "2025-06-18"` (accepting `"2025-06-18"`, `"2025-03-26"`, and `"2024-11-05"`) via standard `initialize` followed by `notifications/initialized`.

| Transport | Wire & Lifecycle Contract |
| --- | --- |
| `stdio` | Spawns in an isolated process group (`start_new_session=True`, `close_fds=True`) so internal descriptors such as `storage.lock` never leak. Strips `SENSITIVE_ENV_KEYS` from the inherited environment and applies only explicit server `env` plus a unique session-scoped `AGENT_RUNTIME_TOKEN`. Drains `stderr` into a bounded buffer on a daemon thread, uses non-blocking `stdin`/`stdout` `select` deadlines, and lazily restarts after crash or reap. |
| `stdio` fencing | Every spawned server registers immediately in `sessions/<root>.live.json` (`reap.register_process_group`). Clean teardown closes `stdin`, escalates `SIGTERM` → `SIGKILL` on the process group, sweeps descendants (including Linux `setsid` escapees), and unregisters (marking `escaped: true` on incomplete fencing). Session close, cancellation, `_steward/reap`, the ACP `stdin`-EOF watchdog, and out-of-band `steward reap` all fence `stdio` MCP children. |
| `http` (Streamable HTTP) | Single-endpoint `POST` sending `Content-Type: application/json`, `Accept: application/json, text/event-stream`, `MCP-Protocol-Version`, optional `Mcp-Session-Id`, static headers, and OAuth `Bearer` tokens (via unredirected headers). Reuses the stdlib keep-alive connection pool, proxy/`NO_PROXY` routing, loopback proxy bypass, and immediate socket abort on cancel. Accepts `application/json`, `text/event-stream` SSE replies, and `202 Accepted` for notifications; re-initializes once on `404` session expiry for replayable operations, but never retries a `tools/call` on disconnect or session expiry; sends best-effort `DELETE` on close; refuses unvalidated HTTP redirects. |

## 2. Fixed Meta-Tool Gateway & Byte-0 Cache Invariance

- **Zero catalog expansion:** Enabling 1 or 20 MCP servers never injects remote `tools/list` schemas into top-level model `tools=[...]`. `split_writes=True` applies only to in-process `RoutedTools`; MCP reads and writes both use `mcp_call`.
- **Idle path:** CLI run/race omit MCP with no selected servers. ACP keeps the pair even at zero servers unless started with `--no-mcp`. An empty unfiltered list returns `No MCP servers attached.`
- **Byte-constant dual meta-tools:** A bus appends exactly two static tool definitions:
  - `mcp_list(server?, query?, tool?, kind?)` — lists enabled servers, searches paginated `tools/list` or `resources/list` entries, or returns the full JSON schema for a named `tool`.
  - `mcp_call(server, tool?, arguments?, uri?)` — invokes one remote tool (`tools/call`) or reads one resource (`resources/read`); requires exactly one of `tool` or `uri`.
- **Byte-0 preservation:** Only a brand-new session appends the static 2-line `MCP_NOTE` to its initial `system_prompt`. Continuing (`-c`), loading (`session/load`), resuming (`session/resume`), or forking (`session/fork`) never rewrites historical prefixes; if `MCP_NOTE` is absent from `system_prompt` and visible `context` messages, Steward prepends `[context(MCP_NOTE), user(prompt)]` inside one single node. `:handoff`, `write-split`, and `STEWARD_PROBE` requests serialize byte-identical top-level `tools` to Trunk.

ACP `_steward/reconfigure` replaces `mcpServers` at Trunk safe points. `steward_capabilities_update` announces the epoch; only sorted names enter the tail catalog. Identical validated specifications retain clients, tool caches and grants. Removed or replaced clients retire and lose their approvals. Status never spawns clients. HTTP requests recheck the `auth.json` generation and resolved Authorization; a change invalidates the negotiated session before dispatch. A `401` allows one authenticated retry, rechecking a previously empty vault for a concurrent login. Static Authorization takes precedence.

Skills are not servers: `steward skill list --discover-external --output json` (`steward.skills.v1`) inventories passive bundles; `steward skill add [NAME] DIR`, `remove`, `enable`, `disable` manage registrations. Select with `--skill` or suppress with `--no-skills`. Neither skills nor Desk escalation grant MCP approval. Separately negotiated `ask_host` uses reverse `_steward/ask_host`; Desk may queue a server and reply `retry`. Optional `steward_milestone` (`steward.milestone.v1`) reports wait and resolution without answers. See [ACP contract](acp-contract.md).

## 3. Permission & Execution-Domain Isolation

| Execution Domain | MCP Policy |
| --- | --- |
| Writable Trunk (`workspace-write` / `full-access`) | `mcp_list` and `mcp_call` (tools & resources) are available. In ACP `accept-edits`, non-read-only `mcp_call` tool invocations request host approval via `session/request_permission` (`kind: "fetch"`, `_meta: {"mcpServer": server}`); `allow_always` is keyed by `(mcp, server/tool, scope)` and clears on mode switch, fork, rebind or close. Scope defaults to `server/tool`. `_meta["steward/approval"]` or `_meta.steward.approval` can set `title` and `scope`; `scope: null` requires a fresh decision with no `allow_always` option. |
| `read-only` mode | Permits `mcp_list`, `mcp_call(..., uri=...)` resource reads, and `mcp_call(..., tool=...)` **only** when the server advertises `annotations.readOnlyHint == true`. All other tool calls fail closed. |
| `write-split` child worldline | Keeps Trunk's identical wire tool schema for Byte-0 KV-cache hit while rejecting non-read-only `mcp_call` tool invocations as trunk-only so parallel slices never issue concurrent external side effects. |
| `STEWARD_PROBE` diskless probe | Keeps Trunk's identical wire tool schema while denying both `mcp_list` and `mcp_call` before dispatch or host approval. |
| `steward race` candidates / recon | CLI and ACP candidates may list, read resources and call `readOnlyHint: true` tools. Shared recon can only execute `read`, `glob` and `grep`. |
| `blind_review` (`--review` / `steward review` / `_steward/review`) | Pure zero-history snapshot audit; never attaches external MCP servers. |
| ACP `dsbot` bridge | `dsbot` HTTP entries continue using the dedicated `_meta.steward.hostBridge` (`dsbot_list_tools`, `dsbot_call_tool`) alongside generic `http` / `stdio` `mcpServers`. `dsbot_call_tool` is always an external write. |

In ACP, `mcp_list` and `mcp_call` emit `tool_call` notifications with `kind: "fetch"` and `_meta: {"mcpServer": "<server>"}` (`"*"` for unfiltered `mcp_list`).

## 4. Open OAuth 2.1 Flow & Transport Security

Steward implements the official MCP Authorization Specification (OAuth 2.1) with zero vendor-specific login hacks:

| Stage | Standard & Behavior |
| --- | --- |
| Challenge & Resource Discovery | Parses `401 Unauthorized` `WWW-Authenticate` `Bearer` parameters (`resource_metadata`, `scope`) and fetches **RFC 9728** Protected Resource Metadata (path-aware `/.well-known/oauth-protected-resource<path>` then root), verifying `resource` consistency. |
| Authorization Server Discovery | Fetches **RFC 8414** / OIDC Discovery metadata (`/.well-known/oauth-authorization-server`, `/.well-known/openid-configuration`), strictly verifies `metadata["issuer"] == issuer`, and requires PKCE `S256` when `code_challenge_methods_supported` is advertised. |
| Client Identity | Uses explicit `client_id` (including HTTPS Client ID Metadata Document URLs) → cached registered client → **RFC 7591** Dynamic Client Registration (`registration_endpoint`). |
| Interactive PKCE & Headless Fallback | Uses **OAuth 2.1 Authorization Code + PKCE (`S256`)**, high-entropy `state` (`hmac.compare_digest` check), and **RFC 8707 `resource`** bound to the canonical resource URI. Listens on ephemeral `127.0.0.1:0` and attempts browser launch; `--no-browser` or SSH/WSL2/non-GUI environments print the URL and accept a pasted callback URL or authorization code. Supports **RFC 8628 Device Authorization Grant** (`--device` or device-only server metadata, handling `authorization_pending` and `slow_down`). |
| Single-Flight Renewal & Revocation | Near expiry or on HTTP `401`, refreshes under `auth.lock` using double-checked locking so concurrent sessions refresh once and preserve rotating `refresh_token` values. `logout` sends best-effort **RFC 7009** revocation before clearing the local slot. Unauthenticated `401` responses surface `steward mcp login <name>`. |
| Transport & Anti-SSRF Baseline | Enforces `https://` for all non-loopback OAuth/MCP URLs (`http://` permitted strictly on `127.0.0.1`, `localhost`, `::1`); rejects URL userinfo, fragments, and unvalidated HTTP redirects; rejects loopback, private (RFC 1918 / ULA), link-local, reserved, and multicast literal or DNS-resolved targets when discovered from non-loopback origins. |

## 5. Credential Vault (`<state_dir>/auth.json`) & Static Isolation

- **Static declarations (`~/.config/steward/config.json`)**: Stores only declarative `mcp_servers` metadata and optional `profiles.<name>.oauth` metadata (`issuer`, `client_id`, `scopes`, `resource`, endpoint overrides, `credential_key`). Steward rejects `access_token`, `refresh_token`, and `id_token` keys in `config.json` and never writes dynamic tokens there.
- **Dynamic vault (`<state_dir>/auth.json`, schema `steward.auth.v1`)**:
  - Stays in the durable identity state directory (`~/.local/state/steward/` or `XDG_STATE_HOME/steward/`, or `STEWARD_HOME/state/`) even when `STEWARD_STORE_DIR` redirects active SQLite sessions, CAS blobs, and spill logs to node-local storage—so OAuth logins roam cleanly across shared-`$HOME` cluster nodes without ever mixing dynamic tokens into `~/.config`.
  - Enforces regular files (`O_NOFOLLOW`) and mode `0600`, serialized via an independent `<state_dir>/auth.lock` (`fcntl.flock(LOCK_EX)`) and atomic staging inside `<state_dir>/auth.tmp` (`0700`).
  - `auth.json`, `auth.lock`, and `auth.tmp` are listed in `config.sensitive_paths()`, blocking `read`, `edit`, `write`, `glob`, `grep`, read-only mounts, and Bonsai snapshots from touching them (note: arbitrary same-user `bash` commands remain subject to OS user permissions; use an outer OS sandbox for shell isolation).
  - Vault keys are namespaced (`mcp:<name>`, `profile:<name>`, or explicit `credential_key`) and resource-bound: a token stored for one canonical resource URI is never sent to a different resource.
  - Diagnostics (`steward mcp list`, `steward config --show`, `steward doctor`) report only sanitized status (`authenticated` | `expired` | `none`) and header/env key names—never plaintext tokens or secret header/env values.

## 6. Model Gateway Open OAuth 2.1 Slot (`profiles.<name>.oauth`)

- A profile in `config.json` may declare an `"oauth"` object for any standards-compliant open OAuth 2.1 / OIDC / Device Code model gateway (self-hosted or enterprise).
- **Static precedence:** CLI `--api-key`, `STEWARD_API_KEY`, `profile.api_key`, and `OPENAI_API_KEY` always take priority and remain 100% backward-compatible.
- **Runtime injection:** When no static `api_key` resolves and `profile.oauth` is configured, both CLI and ACP `OpenAIStreamClient` instances resolve a resource-bound Bearer token from `<state_dir>/auth.json` and transparently single-flight refresh + retry once on `HTTP 401` (with redirects disabled on OAuth model calls and Bearer tokens redacted from error text).
- **Explicit scope boundary:** Steward supports only open standards (OAuth 2.1 / OIDC / RFC 8628). It intentionally excludes private commercial subscription OAuth client IDs or proprietary vendor login flows.

## 7. CLI Reference (`steward mcp` & Run Controls)

| Command | Options & Contract |
| --- | --- |
| `steward mcp add NAME` | HTTP: `--url URL [--header "K: V"...] [--client-id ID] [--scope SCOPE...] [--issuer URL] [--disabled]`. Stdio: `[--env K=V...] [--disabled] -- COMMAND [ARGS...]`. Rejects combining HTTP and stdio flags with exit `2`. |
| `steward mcp remove NAME` | Deletes `NAME` from `config.json` and removes its local `mcp:NAME` vault entry. |
| `steward mcp enable / disable NAME` | Toggles default enablement in `config.json` without touching stored credentials. |
| `steward mcp list` | `[--output text|json]` (`steward.mcp.v1`): lists `name`, `transport`, `enabled`, `target`, `auth_status`, `header_names`, `env_keys` with zero secret values. |
| `steward mcp login NAME` | `[--no-browser] [--device] [--client-id ID] [--scope SCOPE...]`: runs OAuth 2.1 discovery + PKCE/device login and saves to `auth.json`. |
| `steward mcp logout NAME` | Best-effort RFC 7009 revocation and local vault removal. |
| `steward run` / `steward race` | `--mcp NAME` (repeatable) mounts only the named configured server(s); `--no-mcp` disables all configured MCP servers. Combining `--mcp` and `--no-mcp` exits `2`. |
