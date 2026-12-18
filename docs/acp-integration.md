# ACP integration

See the [ACP wire contract](acp-contract.md) for transport, session lifecycle and errors. Check the feature flags in `initialize` under `agentCapabilities._meta.steward` before using an extension.

## Inspecting changes

Poll `_steward/status` or its alias `_session/status` with `sessionId` to get the sorted `filesChanged` list and `blastRadius`. The comparison uses the saved baseline unless you pass `baseTree`. For more than 32 changed files, polling shows the first 24 paths and the remaining count without generating patches. Smaller changes include line counts when the bounded patches are complete.

Set `includeDiff` to `true` to inspect the committed snapshots. This request limits the response to 8192 UTF-8 bytes of patch text for two paths.

```json
{"jsonrpc":"2.0","id":5,"method":"_steward/status","params":{"sessionId":"<id>","includeDiff":true,"maxDiffBytes":8192,"diffPaths":["src/main.py","tests/test_main.py"]}}
```

`maxDiffBytes` must be a positive integer. It also caps each patch at the smaller of that value and 262144 bytes. Large files may get an omission notice. `diffPaths` accepts workspace-relative strings in display order and skips unchanged paths. An empty list selects all changes. Filtering leaves `filesChanged` complete. `diffTruncated` is true when a byte limit or large-file omission shortened the requested diff. Selecting paths alone does not count as truncation.

For an exact full patch, send `includeDiff: true` and omit both options. The server reads the captured trees on a separate read-only connection and returns `diffTruncated: false`. Without `includeDiff`, the response omits `diff` and reports `diffTruncated: false`.

## Read-only diagnostics

Use `read-only` for snapshot inspection with `read`, `glob` and `grep`. When `readOnlyExec` is `true`, an idle session can switch to **Read only (gated shell)** with `session/set_mode`.

```json
{"jsonrpc":"2.0","id":4,"method":"session/set_mode","params":{"sessionId":"<id>","modeId":"read-only-exec"}}
```

`read_only_exec` and `readOnlyExec` are aliases. The server reports `read-only-exec` as the canonical mode. Each `bash` call triggers a separate `session/request_permission`, even for repeated commands in the same batch. Show the full `toolCall.rawInput.command` and return `allow_once` or `reject_once`. The server never offers or accepts `allow_always` for these calls.

Approved commands run in the physical `cwd` with the host user's privileges. A command can modify files or access paths outside the workspace. Approve only trusted diagnostics and use an OS sandbox when isolation is required. With `--permissions read-only-exec`, the CLI prompts for each command and denies execution without an interactive terminal.

Both modes confine file tools to the workspace, authorized mounts and published session logs. They disable `edit`, `write`, verification requirements, writable splits, race and undo in ACP. Inspection preserves the last writable turn's baseline. Switch back to `read-only` to disable shell access. Diskless probes always run with only `read`, `glob` and `grep`.

## External outputs and live fold windows

Check `writeDirs` and `foldTokens` before opening a session with an existing output directory outside the workspace.

```json
{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/work/project","_meta":{"steward":{"writeDirs":["/work/exports"],"foldTokens":"512k"}}}}
```

`writeDirs` adds to server `--write-dir` flags and top-level/profile `write_dirs` in `config.json`. Writable mounts must not overlap the workspace, read-only mounts (including packs and skills), spill or published logs, Steward state, sensitive home directories or system trees. File tools refuse symlinks inside a mount. Reads and searches work in read-only sessions and diskless probes; only a writable trunk can edit or write. In `accept-edits`, the explicit grant suffices for file tools without another prompt. This is a file-tool grant, not an OS sandbox for shell commands.

`session/resume` and `session/load` accept the same metadata. Re-authorize session-specific grants when reopening; they are not restored from the transcript. `session/fork` inherits the open parent's active capability epoch unless a field is explicitly supplied, and validates grants against the destination workspace.

```json
{"jsonrpc":"2.0","id":3,"method":"_steward/reconfigure","params":{"sessionId":"<id>","writeDirs":[],"foldTokens":"1m"}}
```

Omission preserves the current desired setting; `writeDirs: []` removes only session-specific writable mounts. `foldTokens` accepts integer or shorthand values of at least 8000 tokens; `0`, `null`, `""` and `"none"` reset it to the ambient profile/CLI value. A successful change is applied immediately when idle or queued until a trunk safe point, without changing the system prompt or wire tool definitions. Use `steward_capabilities_update` for promotion and `usage_update.size` for the refreshed gauge. `_steward/status.capabilities` exposes `writeDirs`, the resolved `foldTokens` (nullable), and `effectiveFoldTokens` (250000 if unset).

`_steward/status.externalFilesChanged` lists sorted, unique absolute paths from successful external file-tool effects on the branch. Keep these separate from `filesChanged`: they are not stored in Bonsai trees or reverted by workspace undo. CLI JSON status and `steward.result.v1` use `external_files_changed`.
