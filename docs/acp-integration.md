# ACP integration: external outputs and live fold windows

See the [ACP wire contract](acp-contract.md) for transport, session lifecycle and errors. Feature-detect `agentCapabilities._meta.steward.writeDirs` and `.foldTokens` from `initialize` before sending these fields.

Open a session with an existing output directory outside the workspace:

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
