# Steward Domain Pack Contract · v1

> **Progressive, zero-tool-bloat external knowledge & deterministic validator contract.**
> `TOOL_NAMES` remains locked at 6 plain-text tools (`read`, `edit`, `write`, `glob`, `grep`, `bash`), `DEFAULT_SYSTEM_PROMPT` remains byte-unchanged, and external reference directories stay **Off-Bonsai** (never ingested into snapshot trees or blobs).

---

## 1. Three-Tier Orthogonal Extension Spectrum

Steward separates domain knowledge, cross-process tool protocols, and in-process Python customization into three clean layers—never mixing executable JSON tool manifests into declarative packs and never inflating the default 6-tool Byte-0 prefix:

| Tier | Mechanism | When to Use |
| --- | --- | --- |
| **Tier 1 · Static Knowledge + Unix CLI Validators & Pack Tools** | **Domain Pack (`steward.pack.v1`, `--pack` / `--read-dir`)** | Reference manuals, SDK headers, deterministic shell/binary validators (`--check` + `[DOC]` pointers), and optional declarative `tools` surfaced through the existing `mcp_list`/`mcp_call` `@pack:<name>` virtual provider with zero Byte-0 tool-array bloat. |
| **Tier 2 · Cross-Process / Cross-Language Tools** | **Peripheral MCP Server (`steward mcp` / ACP `mcpServers`)** | External `stdio` or Streamable HTTP services accessed through fixed `mcp_list` / `mcp_call` meta-tools with OAuth 2.1, `reap` fencing, and host approval. |
| **Tier 3 · In-process Python tools** | **`RoutedTools` / `route_tools`** | Keep selected `hot` tools visible (optionally with `compact` schemas); discover full schemas on demand. The target's `Effect` governs scheduling, approval and verification. |

### Tier 3: routing by effect

`route_tools(CustomTools, prefix="lab", split_writes=True)` binds the same policy as `RoutedTools(base, prefix="lab", split_writes=True)` for every branch. A nonempty domain catalog adds `lab_help` and `lab_call` by default (`split_writes=False`). Opting in reserves and declares all three names, including `lab_write`, regardless of write access. Frozen declarations pass through unchanged across `STEWARD_PROBE`, `STEWARD_SPLIT` and `recon -> race`.

- Both routes take `tool` and optional `arguments`. Use `lab_write` when `effect.writes` is nonzero **or** `effect.approval is not None`, even for an approval-only operation. `lab_call` rejects either; `check` or `exclusive` alone does not require `lab_write`. In `lab_help`, `[write]` marks tools whose empty-argument `effect(name, {})` writes or requires approval, `[write?]` marks tools whose empty-argument probe raises an exception, and `[read/write]` marks mixed tools that declare a condition via `Tools.write_hint(name)` or `write_hints={name: "..."}` (also surfaced in single-tool JSON `route`/`write_hint` and misroute errors); all tags are advisory, not authorization.
- If you override `resolve_effect`, use a `TaskSpec` in the target's `Invocation` so `lab_call` can await the actual effect before execution. A `CommandSpec` cannot perform this check and is rejected on that route. Both routes preserve `Tools.resolve_call` target identity for ACP approval, write barriers and read invalidation. Probes run only `read`/`glob`/`grep`; external writes remain Trunk-only.
- Routed calls and `bash` budget **8 KiB of UTF-8** including the spill locator and trailing `[exit code: N]`. To suggest a repair, override `Tools.bash_hint(command, output, exit_code)` (default `None`). Outside probes, up to three nonempty suggestions per step appear as separate single-line `role="context"` messages (240 characters per suggestion), never edits to tool results, receipts or logs.

**Choose a lifetime:** run a foreground validator with `bash`, use session-owned `stdio` MCP for a reusable helper, or let an independent supervisor own a persistent service. For the last case, wrap a bounded request in a `TaskSpec` and declare mutations with `Effect(writes=Write.EXTERNAL)`. Backgrounding a shell command does not extend its process group's lifetime.

### Heavy Artifact Hygiene & Hot-Read Caching

- **Lazy materialization:** Avoid eagerly dumping multi-hundred-MB solver outputs, waveforms, or logs into the tracked workspace. Return compact summaries by default and materialize full dumps only on demand.
- **In-memory parse caching:** For repeated read-only queries against large artifacts (reports, netlists, ASTs), key an in-process cache by `(path, mtime_ns, size)` so unchanged files are parsed once instead of on every tool call.
- **Off-Bonsai scratch isolation:** Write bulky intermediates to an excluded directory (`workspace_exclusions`) or a dedicated `--write-dir` outside the tracked repository so Bonsai tree hashing, `materialize`, and `worldline` splits never copy them.
- **Session store placement:** Set `STEWARD_STORE_DIR` to fast local scratch storage (away from quota-limited or networked `$HOME`) so `{sid}.db` snapshots and session spill logs stay fast and isolated from repository trees.

---

## 2. Four-Layer Progressive Domain Pack Architecture

Every layer works independently; a bare directory of Markdown or header files needs zero packaging to gain 90% of the value.

| Layer | Mechanism | Scope & Guarantee |
| --- | --- | --- |
| **Layer 1 · Off-Bonsai Read Roots** | `--read-dir <dir>` / `config.json` `read_dirs` / ACP `readDirs` | Read-only reference space visible uniformly across `workspace-write`, `read-only`, `workspace=None` (diskless), `Worldline Split-Fold`, and `race`. Hard-denies `edit`/`write`/`patch` even in `full-access`. |
| **Layer 2 · Diskless Epistemic Probe-Fold** | `STEWARD_PROBE: ["topic", ...]` (`1 <= K <= max_worldlines`, `depth <= 1`) | Diskless (`workspace=None`) probes reuse Trunk’s `system_prompt` and exact tool definitions. Each probe derives its own `prompt_cache_key` from its `branch_id`. `X-Steward-Parent-Branch` signals parent affinity to local proxies. Only a bounded `role="context"` contract card returns to Trunk. |
| **Layer 3 · Knowledge Tree & Oracle Convention** | `llms.txt` router + outline-friendly `.md` + Unix `--check` validator | Plain UTF-8 files + ordinary executables emitting `[DOC] <canon_path>#L<start>-L<end>` pointers for 1-hop `read(offset, limit)` repair loops. |
| **Layer 4 · `pack.json` Macro** | `--pack <dir>` / `config.json` `packs` / ACP `packs` | Pure declarative macro expanding to Layer 1 mount + safe `<pack>/bin` `PATH` prepend + optional default `--check` + single-paragraph `role="context"` index route. |

**Exact Off-Bonsai boundary:** mounting a 500 MB / 20,000-file reference directory adds **0 bytes** to Bonsai `artifact_trees`, `artifact_blobs`, `workspace_stat_cache`, or `materialize`/`merge_trees` copies. Individual snippets explicitly returned by `read`/`grep` still enter the branch's tool-event log in `{sid}.db` as ordinary transcript records. Tool routing is not an OS read-only mount; `read_roots` maps 1-to-1 onto future `bwrap --ro-bind <canon> <canon>` sandboxes.

---

## 2. Static Knowledge Tree Convention (Layer 3A)

1. **Entry Router (`llms.txt` or `INDEX.md`)**:
   - Place `llms.txt` (preferred) or `INDEX.md` at the mount root (recommended `<= 150` lines).
   - Keep it a pure routing table: `"topic / command / API / error-code prefix -> relative path"`. Do not inline lengthy manuals.
   - Bare `--read-dir` mounts automatically probe root `llms.txt` (then `INDEX.md`) with `O_NOFOLLOW` and advertise the entry path in the mount notice.
2. **Atomic Reference Pages (`reference/*.md`)**:
   - One command, API family, or error-code group per UTF-8 `.md` file (recommended `<= 200` lines).
   - Use canonical `##` headings (`## Syntax`, `## Arguments`, `## Constraints`, `## Diagnostics`, `## Example`) so `read(..., outline=true)` maps exact line numbers without reading full files.
3. **Tree Hygiene (S1 Strict No-Symlink Inside Mount)**:
   - Mount-root aliases (e.g. `~/sdk/current -> /opt/vendor/sdk-2026.1`) are resolved once at open time to canonical path `canon`.
   - Inside `canon`, every directory descent and leaf open uses strict `O_NOFOLLOW` + `fstat(S_ISREG)`. Internal symlinks and `..` escapes are terminally denied across all permission modes (never falling through to permissive host reads).
   - External `glob`/`grep` scans run off the asyncio event loop with pinned `dir_fd`s, skip `.git` and symlinks (do not interpret `.gitignore`), and enforce soft multi-dimensional budgets (`50,000` entries, depth `32`, `10,000` grep files, `64 MiB` scanned, `15s` soft deadline), reporting partial-scan truncation even on zero matches.

---

## 3. Deterministic Oracle Stdio & Diagnostic Pointers (Layer 3B)

Static validators are ordinary executables (shell, Python, compiled binaries) wired through `--check` and SQLite command receipts—no Python plugin class or RPC protocol required.

- **Exit codes**: `0` = valid; non-zero = violation(s) found. Must be non-interactive, deterministic, and fast-failing.
- **Line-anchored `[DOC]` pointers**: On failure, emit compiler-style file/line diagnostics paired with a canonical documentation pointer:
  ```text
  design.dsl:14: error: negative hold uncertainty (-0.2) is invalid on latch arc
  [DOC] /opt/packs/sta-tcl/reference/set_clock_uncertainty.md#L40-L85
  ```
  Derive `<pack_root>` from the script's own canonical location (`dirname "$0"/..`) or `STEWARD_READ_ROOTS_JSON` (exported by Steward as a JSON array of canonical mount paths) so the model can pass the exact path directly into `read(file_path=..., offset=40, limit=46)` in one round trip.
- **Interpreter isolation**: Steward resolves `"$BASH"` from the trusted host environment *before* prepending validated `<pack>/bin` directories via positional `$3`, so a pack can never hijack the shell interpreter itself. Set `STEWARD_BASH_LOGIN=0` in `csh`/LSF clusters to run `bash -c` instead of `bash -lc` and preserve module-loaded `PATH`.

---

## 4. Thin `pack.json` Macro Schema (`steward.pack.v1`, Layer 4)

Place `pack.json` as a regular (non-symlink) UTF-8 file at the pack root. Unknown keys are rejected.

```json
{
  "schema": "steward.pack.v1",
  "name": "sta-tcl",
  "version": "1.0.0",
  "index": "llms.txt",
  "bin": "bin",
  "checks": ["sta-lint"]
}
```

| Field | Required | Contract |
| --- | :---: | --- |
| `schema` | Yes | Exact string `"steward.pack.v1"`. |
| `name` | Yes | `[A-Za-z0-9_.-]{1,64}`. |
| `version` | No | Non-empty string (`<= 64` chars). |
| `index` | No | Symlink-free relative path to a regular UTF-8 index file inside the pack root (defaults to auto-probed `llms.txt` or `INDEX.md`). |
| `bin` | No | Symlink-free relative directory inside the pack root; its canonical path (must contain no `:`, `\r`, `\n`, `\0`) is safely prepended to `PATH` for `bash`. |
| `checks` | No | Array of exact shell verification commands (`1–3999` chars each, deduplicated). |
| `tools` | No | Optional array of declarative pack tools surfaced as virtual MCP server `@pack:<name>` via existing `mcp_list`/`mcp_call` (Byte-0 `TOOL_NAMES` and `MCP_DEFINITIONS` remain unchanged). Each entry specifies `{name, description, exec, readOnly?, timeoutMs?, inputSchema?}`: `name` matches `[A-Za-z0-9_.-]{1,64}` (unique per pack), `description` is non-empty (`<= 1024` chars), `readOnly` defaults to `false`, `timeoutMs` defaults to `120000` (`1..1800000`), `inputSchema` is a JSON Schema object with `type: "object"`, and `exec` is a symlink-free relative POSIX path verified with `O_NOFOLLOW` + `fstat(S_ISREG)` + executable bit (`0o111`) at both load and invocation time. |

**Pack tool execution & authority:** `@pack:<name>` tools execute `[<pack_canon>/<exec>]` directly (never via a shell) in the physical workspace inside a dedicated process group (`start_new_session=True`), receiving validated JSON arguments on `stdin` (plus `STEWARD_PACK_ROOT`, `STEWARD_WORKSPACE`, `STEWARD_TOOL_NAME`, `STEWARD_TOOL_ARGS` when `<= 32 KiB`, and `STEWARD_ARTIFACT_DIR` on writable Trunk turns only; `SENSITIVE_ENV_KEYS` and ambient `STEWARD_ARTIFACT_DIR` are stripped). Timeout or cancellation kills the process group (`SIGKILL`), stdout+stderr are merged under Steward's `8 KiB` lossless spill (`[exit code: N]`, `Error:` prefix on non-zero exit), and execution is Trunk-only (denied in probes, slices, blind review, and `read-only`; `read-only-exec` permits `readOnly: true` tools behind host approval).

**Expansion equivalence:** `--pack <dir>` is strictly a macro expanding to: `read_root += canon` + `path_prepend += canon/<bin>` + default `checks` (lowest precedence) + optional `tool_packs` (`@pack:<name>`) + one static single-paragraph `role="context"` entry route (`Reference mounts (read-only): ...`).

---

## 5. Runtime Mount, Probe-Fold, Trust & Precedence Rules

- **Explicit authorization only**: Steward never auto-discovers `pack.json` or `.steward.json` inside a target repository. Mounts come solely from CLI (`--read-dir`, `--pack`), user-owned `~/.config/steward/config.json` (top-level or `profiles.<name>` `read_dirs` / `packs`), or ACP `session/new` (`_meta.steward.{readDirs, packs}`).
- **Bidirectional overlap & self-bootstrap rule**: A read-only mount may never contain or be contained by the active workspace, `spill_dir`, `protected` paths, or another mount (validated before `Store.create_root` and before `session/fork` materialization). Explicit CLI / ACP `_meta` overlaps fail fast; ambient defaults from `config.json` / `steward acp` startup flags automatically skip any entry overlapping the active workspace so you can `cd <pack_dir>` and edit the pack itself without deadlock.
- **`--check` precedence** runs from an existing non-empty branch verification lock through explicit CLI `--check` or ACP `_steward/contract`, profile `verification_commands`, then mounted pack `checks`. An explicit `[]` clears the contract without re-injecting pack checks. Both `read-only` and `read-only-exec` suppress verification requirements during the turn.
- **Diskless `STEWARD_PROBE` (`depth <= 1`)**: Offered automatically whenever `read_roots` / `packs` are mounted (embedded in the static single-paragraph mount note) or when `--probe` is passed (zero tokens on unmounted tasks; disabled when `--max-worldlines 0`). Works in `read-only` mode as well as writable turns. Children reuse Trunk's committed `tree_id` (zero disk copy, zero live recapture, zero `undo` delta), execute `read`/`glob`/`grep` only, reserve 6 closing steps for Trunk, cap each child at 10 steps (`max_probes = 2`), and keep `probe_declined`/`probes_used` independent of `STEWARD_SPLIT` and `trunk_steps`.

---

## 6. Minimal Complete Domain Pack Layout

```text
sta-tcl/
├── pack.json                  # {"schema":"steward.pack.v1","name":"sta-tcl","index":"llms.txt","bin":"bin","checks":["sta-lint"]}
├── llms.txt                   # <=150-line router: "set_clock_uncertainty | ERR_HOLD_* -> reference/set_clock_uncertainty.md"
├── reference/
│   └── set_clock_uncertainty.md   # ## Syntax / ## Arguments / ## Constraints / ## Diagnostics
└── bin/
    └── sta-lint               # chmod +x; exits 0 or emits "[DOC] <pack_canon>/reference/set_clock_uncertainty.md#L28-L42"
```

```bash
steward run --cwd /path/to/chip-repo --pack /opt/packs/sta-tcl \
  "Update timing constraints in constraints/top.tcl and pass sta-lint"
```

---

## 7. Passive `SKILL.md` Bundles (`steward.skills.v1`) vs. Domain Packs

When a workflow needs progressive knowledge disclosure without granting executable `PATH` binaries or verification commands, package it as a passive **`SKILL.md`** directory instead of a `pack.json` Domain Pack:

- **Strict Privilege Separation**: External `SKILL.md` directories compile to S1 `O_NOFOLLOW` Off-Bonsai `ReadMount`s (`index="SKILL.md"`), whereas workspace-contained skills (`<cwd>/.steward/skills/*`, `<cwd>/.agents/skills/*`) use workspace-relative paths without creating overlapping mounts. Neither form **ever** modifies `PATH`, `checks`, or Byte-0 `tools=[...]`.
- **Bounded Frontmatter & Latest-Value Tail Catalog**: Steward reads at most `16 KiB` of `SKILL.md` to parse scalar or folded multiline `name` and `description` frontmatter, advertising a single-line entry in `Available skills (read SKILL.md on demand): ...` (emitting `none` as a latest-value tombstone when all previously active skills are unplugged via ACP `_steward/reconfigure`).
- **Inventory & Semantic A Selection**: Manage registrations via `steward skill list [--cwd <dir>] [--discover-external] [--output json]` (`steward.skills.v1`), `steward skill add [<name>] <dir> [--disabled]`, `remove`, `enable`, and `disable`. `--discover-external` inventories `~/.claude/skills`, `~/.codex/skills`, and `~/.gemini/config/skills` read-only without auto-enabling them; explicit `--skill <name_or_dir>` (or ACP `skills: [...]`) activates a named or path-targeted skill even if its global registry `enabled` flag is `false` (`--no-skills` / `noSkills: true` disables all skills).
