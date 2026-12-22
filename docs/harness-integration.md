# Multi-Harness Integration & Recommended Usage Guide (Claude Code / Codex / DSH / Antigravity)

[中文版](harness-integration.zh.md) · [Back to Docs Index](README.md)

Steward runs both as a standalone terminal coding microkernel and as a **context-isolated execution kernel** inside outer interactive harnesses — **Claude Code (`cc`)**, **OpenAI Codex (`codex`)**, **DeepSeek Harness (`dsh`)**, and **Google Antigravity (`agy`)**. Let your outer agent handle user alignment, UI/browser workflows, and quick single-file edits while offloading context-heavy multi-module refactors, speculative bug racing, and zero-history blind diff reviews to Steward.

---

## 1. One-Minute Onboarding (`steward connect`)

After installing Steward, run a single command to configure compliant model access and wire all detected harnesses on your machine:

```bash
# 1. Interactive wizard (auto-detects model sources + arrow-key multi-select for installed harnesses)
steward connect

# 2. Non-interactive: authorize via OpenAI's official Sign in with ChatGPT and wire all detected harnesses
steward connect --login chatgpt --harness all

# 3. Auto-connect a local Magpie switchboard (127.0.0.1:3425) and wire specific harnesses
steward connect --import-source magpie --harness claude,codex,dsh,antigravity

# 4. Inspect current wiring state and discovered compliant sources (redacts all secrets)
steward connect --output json

# 5. Clean one-command uninstall (removes only Steward-managed entries, preserving all user settings)
steward connect --uninstall --harness all
```

### Native Wire Protocols & Credential Compliance

Steward natively speaks all four major model wire protocols with zero third-party PyPI dependencies and `100% Append-Only` KV-cache prefix preservation:

| Protocol (`--api`) | Native Endpoint | Typical Configuration |
| :--- | :--- | :--- |
| `chat` | `/v1/chat/completions` | `steward config --base-url https://api.deepseek.com/v1 --api-key "$DEEPSEEK_API_KEY"` |
| `responses` | `/v1/responses` | `steward connect --login chatgpt` or `steward config --base-url https://api.openai.com/v1 --api responses` |
| `anthropic` | `/v1/messages` | `steward config --base-url https://api.anthropic.com --api-key "$ANTHROPIC_API_KEY"` (auto-manages `cache_control` marks) |
| `gemini` | `/v1beta/models/{model}:streamGenerateContent` | `steward config --base-url https://generativelanguage.googleapis.com --api-key "$GEMINI_API_KEY"` |

> **Compliance Guardrails**:
> - **OpenAI ChatGPT Subscription**: Uses OpenAI's official **Sign in with ChatGPT (`dynamic_agent_client`)** PKCE flow to issue Steward its own dedicated `client_id` and token pair in `<state_dir>/auth.json` (`0600`). Steward **never reads or rotates `~/.codex/auth.json`**, so your Codex CLI login is never invalidated.
> - **Anthropic & Google Gemini**: Strictly respects vendor Terms of Service — Steward **never scrapes** consumer OAuth tokens from Claude Code (`~/.claude/.credentials.json` / `sk-ant-oat*`) or Gemini / Antigravity, using only standard API keys or user-configured compliant gateways.

---

## 2. Per-Harness Integration Layout & Entry Points

`steward connect` tailors the installation to each host's sandbox, timeout, and plugin architecture:

1. **Google Antigravity (`agy`)**
   - **Installed layout**: Unified native plugin bundle under `~/.gemini/config/plugins/steward/` (`plugin.json`, `mcp_config.json`, `assets/logo.svg`, and a physical copy of `skills/steward/SKILL.md`, automatically deduplicating any legacy loose symlink).
   - **How to invoke**: Enabled out of the box from the next turn (toggleable anytime in **Customizations / Plugins**). Ask naturally in chat (e.g., *"Use Steward to refactor..."* or *"Run a Steward blind review"*).
2. **Claude Code (`cc`)**
   - **Installed layout**: Registers `steward` stdio MCP in `~/.claude.json` (or `$CLAUDE_CONFIG_DIR/.claude.json`) with `"timeout": 2400000` (40 minutes), `~/.claude/skills/steward/SKILL.md`, and 3 explicit slash commands under `~/.claude/commands/`.
   - **How to invoke**: Natural delegation or deterministic slash commands **`/steward`**, **`/steward-race`**, and **`/steward-review`**.
3. **OpenAI Codex (`codex`)**
   - **Installed layout**: Writes `[mcp_servers.steward]` in `${CODEX_HOME:-~/.codex}/config.toml` with `tool_timeout_sec = 2400.0` (**spawned outside Codex's network-disabled command sandbox**, eliminating both network blocks and the default 60s MCP timeout), plus `skills/steward/SKILL.md` and 3 prompts under `prompts/`.
   - **How to invoke**: Natural delegation or **`/prompts:steward`**, **`/prompts:steward-race`**, and **`/prompts:steward-review`**.
4. **DeepSeek Harness (`dsh` / `DS Bot`)**
   - **Installed layout**: Global `${DSH_HOME:-~/.dsh}/skills/steward/SKILL.md` + zero-coupling declarative bundle plugin `dsh-plugin-steward` (installed natively via `dsh plugin add` when `dsh` + `pnpm` are present, or gracefully falling back to a `# steward`-marked `cordis.patch.yml` MCP entry on standalone desktop / air-gapped hosts). `DS Bot` also connects natively over `steward acp`.


---

## 3. Recommended Usage: Optimal Division of Labor

Wiring Steward into an outer harness is most effective when you **keep your outer conversation lean for planning and user interaction while offloading context-heavy repository work to Steward's isolated causal DAG**:

| Task Shape | Best Executor | Why This Saves Tokens & Wall Time |
| :--- | :--- | :--- |
| Clarifying requirements, browser/UI tasks, quick 1–2 file tweaks | **Outer Host Agent directly** | Zero delegation overhead; fastest interactive turnaround |
| **Multi-module features & refactors (5–50+ files)** | **Steward (`steward_run` / `/steward`)** | Runs batched read-only bursts and adaptive parallel worldlines (`split=true`) in an isolated context; returns only a compact verified receipt to the outer chat |
| **Tasks referencing large SDKs, chip/EDA manuals, or vendor docs** | **Steward (`read_dirs` / `packs`)** | Mounts reference trees Off-Bonsai (`0 B` snapshot bloat) and evaporates heavy manual lookups inside diskless `STEWARD_PROBE` branches |
| **Hard / intermittent bugs with a deterministic test** | **Steward (`steward_race` / `/steward-race`)** | Shares one diskless recon pass across 2–4 isolated candidate worktrees and materializes only the first candidate passing `checks` |
| **Pre-commit / pre-PR quality gate** | **Steward (`steward_review` / `/steward-review`)** | Audits uncommitted `git diff` in a fresh, zero-history `read-only` session free of the author agent's confirmation bias |
| **Reverting an experiment while preserving live IDE edits** | **Steward (`steward_manage(action="undo")`)** | Causal 3-tree delta rollback inverts only Steward's hunks without wiping concurrent user saves |

### Five Copy-Paste Prompt Patterns

1. **Multi-module refactor (in AGY / CC / Codex / DSH)**:
   > "Use Steward (`/steward`) to refactor the JSON, CSV, and Markdown exporters under `src/exporter/` to the new `StreamWriter` interface with `split=true`, `review=true`, and check `pytest -q tests/test_exporter.py`."
2. **Manual-heavy SDK / EDA implementation**:
   > "Run Steward with `/opt/vendor/sdk-docs` in `read_dirs` to implement the ring-buffer wrapper in `drivers/dma.py` and pass `pytest -q tests/test_dma.py`."
3. **Speculative bug race (`/steward-race`)**:
   > "Use `steward_race` with 3 candidates to eliminate the intermittent deadlock in `tests/test_pool.py::test_close_race`, gated on `pytest -q tests/test_pool.py -k test_close_race`."
4. **Pre-commit zero-history blind review (`/steward-review`)**:
   > "Run `steward_review` on the current uncommitted `git diff` before we commit, focusing on lock ordering, cleanup paths, and backward compatibility."
5. **Concurrent-save-safe rollback**:
   > "That approach isn't what we want — call `steward_manage` with `action='undo'` to revert Steward's changes while keeping my manual config edits."

### Three Best-Practice Rules

1. **Always pass deterministic `checks`**: Steward locks `COMPLETE` (and `race` winner selection) behind physical exit-0 receipts on the final workspace tree.
2. **Delegate self-contained goals, not micro-steps**: Give Steward the goal, invariants, and acceptance check in one prompt so its isolated session enjoys `97%+` append-only KV-cache reuse from start to finish.
3. **Trust verified receipts without re-reading everything**: Once Steward returns `state: "COMPLETE"` and `verified: true`, consume `files_changed` and the summary directly instead of re-reading dozens of modified files back into your outer agent's context window.
