"""Drift-lock introspection tests for llms.txt, docs/manual.html, and README.md."""
from __future__ import annotations

import argparse
import re
import tomllib
from html.parser import HTMLParser
from pathlib import Path

import pytest

import steward
from steward import __version__, acp, auth, cli, config, mcp, paths, tools
from tools import build_dist, release

ROOT = Path(__file__).resolve().parent.parent
LLMS_TXT = ROOT / "llms.txt"
MANUAL_HTML = ROOT / "docs" / "manual.html"
DOMAIN_PACK_CONTRACT = ROOT / "docs" / "domain-pack-contract.md"
ACP_CONTRACT = ROOT / "docs" / "acp-contract.md"
MCP_AUTH_CONTRACT = ROOT / "docs" / "mcp-and-auth-contract.md"
README_MD = ROOT / "README.md"
README_ZH_MD = ROOT / "README_zh.md"
SKILL_MD = ROOT / "skills" / "steward" / "SKILL.md"

_STANDARD_ACP_METHODS = (
    "initialize",
    "session/new",
    "session/load",
    "session/resume",
    "session/fork",
    "session/list",
    "session/prompt",
    "session/cancel",
    "session/close",
    "session/set_config_option",
    "session/set_mode",
    "session/set_model",
    "_session/steering",
)

_REPL_COMMANDS = (
    "/review",
    "/diff",
    "/status",
    "/undo",
    "/effort",
    "/model",
    "/permissions",
    "/new",
    "/help",
    "/exit",
)


def _cli_surface() -> tuple[set[str], set[str]]:
    parser = cli._parser()
    subcommands: set[str] = set()
    options: set[str] = set()

    def collect(p: argparse.ArgumentParser) -> None:
        for action in p._actions:
            if isinstance(action, argparse._SubParsersAction):
                for name, sub in action.choices.items():
                    subcommands.add(name)
                    collect(sub)
            else:
                options.update(action.option_strings)

    collect(parser)
    return subcommands, options


def _has_token(doc: str, token: str) -> bool:
    escaped = re.escape(token)
    return re.search(rf"(?<![A-Za-z0-9_/-]){escaped}(?![A-Za-z0-9_/-])", doc) is not None


@pytest.mark.parametrize("doc_path", [LLMS_TXT, MANUAL_HTML], ids=["llms.txt", "docs/manual.html"])
def test_cli_surface_synced_with_docs(doc_path: Path):
    text = doc_path.read_text(encoding="utf-8")
    subcommands, options = _cli_surface()

    missing_cmds = sorted(cmd for cmd in subcommands if not _has_token(text, cmd))
    missing_opts = sorted(opt for opt in options if not _has_token(text, opt))
    assert not missing_cmds, f"{doc_path.name} missing CLI subcommands: {missing_cmds}"
    assert not missing_opts, f"{doc_path.name} missing CLI flags: {missing_opts}"


@pytest.mark.parametrize("doc_path", [LLMS_TXT, MANUAL_HTML], ids=["llms.txt", "docs/manual.html"])
def test_kernel_constants_and_acp_methods_synced_with_docs(doc_path: Path):
    text = doc_path.read_text(encoding="utf-8")
    required_tokens = (
        *config.EFFORT_ORDER,
        *paths.VALID_PERMISSIONS,
        *tools.TOOL_NAMES,
        *acp._METHODS,
        *_STANDARD_ACP_METHODS,
        acp._DSBOT_LIST,
        acp._DSBOT_CALL,
        mcp.MCP_LIST,
        mcp.MCP_CALL,
        mcp.MCP_SCHEMA,
        auth.AUTH_SCHEMA,
        "auth.json",
        *_REPL_COMMANDS,
        "reasoningEfforts",
        "STEWARD_SPLIT:",
        "STEWARD_PROBE:",
        "merge_trees",
        "pack.json",
        "steward.pack.v1",
        "readMounts",
    )
    missing = [tok for tok in required_tokens if not _has_token(text, tok)]
    assert not missing, f"{doc_path.name} missing contract tokens: {missing}"


def test_manual_html_is_offline_and_well_formed():
    html = MANUAL_HTML.read_text(encoding="utf-8")
    assert html.lstrip().startswith("<!DOCTYPE html>")

    external_refs: list[str] = []
    tags_seen: set[str] = set()

    class AuditParser(HTMLParser):
        def handle_starttag(self, tag, attrs):
            tags_seen.add(tag)
            for key, value in attrs:
                if key in ("src", "href", "poster", "data") and value and re.match(r"^(?:https?:)?//", value.strip(), re.I):
                    external_refs.append(f"<{tag} {key}={value!r}>")

    AuditParser().feed(html)
    assert {"html", "head", "style", "body", "script", "svg"} <= tags_seen
    assert not external_refs, f"docs/manual.html must be 100% offline, found: {external_refs}"
    assert not re.search(r"@import\s|url\(\s*['\"]?https?:", html, re.I)


def test_version_sources_match():
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text())
    assert pyproject["project"]["version"] == __version__ == acp.VERSION
    assert cargo["workspace"]["package"]["version"] == __version__
    for doc in (README_MD, README_ZH_MD, MANUAL_HTML):
        assert f"v{__version__}" in doc.read_text(encoding="utf-8")
    assert f'version: "{__version__}"' in LLMS_TXT.read_text(encoding="utf-8")


@pytest.mark.parametrize('path', [LLMS_TXT, MANUAL_HTML, ACP_CONTRACT, README_MD, README_ZH_MD, SKILL_MD])
def test_preemption_contract(path):
    text = path.read_text(encoding='utf-8')
    for token in ('steward.reap.v1', '_steward/reap', 'X-Steward-Session', 'STEWARD_CAUSAL_HEADERS=1'):
        assert _has_token(text, token), f'{path.name} missing {token}'


@pytest.mark.parametrize('path', [LLMS_TXT, MANUAL_HTML, ACP_CONTRACT, MCP_AUTH_CONTRACT, SKILL_MD])
def test_mcp_and_auth_contract_tokens(path):
    text = path.read_text(encoding='utf-8')
    for token in (mcp.MCP_LIST, mcp.MCP_CALL, mcp.MCP_SCHEMA, auth.AUTH_SCHEMA, 'auth.json'):
        if path is ACP_CONTRACT and token in (mcp.MCP_SCHEMA, auth.AUTH_SCHEMA, 'auth.json'):
            continue
        assert _has_token(text, token), f'{path.name} missing {token}'


@pytest.mark.parametrize('path', [LLMS_TXT, MANUAL_HTML, ACP_CONTRACT, MCP_AUTH_CONTRACT, README_MD, README_ZH_MD, SKILL_MD])
def test_skill_and_desk_contract_tokens(path):
    text = path.read_text(encoding='utf-8')
    for token in ('skill', '--skill', '--no-skills', '--discover-external', 'steward.skills.v1',
                  '_steward/reconfigure', 'steward_capabilities_update', 'ask_host', '_steward/ask_host',
                  'steward_milestone', 'steward.milestone.v1'):
        assert _has_token(text, token), f'{path.name} missing {token}'


def test_docs_privacy_and_readme_navigation():
    for path in (LLMS_TXT, MANUAL_HTML, DOMAIN_PACK_CONTRACT, ACP_CONTRACT, MCP_AUTH_CONTRACT,
                 README_MD, README_ZH_MD, SKILL_MD):
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"(?:/home/|/Users/|[A-Za-z]:\\)", text), f"local path leaked in {path.name}"

    readme_en = README_MD.read_text(encoding="utf-8")
    readme_zh = README_ZH_MD.read_text(encoding="utf-8")
    assert "README_zh.md" in readme_en, "README.md missing link to README_zh.md"
    assert "README.md" in readme_zh, "README_zh.md missing link to README.md"
    for name, text in (("README.md", readme_en), ("README_zh.md", readme_zh)):
        for link in ("docs/manual.html", "llms.txt", "docs/acp-contract.md",
                     "docs/mcp-and-auth-contract.md", "docs/domain-pack-contract.md", "docs/engineering-notes.md"):
            assert link in text, f"{name} missing link to {link}"


def test_skill_md_synced_with_cli_and_capabilities():
    text = SKILL_MD.read_text(encoding="utf-8")
    subcommands, _ = _cli_surface()
    missing_cmds = sorted(cmd for cmd in subcommands if not _has_token(text, cmd))
    assert not missing_cmds, f"SKILL.md missing CLI subcommands: {missing_cmds}"

    required_tokens = (
        *config.EFFORT_ORDER,
        *paths.VALID_PERMISSIONS,
        "--cwd",
        "--output",
        "--check",
        "--review",
        "--permissions",
        "--split",
        "--max-worldlines",
        "--read-dir",
        "--pack",
        "--probe",
        "--recon",
        "--no-share-deps",
        "--new-turn",
        "--model",
        "--profile",
        "--effort",
        "--force",
        "--undo",
        "--mcp",
        "--no-mcp",
        "merge_trees",
        "STEWARD_PROBE",
        "STEWARD_BASH_LOGIN=0",
    )
    missing = [tok for tok in required_tokens if not _has_token(text, tok)]
    assert not missing, f"SKILL.md missing capability tokens: {missing}"



@pytest.mark.parametrize("doc_path", [LLMS_TXT, MANUAL_HTML], ids=["llms.txt", "docs/manual.html"])
def test_runtime_env_vars_and_schemas_synced_with_docs(doc_path: Path):
    text = doc_path.read_text(encoding="utf-8")
    missing_env = sorted(var for var in release.discover_runtime_env_vars() if not _has_token(text, var))
    missing_schemas = sorted(schema for schema in release.discover_schemas() if not _has_token(text, schema))
    assert not missing_env, f"{doc_path.name} missing STEWARD_* env vars: {missing_env}"
    assert not missing_schemas, f"{doc_path.name} missing JSON schemas: {missing_schemas}"


def test_public_extension_exports_and_packaged_doc_closure():
    llms = LLMS_TXT.read_text(encoding="utf-8")
    for symbol in ("Tools", "Invocation", "Write", "ApprovalRequest", "Effect", "CausalState", "ExecutionPolicy"):
        assert symbol in steward.__all__
        assert _has_token(llms, symbol), f"llms.txt missing public export {symbol}"

    packaged = set(build_dist.DOCS)
    for rel in build_dist.DOCS:
        assert (ROOT / rel).is_file(), f"missing packaged doc {rel}"
    for rel, base in (("README.md", ROOT), ("README_zh.md", ROOT), ("docs/manual.html", ROOT / "docs")):
        text = (ROOT / rel).read_text(encoding="utf-8")
        links = re.findall(r"\]\(([^)#\s]+\.md|llms\.txt|docs/manual\.html)\)", text) + re.findall(
            r'href="([^"#\s]+(?:\.md|llms\.txt))"', text)
        for link in links:
            if link.startswith(("http://", "https://")):
                continue
            resolved = (base / link).resolve().relative_to(ROOT.resolve()).as_posix()
            assert resolved in packaged, f"{rel} links to {resolved}, missing from tools/build_dist.py DOCS"
