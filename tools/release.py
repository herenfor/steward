#!/usr/bin/env python3
"""Zero-dependency release preflight and atomic version bumper for Steward."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from steward import acp, auth, cli, config, mcp, paths, tools  # noqa: E402
from tools import build_dist  # noqa: E402

_INTERNAL_ENV = frozenset({"STEWARD_WORKSPACE", "STEWARD_READ_ROOTS_JSON", "STEWARD_WHEEL_PLATFORM",
                           "STEWARD_STATUS", "STEWARD_SPLIT", "STEWARD_PROBE", "STEWARD_TRACE_JSON",
                           "STEWARD_SCRATCH_TOKEN", "STEWARD_SANDBOX_BACKEND"})
_SEMVER = re.compile(r"\d+\.\d+\.\d+")


def _has_token(doc: str, token: str) -> bool:
    escaped = re.escape(token)
    return re.search(rf"(?<![A-Za-z0-9_/-]){escaped}(?![A-Za-z0-9_/-])", doc) is not None


def discover_runtime_env_vars() -> set[str]:
    found: set[str] = set()
    for pattern in ("steward/*.py", "crates/*/src/*.rs"):
        for path in ROOT.glob(pattern):
            text = path.read_text(encoding="utf-8")
            found.update(re.findall(r"\bSTEWARD_[A-Z0-9_]+\b", text))
    return {name for name in found if name not in _INTERNAL_ENV and not name.endswith("_")}


def discover_schemas() -> set[str]:
    schemas: set[str] = set()
    for path in ROOT.glob("steward/*.py"):
        schemas.update(re.findall(r"\bsteward\.[a-z0-9_]+\.v[0-9]+\b", path.read_text(encoding="utf-8")))
    return schemas


def check_all(*, expected_tag: str | None = None, local: bool = False) -> str:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    cargo = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text(encoding="utf-8"))
    init_text = (ROOT / "steward/__init__.py").read_text(encoding="utf-8")
    init_match = re.search(r'^__version__\s*=\s*"([^"]+)"', init_text, re.M)
    assert init_match, "steward/__init__.py missing __version__"
    version = pyproject["project"]["version"]
    if not _SEMVER.fullmatch(version):
        raise SystemExit(f"invalid pyproject version: {version!r}")

    lock_versions = {pkg["name"]: pkg["version"] for pkg in lock.get("package", [])
                     if str(pkg.get("name", "")).startswith("steward-kernel")}
    mismatches = []
    if cargo["workspace"]["package"]["version"] != version:
        mismatches.append(f"Cargo.toml={cargo['workspace']['package']['version']}")
    if init_match.group(1) != version:
        mismatches.append(f"steward/__init__.py={init_match.group(1)}")
    for crate, crate_ver in sorted(lock_versions.items()):
        if crate_ver != version:
            mismatches.append(f"Cargo.lock({crate})={crate_ver}")
    for rel in ("README.md", "README_zh.md", "docs/manual.html"):
        if f"v{version}" not in (ROOT / rel).read_text(encoding="utf-8"):
            mismatches.append(f"{rel} missing v{version}")
    if f'version: "{version}"' not in (ROOT / "llms.txt").read_text(encoding="utf-8"):
        mismatches.append(f'llms.txt missing version: "{version}"')
    tag = expected_tag or (os.environ.get("GITHUB_REF_NAME") if os.environ.get("GITHUB_REF", "").startswith("refs/tags/") else None)
    if tag and tag != f"v{version}":
        mismatches.append(f"tag {tag} != v{version}")
    if mismatches:
        raise SystemExit("version mismatch: " + ", ".join(mismatches))

    # CLI, env, schema, link-closure, and privacy checks (zero third-party deps)
    parser = cli._parser()
    cmds, opts = set(), set()

    def walk(p):
        for act in p._actions:
            if isinstance(act, argparse._SubParsersAction):
                for name, sub in act.choices.items():
                    cmds.add(name)
                    walk(sub)
            else:
                opts.update(act.option_strings)

    walk(parser)
    env_vars = discover_runtime_env_vars()
    schemas = discover_schemas()
    for rel in ("llms.txt", "docs/manual.html"):
        doc = (ROOT / rel).read_text(encoding="utf-8")
        for tok in (*sorted(cmds), *sorted(opts), *sorted(env_vars), *sorted(schemas),
                    *config.EFFORT_ORDER, *paths.VALID_PERMISSIONS, *tools.TOOL_NAMES,
                    *acp._METHODS, mcp.MCP_LIST, mcp.MCP_CALL, auth.AUTH_SCHEMA):
            if not _has_token(doc, tok):
                raise SystemExit(f"{rel} missing reflected token: {tok}")

    skill_text = (ROOT / "skills/steward/SKILL.md").read_text(encoding="utf-8")
    for cmd in sorted(cmds):
        if not _has_token(skill_text, cmd):
            raise SystemExit(f"skills/steward/SKILL.md missing subcommand: {cmd}")

    packaged = set(build_dist.DOCS)
    for rel in build_dist.DOCS:
        path = ROOT / rel
        if not path.is_file():
            raise SystemExit(f"build_dist.DOCS entry missing on disk: {rel}")
        text = path.read_text(encoding="utf-8")
        if re.search(r"(?:/home/|/Users/|[A-Za-z]:\\)", text):
            raise SystemExit(f"local path leaked in packaged doc: {rel}")
    for rel, base in (("README.md", ROOT), ("README_zh.md", ROOT), ("docs/manual.html", ROOT / "docs")):
        text = (ROOT / rel).read_text(encoding="utf-8")
        links = re.findall(r'\]\(([^)#\s]+\.md|llms\.txt|docs/manual\.html)\)', text) + re.findall(
            r'href="([^"#\s]+(?:\.md|llms\.txt))"', text)
        for link in links:
            if link.startswith(("http://", "https://")):
                continue
            resolved = (base / link).resolve().relative_to(ROOT.resolve()).as_posix()
            if resolved not in packaged:
                raise SystemExit(f"{rel} links to {resolved}, which is missing from tools/build_dist.py DOCS")

    if local:
        subprocess.run(["git", "diff", "--check"], cwd=ROOT, check=True)
        pytest_bin = ROOT / ".venv/bin/pytest"
        if pytest_bin.is_file():
            subprocess.run([str(pytest_bin), "-q", "tests/test_docs_sync.py", "tests/test_distribution.py"],
                           cwd=ROOT, check=True)
        steward_bin = Path.home() / ".local/bin/steward"
        if steward_bin.is_file():
            out = subprocess.check_output([str(steward_bin), "doctor", "--output", "json"], cwd=ROOT, text=True)
            doc_report = json.loads(out)
            if doc_report.get("version") != version or not doc_report.get("kernel_bridge", {}).get("version_matches"):
                raise SystemExit(f"local steward doctor version mismatch: {doc_report}")
        src_skill = (ROOT / "skills/steward/SKILL.md").read_bytes()
        for global_dir in (".gemini/config", ".gemini/config/plugins/steward", ".codex", ".claude", ".dsh"):
            candidate = Path.home() / global_dir / "skills/steward/SKILL.md"
            if candidate.exists() and candidate.read_bytes() != src_skill:
                raise SystemExit(f"global skill out of sync: {candidate}")
    return version


def bump_version(new_version: str) -> None:
    if not _SEMVER.fullmatch(new_version):
        raise SystemExit(f"expected X.Y.Z semver, got {new_version!r}")
    old = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    replacements = (
        ("Cargo.toml", f'version = "{old}"', f'version = "{new_version}"'),
        ("pyproject.toml", f'version = "{old}"', f'version = "{new_version}"'),
        ("steward/__init__.py", f'__version__ = "{old}"', f'__version__ = "{new_version}"'),
        ("README.md", f"`v{old}`", f"`v{new_version}`"),
        ("README_zh.md", f"`v{old}`", f"`v{new_version}`"),
        ("docs/manual.html", f"v{old} · 因果微内核手册", f"v{new_version} · 因果微内核手册"),
        ("llms.txt", f'version: "{old}"', f'version: "{new_version}"'),
        ("integrations/dsh-plugin/package.json", f'"version": "{old}"', f'"version": "{new_version}"'),
    )
    for rel, src, dst in replacements:
        path = ROOT / rel
        text = path.read_text(encoding="utf-8")
        if src not in text:
            raise SystemExit(f"could not locate {src!r} in {rel}")
        path.write_text(text.replace(src, dst, 1), encoding="utf-8")
    subprocess.run(["cargo", "build", "--release", "-p", "steward-kernel-bridge"], cwd=ROOT, check=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("bump_to", nargs="?", help="Optional new X.Y.Z version to bump and build")
    ap.add_argument("--check", action="store_true", help="Run zero-drift release and docs verification")
    ap.add_argument("--local", action="store_true", help="Also verify local binary, pytest gates, and global skills")
    ap.add_argument("--tag", help="Verify against an explicit vX.Y.Z tag")
    args = ap.parse_args()
    if args.bump_to:
        bump_version(args.bump_to)
        ver = check_all(expected_tag=args.tag, local=True)
        print(f"bumped and verified Steward v{ver}")
        return 0
    ver = check_all(expected_tag=args.tag, local=args.local)
    print(f"release preflight ok: Steward v{ver}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
