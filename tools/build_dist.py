"""Zero-dependency PEP 517 backend and portable release packager."""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import io
import os
import platform
import re
import shutil
import stat
import subprocess
import sysconfig
import tarfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
DIST = f"steward-{PROJECT['version']}"
BRIDGE = "steward-kernel-bridge"
INSTALLER = ROOT / "tools/install.sh"
DOCS = (
    "LICENSE", "NOTICE", "README.md", "README_zh.md", "llms.txt", "docs/README.md", "docs/manual.html",
    "docs/harness-integration.md", "docs/harness-integration.zh.md",
    "docs/acp-contract.md", "docs/acp-integration.md", "docs/mcp-and-auth-contract.md", "docs/domain-pack-contract.md",
    "docs/rust-kernel-contract.md", "docs/engineering-notes.md",
    "docs/benchmarks/README.md",
    "docs/benchmarks/multimodal-3d-and-simlog-study.md",
    "docs/benchmarks/multimodal-3d-and-simlog-study.zh.md",
    "docs/benchmarks/overlayfs-and-logstream-study.md",
    "docs/benchmarks/overlayfs-and-logstream-study.zh.md",
    "docs/benchmarks/tool-output-and-harness-study.md",
    "docs/benchmarks/tool-output-and-harness-study.zh.md",
    "docs/benchmarks/empirical-study-v2.8.md",
    "docs/benchmarks/empirical-study-v2.8.zh.md",
    "docs/benchmarks/benchmark-cross-harness-3051c4d.md",
    "docs/benchmarks/benchmarks.md",
    "docs/assets/empirical-study-v2.8/chart-0-architecture.svg",
    "docs/assets/empirical-study-v2.8/chart-1-harness-stratified.svg",
    "docs/assets/empirical-study-v2.8/chart-2-folds-and-channels.svg",
    "docs/assets/empirical-study-v2.8/chart-3-rust-scaling.svg",
    "docs/assets/empirical-study-v2.8/chart-4-ab-split.svg",
    "docs/assets/tool-output-study/chart-1-cross-harness-outputs.svg",
    "docs/assets/tool-output-study/chart-2-spill-and-l2-wire.svg",
    "docs/runtime.md", "skills/steward/SKILL.md",
    "integrations/dsh-plugin/package.json",
    "integrations/dsh-plugin/cordis.patch.yml",
    "integrations/dsh-plugin/README.md",
)
LAUNCHER = b'''#!/usr/bin/env python3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "libexec" / "steward"))
from steward.cli import main

raise SystemExit(main())
'''


def get_requires_for_build_wheel(config_settings=None):
    return []


def get_requires_for_build_sdist(config_settings=None):
    return []


def _runtime_files():
    return sorted((*ROOT.glob("steward/*.py"), *ROOT.glob("agent_runtime/*.py"),
                   ROOT / "agent_runtime/schema.sql"))


def _bridge(path=None, *, allow_build=False):
    explicit = path or os.environ.get("STEWARD_KERNEL_BIN", "").strip()
    binary = Path(explicit) if explicit else ROOT / "target/release" / BRIDGE
    if not binary.is_file() and allow_build and not explicit and (ROOT / "Cargo.toml").is_file():
        cargo = os.environ.get("CARGO") or shutil.which("cargo") or str(Path.home() / ".cargo/bin/cargo")
        if Path(cargo).is_file():
            subprocess.run([cargo, "build", "--locked", "--release", "-p", BRIDGE], cwd=ROOT, check=True)
    if not binary.is_file():
        raise FileNotFoundError(f"Prebuilt bridge not found: {binary}; pass --bridge or set STEWARD_KERNEL_BIN")
    return binary


def _metadata():
    return (
        f"Metadata-Version: 2.1\nName: {PROJECT['name']}\nVersion: {PROJECT['version']}\n"
        f"Summary: {PROJECT['description']}\nRequires-Python: {PROJECT['requires-python']}\n"
        f"License: {PROJECT['license']['text']}\n\n"
    ).encode()


def _wheel(out, binary, wheel_platform=None):
    plat = wheel_platform or os.environ.get("STEWARD_WHEEL_PLATFORM") or re.sub(r"[-.]", "_", sysconfig.get_platform())
    if plat == "any" or not re.fullmatch(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*", plat):
        raise ValueError(f"Invalid binary wheel platform: {plat!r}")
    dist_info = f"{DIST}.dist-info"
    tag = f"py3-none-{plat}"
    target = out / f"{DIST}-{tag}.whl"
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as wheel:
        record = io.StringIO()
        writer = csv.writer(record, lineterminator="\n")

        def add(name, data, mode=0o644):
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (stat.S_IFREG | mode) << 16
            wheel.writestr(info, data)
            if not name.endswith("/RECORD"):
                digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
                writer.writerow((name, f"sha256={digest}", len(data)))

        for source in _runtime_files():
            add(source.relative_to(ROOT).as_posix(), source.read_bytes())
        add(f"steward/_bin/{BRIDGE}", binary.read_bytes(), 0o755)
        add(f"{dist_info}/METADATA", _metadata())
        tags = "".join(f"Tag: py3-none-{p}\n" for p in plat.split("."))
        add(f"{dist_info}/WHEEL", f"Wheel-Version: 1.0\nGenerator: steward-build-dist\nRoot-Is-Purelib: false\n{tags}".encode())
        add(f"{dist_info}/entry_points.txt", b"[console_scripts]\nsteward = steward.cli:main\n")
        writer.writerow((f"{dist_info}/RECORD", "", ""))
        add(f"{dist_info}/RECORD", record.getvalue().encode())
    return target.name


def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    out = Path(wheel_directory)
    out.mkdir(parents=True, exist_ok=True)
    plat = (config_settings or {}).get("wheel-platform")
    return _wheel(out, _bridge(allow_build=True), plat[-1] if isinstance(plat, list) else plat)


def _tar_add(archive, name, data, mode=0o644):
    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = mode
    archive.addfile(info, io.BytesIO(data))


def build_sdist(sdist_directory, config_settings=None):
    out = Path(sdist_directory)
    out.mkdir(parents=True, exist_ok=True)
    filename = f"{DIST}.tar.gz"
    files = [*_runtime_files(), *(ROOT / p for p in DOCS), INSTALLER,
             *(ROOT / p for p in ("pyproject.toml", "Cargo.toml", "Cargo.lock", "tools/build_dist.py")),
             *ROOT.glob("crates/*/Cargo.toml"), *ROOT.glob("crates/*/**/*.rs")]
    with tarfile.open(out / filename, "w:gz", format=tarfile.PAX_FORMAT) as archive:
        for source in sorted(files):
            _tar_add(archive, f"{DIST}/{source.relative_to(ROOT).as_posix()}", source.read_bytes(),
                     0o755 if source == INSTALLER else 0o644)
        _tar_add(archive, f"{DIST}/PKG-INFO", _metadata())
    return filename


def _portable(out, binary, target):
    folder = f"{DIST}-{target}"
    filename = f"{folder}.tar.gz"
    with tarfile.open(out / filename, "w:gz") as archive:
        _tar_add(archive, f"{folder}/bin/steward", LAUNCHER, 0o755)
        _tar_add(archive, f"{folder}/libexec/steward/{BRIDGE}", binary.read_bytes(), 0o755)
        for source in _runtime_files():
            _tar_add(archive, f"{folder}/libexec/steward/{source.relative_to(ROOT).as_posix()}", source.read_bytes())
        for name in DOCS:
            _tar_add(archive, f"{folder}/share/steward/{name}", (ROOT / name).read_bytes())
        _tar_add(archive, f"{folder}/install.sh", INSTALLER.read_bytes(), 0o755)
    return filename


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--bridge", type=Path)
    parser.add_argument("--target")
    parser.add_argument("--wheel-platform")
    args = parser.parse_args()
    os_name = {"Linux": "linux", "Darwin": "macos"}.get(platform.system())
    machine = platform.machine().lower()
    arch = {"amd64": "x86_64", "arm64": "aarch64"}.get(machine, machine)
    if os_name == "macos" and arch == "aarch64":
        arch = "arm64"
    target = args.target or f"{os_name}-{arch}"
    if not re.fullmatch(r"(?:linux|macos)-[A-Za-z0-9_]+", target):
        parser.error(f"invalid target: {target}")
    out = args.out_dir
    out.mkdir(parents=True, exist_ok=True)
    binary = _bridge(args.bridge)
    names = [_portable(out, binary, target), _wheel(out, binary, args.wheel_platform),
             build_sdist(out), "install.sh"]
    shutil.copyfile(INSTALLER, out / "install.sh")
    (out / "install.sh").chmod(0o755)
    (out / "SHA256SUMS").write_text("".join(
        f"{hashlib.sha256((out / name).read_bytes()).hexdigest()}  {name}\n" for name in sorted(names)
    ))


if __name__ == "__main__":
    main()
