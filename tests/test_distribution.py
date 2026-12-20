"""Release smoke tests; use the bridge from the preceding Cargo build."""
from __future__ import annotations

import base64
import csv
import errno
import hashlib
import io
import json
import os
import sqlite3
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from contextlib import closing
from pathlib import Path

import pytest

from steward import __version__, _platform, acp, bridge, cli
from steward.cli import main
from steward.dag import Store

ROOT = Path(__file__).resolve().parents[1]
BIN = "steward-kernel-bridge"


def test_versions_and_bridge():
    pyproject_version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    assert __version__ == acp.VERSION == pyproject_version
    binary = bridge.resolve_binary()
    expected = f"{BIN} {__version__}"
    assert bridge.bridge_version(binary) == expected
    assert subprocess.check_output([binary, "-V"], text=True).strip() == expected


def test_bridge_precedence(monkeypatch, tmp_path):
    pkg_parent = tmp_path / "site"
    package = pkg_parent / "steward"
    argv_dir = tmp_path / "prefix/bin"
    monkeypatch.setattr(bridge, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(bridge, "__file__", str(package / "bridge.py"))
    monkeypatch.setattr(sys, "argv", [str(argv_dir / "steward")])
    monkeypatch.setattr(bridge, "_build_binary", lambda: pytest.fail("attempted Cargo build"))
    paths = [tmp_path / BIN, package / "_bin" / BIN, pkg_parent / BIN,
             pkg_parent / "bin" / BIN, pkg_parent / "libexec" / BIN, argv_dir / BIN,
             argv_dir.parent / "libexec" / BIN, argv_dir.parent / "libexec/steward" / BIN,
             tmp_path / "on-path" / BIN]
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    on_path = paths[-1]
    monkeypatch.setattr(bridge.shutil, "which", lambda _: str(on_path) if on_path.exists() else None)
    monkeypatch.setenv("STEWARD_KERNEL_BIN", str(paths[0]))
    assert bridge.resolve_binary() == paths[0]
    paths[0].unlink()
    with pytest.raises(FileNotFoundError, match="STEWARD_KERNEL_BIN"):
        bridge.resolve_binary()
    monkeypatch.delenv("STEWARD_KERNEL_BIN")
    for path in paths[1:]:
        assert bridge.resolve_binary() == path
        path.unlink()
    (tmp_path / "target/release").mkdir(parents=True)
    (tmp_path / "target/release" / BIN).touch()
    with pytest.raises(FileNotFoundError, match="prebuilt Steward release archive/wheel"):
        bridge.resolve_binary()
    # Ensure interactive / -c invocations never search untrusted cwd via sys.argv[0].
    planted = tmp_path / "untrusted"
    planted.mkdir()
    (planted / BIN).touch()
    monkeypatch.chdir(planted)
    for argv in ([], [""], ["-c"], ["-"], ["steward"]):
        monkeypatch.setattr(sys, "argv", argv)
        with pytest.raises(FileNotFoundError):
            bridge.resolve_binary()


def test_sqlite_journal_override(monkeypatch, tmp_path):
    monkeypatch.setenv("STEWARD_SQLITE_JOURNAL", "dElEtE")
    path = tmp_path / "journal.db"
    with Store(path) as store:
        assert store.create_root(None)
        with closing(sqlite3.connect(path)) as reader:
            assert reader.execute("PRAGMA journal_mode").fetchone() == ("delete",)


def test_doctor_outputs_without_secrets(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path))
    key = "doctor-secret-value"
    options = ["--profile", "work", "--base-url", "https://example.test/v1", "--model", "test-model",
               "--api", "chat", "--api-key", key]
    for mode in ("json", "jsonl", "text"):
        assert main(["doctor", "--output", mode, *options]) == 0
        out = capsys.readouterr().out
        assert key not in out
        if mode == "text":
            assert "kernel_bridge: ok" in out
            assert "config: ready" in out
            continue
        result = json.loads(out)
        assert result["schema"] == "steward.doctor.v1"
        assert result["platform"]["ok"] is True
        assert "descriptor_relative.os.open" in result["platform"]["required"]
        assert result["kernel_bridge"]["bridge_version"] == f"{BIN} {__version__}"
        assert result["kernel_bridge"]["latency_ms"] >= 0
        assert result["config"] == {
            "config_path": str(tmp_path / "config.json"), "exists": False, "profile": "work",
            "model": "test-model", "api": "chat", "base_url": "https://example.test/v1",
            "api_key_configured": True, "ready": True,
        }
    assert not list((tmp_path / "state").glob(".doctor-*"))
    monkeypatch.setenv("STEWARD_KERNEL_BIN", str(tmp_path / "missing"))
    assert main(["doctor", "--output", "json"]) == 1
    assert not json.loads(capsys.readouterr().out)["kernel_bridge"]["ok"]


def test_bridge_execution_errors_are_actionable(monkeypatch, tmp_path):
    binary = tmp_path / "steward-kernel-bridge"
    binary.write_bytes(b"not a native executable")

    def fail(*_args, **_kwargs):
        raise OSError(errno.ENOEXEC, "Exec format error")

    monkeypatch.setattr(bridge.subprocess, "check_output", fail)
    with pytest.raises(OSError, match="WSL2"):
        bridge.bridge_version(binary)


def test_platform_preflight_keeps_proc_optional():
    report = _platform.preflight()
    assert report["ok"]
    assert "linux_proc_escapee_discovery" in report["optional"]


def test_unsupported_platform_doctor_formats_and_cli_refusal(monkeypatch, capsys):
    report = {"ok": False, "missing": ["fcntl.flock"], "hint": "Run the Linux build inside WSL2."}
    monkeypatch.setattr(cli, "_PLATFORM", {"ok": False})
    monkeypatch.setattr(cli._platform, "preflight", lambda: report)
    monkeypatch.setattr(cli, "_supported_main", lambda *_: pytest.fail("unsupported CLI reached normal imports"))

    for args, mode in (
        (["doctor", "--output", "json"], "json"),
        (["doctor", "--output=json"], "json"),
        (["doctor", "--output", "jsonl"], "jsonl"),
        (["doctor", "--output=jsonl"], "jsonl"),
    ):
        assert cli.main(args) == 1
        output = capsys.readouterr().out
        result = json.loads(output)
        assert result["schema"] == "steward.doctor.v1"
        assert result["platform"] == report
        if mode == "jsonl":
            assert output.count("\n") == 1

    assert cli.main(["doctor"]) == 1
    assert "platform: failed" in capsys.readouterr().out
    assert cli.main(["run", "task"]) == 1
    assert "WSL2" in capsys.readouterr().err


def test_portable_archive_and_wheel(tmp_path):
    tmp_path = tmp_path.resolve()
    out = tmp_path / "dist"
    env = {"HOME": str(tmp_path), "PATH": os.pathsep.join((str(Path(sys.executable).parent), os.defpath)),
           "STEWARD_HOME": str(tmp_path / "state"), "PYTHONNOUSERSITE": "1"}

    def run(*cmd, cwd=tmp_path):
        result = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True, timeout=5)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run(sys.executable, ROOT / "tools/build_dist.py", "--out-dir", out, "--bridge", bridge.resolve_binary(),
        "--target", "linux-x86_64", "--wheel-platform", "linux_test")
    for line in (out / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ")
        assert hashlib.sha256((out / name).read_bytes()).hexdigest() == digest
    unpacked = tmp_path / "wheel"
    with zipfile.ZipFile(next(out.glob("*.whl"))) as wheel:
        record = next(n for n in wheel.namelist() if n.endswith(".dist-info/RECORD"))
        rows = list(csv.reader(io.StringIO(wheel.read(record).decode())))
        assert sorted(row[0] for row in rows) == sorted(wheel.namelist())
        for name, digest, size in rows:
            data = wheel.read(name)
            mode = wheel.getinfo(name).external_attr >> 16 & 0o777
            assert mode == (0o755 if name == f"steward/_bin/{BIN}" else 0o644)
            Path(wheel.extract(name, unpacked)).chmod(mode)
            if name == record:
                assert not digest and not size
            else:
                encoded = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).decode().rstrip("=")
                assert (digest, int(size)) == (f"sha256={encoded}", len(data))
    assert not (unpacked / "Cargo.toml").exists()
    wheel_doctor = json.loads(run(sys.executable, "-S", "-m", "steward", "doctor", "--output", "json", cwd=unpacked))
    assert wheel_doctor["kernel_bridge"]["path"] == str(unpacked / "steward/_bin" / BIN)
    assert not wheel_doctor["config"]["ready"]
    assert wheel_doctor["config"]["hint"]

    extracted = tmp_path / f"steward-{__version__}-linux-x86_64"
    with tarfile.open(out / f"{extracted.name}.tar.gz") as bundle:
        assert all(member.uid == member.gid == 0 for member in bundle)
        bundle.extractall(tmp_path, filter="data")
    prefix = tmp_path / "custom prefix"
    run("./install.sh", "--prefix", prefix, "--skill", "all", cwd=extracted)
    assert (prefix / "bin/steward").is_symlink()
    assert not (prefix / "libexec/steward/Cargo.toml").exists()
    archive_doctor = json.loads(run(prefix / "bin/steward", "doctor", "--output", "json"))
    assert archive_doctor["kernel_bridge"]["path"] == str(prefix / "libexec/steward" / BIN)
    for directory in (".gemini/config", ".claude", ".codex"):
        assert (tmp_path / directory / "skills/steward/SKILL.md").is_file()

    # Exercise the piped installer without reaching GitHub from the tests.
    commands = tmp_path / "commands"
    commands.mkdir()
    for name, body in {
        "uname": 'case "$1" in -s) echo Linux ;; -m) echo x86_64 ;; esac',
        "curl": 'cp "$RELEASE_ASSETS/${2##*/}" "$4"',
    }.items():
        command = commands / name
        command.write_text(f"#!/bin/sh\n{body}\n")
        command.chmod(0o755)
    env["PATH"] = f"{commands}{os.pathsep}{env['PATH']}"
    env["RELEASE_ASSETS"] = str(out)
    remote = tmp_path / "remote"
    run("sh", "-c", 'cat "$1" | sh -s -- --prefix "$2" --no-doctor', "sh", out / "install.sh", remote)
    assert (remote / "bin/steward").is_symlink()
