import io
import os
from unittest.mock import Mock

import pytest

from steward import cli


def move(picker, *keys):
    for key in keys:
        assert not picker.step(("CHAR", key) if len(key) == 1 else key, 8)


@pytest.mark.skipif(os.name != "posix", reason="select on a pipe needs POSIX")
def test_raw_keys():
    read, write = os.pipe()
    with os.fdopen(read, "rb") as reader, os.fdopen(write, "wb", buffering=0) as writer:
        writer.write("\x1b[A\x1bOB\x1bOA\x1b[B\x1b[5~\x1b[6~\r\n \x7f\x08\x03/界\x1b".encode())
        expected = ["UP", "DOWN", "UP", "DOWN", "PGUP", "PGDN", "ENTER", "ENTER", "SPACE",
                    "BACKSPACE", "BACKSPACE", "CTRL_C", ("CHAR", "/"), ("CHAR", "界"), "ESC"]
        assert [cli._read_key(reader.fileno()) for _ in expected] == expected


def test_whitelist():
    picker = cli._Picker("Models", ["other", "Map", "maze"], multi=True)
    move(picker, "UP", "SPACE", "j", "DOWN", "k", "SPACE")
    assert picker.cursor == 1 and picker.selected == {"other", "Map"}
    move(picker, "/", "M", "z")
    assert not picker.matches() and picker.cursor == 0
    move(picker, "BACKSPACE", "DOWN")
    assert picker.cursor == 1
    move(picker, "UP")
    assert picker.cursor == 0
    move(picker, "DOWN", "ENTER")
    assert not picker.filtering and picker.query == "M" and picker.cursor == 1
    assert picker.matches() == ["Map", "maze"]
    move(picker, "a")
    assert picker.selected == {"other", "Map", "maze"}
    move(picker, "a", "SPACE", "ESC")
    assert not picker.query and picker.selected == {"other", "maze"}
    assert picker.step("ENTER", 8) and picker.result == ["other", "maze"]


def test_filter_editing():
    picker = cli._Picker("Model", ["a q", "b"])
    move(picker, "/", "BACKSPACE")
    assert not picker.filtering
    move(picker, "/", "SPACE", "q")
    assert picker.matches() == ["a q"]
    move(picker, "ESC", "/", "z", "ENTER", "ENTER")
    assert picker.query == "z" and not picker.filtering and picker.result is None


@pytest.mark.parametrize("keys,expected", [([], "two"), (["DOWN"], "three"), (["k"], "one")])
def test_single(keys, expected):
    picker = cli._Picker("Default", ["one", "two", "three"], default="two")
    move(picker, *keys)
    assert picker.step("ENTER", 8) and picker.result == expected


def test_scrolling_and_clipping():
    picker = cli._Picker("Models", [f"model-{i:02}" for i in range(20)], multi=True)

    def frame():
        lines = picker.render((30, 8), color=False).split("\r\n")
        assert len(lines) <= 8
        return "\n".join(lines)

    move(picker, "PGDN", "PGDN")
    assert picker.cursor == 8 and "> [ ] model-08" in frame()
    assert "▲ 5 more" in frame() and "▼ 11 more" in frame()
    move(picker, "UP")
    assert "▲ 5 more" in frame()  # Don't scroll until the cursor leaves the viewport.
    move(picker, "PGUP", "PGUP")
    assert "▲" not in frame() and "▼ 16 more" in frame() and "> [ ] model-00" in frame()
    assert all(len(line) <= 7 for line in picker.render((7, 8), color=False).split("\r\n"))
    assert picker.render((30, 1), color=False) == "> [ ] model-00"
    assert cli._clip("界界", 3) == "界" and cli._clip("id\x1b\n", 4) == "id??"


def terminal(monkeypatch):
    stdin, out = io.StringIO(), io.StringIO()
    monkeypatch.setattr(cli.sys, "stdin", stdin)
    monkeypatch.setattr(cli.sys, "stdout", out)
    monkeypatch.setattr(stdin, "fileno", lambda: 17)
    for stream in (stdin, out):
        monkeypatch.setattr(stream, "isatty", lambda: True)
    monkeypatch.setattr(cli, "termios", Mock(error=OSError))
    monkeypatch.setattr(cli, "tty", Mock())
    monkeypatch.setenv("COLUMNS", "80")
    monkeypatch.setenv("LINES", "12")
    return out


@pytest.mark.parametrize("key", ["ENTER", "CTRL_C", "ESC", ("CHAR", "q"), OSError, RuntimeError, KeyboardInterrupt])
def test_terminal_restored(key, monkeypatch):
    out = terminal(monkeypatch)
    flushed = []
    monkeypatch.setattr(out, "flush", lambda: flushed.append(out.getvalue()))
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(cli, "_read_key", Mock(side_effect=[key]))
    picker = cli._Picker("Models", ["one"], multi=True)
    if isinstance(key, type):
        with pytest.raises(key):
            cli._pick(picker)
    else:
        assert cli._pick(picker) == ([] if key == "ENTER" else None)
    cli.tty.setraw.assert_called_once_with(17, cli.termios.TCSADRAIN)
    cli.termios.tcsetattr.assert_called_once_with(17, cli.termios.TCSADRAIN, cli.termios.tcgetattr.return_value)
    output = out.getvalue()
    assert flushed[-1] == output
    assert output.startswith("\x1b[?1049h\x1b[?25l") and output.endswith("\x1b[?25h\x1b[?1049l")
    frame = output[output.index("Models"):output.index("\x1b[?25h")]
    assert "\x1b" not in frame and "> [ ] one" in frame and "0/1 selected" in frame
    assert "\n" not in frame.replace("\r\n", "")


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path))
    monkeypatch.setattr(cli, "_discover", lambda *args: {"alpha": "responses", "zeta": None})
    profile = {"model": "zeta", "models": {"zeta": {"reasoning_efforts": ["low", "high"]}},
               "base_url": "https://example.org/v1", "reasoning_effort": "xhigh"}
    return cli.config.save_config({"profiles": {"default": profile}})


@pytest.mark.parametrize("stage", [0, 1, 2])
@pytest.mark.parametrize("cancel", ["ESC", "CTRL_C", ("CHAR", "q")])
def test_cancel_never_saves(stage, cancel, catalog, monkeypatch):
    terminal(monkeypatch)
    before = catalog.read_bytes()
    monkeypatch.setattr(cli, "_read_key", Mock(side_effect=[("CHAR", "a"), *["ENTER"] * stage, cancel]))
    assert cli.main(["config", "--discover"]) == 0
    assert catalog.read_bytes() == before


@pytest.mark.parametrize("flags", [[], ["--discover"]])
def test_picker_flow(flags, catalog, monkeypatch):
    out = terminal(monkeypatch)
    cli.sys.stdin.write("\n\n")  # Keep profile & URL in the plain setup prompts.
    cli.sys.stdin.seek(0)
    monkeypatch.setattr(cli.getpass, "getpass", lambda prompt: "")
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(cli, "_read_key", Mock(side_effect=[("CHAR", "a"), "ENTER", "ENTER", "ENTER"]))
    assert cli.main(["config", *flags]) == 0
    profile = cli.config.load_config()["profiles"]["default"]
    assert profile["models"]["alpha"] == {"api": "responses"}
    assert (profile["model"], profile["reasoning_effort"]) == ("zeta", "high")
    frame = out.getvalue().split("Default effort")[1]
    assert "  low\r\n> high\r\n" in frame and "medium" not in frame


def test_fallback(monkeypatch):
    out = terminal(monkeypatch)
    assert cli._can_raw_tty()
    with monkeypatch.context() as m:
        m.setattr("builtins.input", lambda prompt: "q")
        assert not cli._can_raw_tty()
    with monkeypatch.context() as m:
        m.setattr(out, "isatty", lambda: False)
        assert not cli._can_raw_tty()
    cli.termios.tcgetattr.side_effect = OSError
    cli.sys.stdin.write("q\n")
    cli.sys.stdin.seek(0)
    assert cli._interactive_config({"profiles": {}}, "default", {"alpha": None}) == 0
    assert "Toggle (1,3-5)" in out.getvalue()
    cli.tty.setraw.assert_not_called()


@pytest.mark.parametrize("stage,keys,answers", [
    (0, [], "1\ndone\n1\nlow\n"),
    (1, [("CHAR", "a"), "ENTER"], "1\nlow\n"),
    (2, [("CHAR", "a"), "ENTER", "UP", "ENTER"], "low\n"),
])
def test_setraw_failure_continues_from_current_prompt(stage, keys, answers, catalog, monkeypatch):
    out = terminal(monkeypatch)
    cli.tty.setraw.side_effect = [None] * stage + [OSError("raw mode unavailable")]
    monkeypatch.setattr(cli, "_read_key", Mock(side_effect=keys))
    cli.sys.stdin.write(answers)
    cli.sys.stdin.seek(0)

    assert cli.main(["config", "--discover"]) == 0
    assert cli.tty.setraw.call_count == stage + 1
    assert cli.termios.tcsetattr.call_count == stage + 1
    assert out.getvalue().count("\x1b[?1049h") == stage
    profile = cli.config.load_config()["profiles"]["default"]
    assert profile["models"] == {"alpha": {"api": "responses"}, "zeta": {"reasoning_efforts": ["low", "high"]}}
    assert (profile["model"], profile["reasoning_effort"]) == ("alpha", "low")
