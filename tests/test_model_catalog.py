import json

import pytest

from steward import cli, config


@pytest.mark.parametrize(("ids", "levels", "nearest"), [
    (("DeepSeek-reasoner",), "none low high max", "none low low low high high max max max"),
    (("gpt-5.4", "gpt-6", "codex"), "none low medium high xhigh", "none low low medium high xhigh xhigh xhigh xhigh"),
    (("o1", "o3-mini", "o4", "other"), "none low medium high", "none low low medium high high high high high"),
    (("claude-sonnet-4",), "none low medium high max", "none low low medium high high max max max"),
    (("gemini",), "none minimal low medium high", "none minimal low medium high high high high high"),
])
def test_family_and_every_effort_transition(ids, levels, nearest):
    for mid in ids:
        allowed = config.family_efforts(f"provider/{mid}")
        assert allowed == tuple(levels.split())
        assert [config.converge_effort(e, allowed) or "none" for e in config.EFFORT_ORDER] == nearest.split()


def test_authoritative_effort_lists():
    allowed = config.allowed_efforts
    profile = {"reasoning_efforts": ["high", "off", "high", "ultra", "none"]}
    assert allowed("other", profile_cfg=profile, explicit_effort="xhigh") == ("none", "high", "ultra")
    assert allowed("other", profile_cfg=profile, model_cfg={"reasoning_efforts": []}, explicit_effort="high") == ()
    assert allowed("other", model_cfg={"reasoning_efforts": ["low"]}, explicit_effort="ultra") == ("low",)
    assert allowed("other", explicit_effort="ultra") == ("none", "low", "medium", "high", "ultra")
    for disabled in (None, "", "none", "off"):
        assert config.converge_effort(disabled, ("none", "low")) is None
        assert config.converge_effort(disabled, ("low", "high")) == "low"
    assert config.converge_effort("max", ()) is None
    with pytest.raises(ValueError):
        config.normalise_efforts(["extreme"])


def test_selector_resolution_and_zero_migration(tmp_path, monkeypatch):
    monkeypatch.setenv("STEWARD_HOME", str(tmp_path))
    mid = "anthropic/claude-sonnet-4"
    pool = {"model": "gpt-5.4", "reasoning_effort": "ultra", "api_key": "pool-key", "max_tokens": 256,
            "models": {"gpt-5.4": {}, mid: {"api": "responses", "max_tokens": 128, "fold_tokens": "8k"}}}
    cfg = {"default_profile": "legacy", "profiles": {"legacy": {"model": "old"}, "openrouter": pool}}
    path = config.save_config(cfg)
    monkeypatch.setenv("STEWARD_MAX_TOKENS", "512")
    monkeypatch.setenv("OPENAI_API_KEY", "ambient")
    selector = f"openrouter/{mid}"
    for args in (["--model", selector], ["--profile", selector], ["--profile", "openrouter", "--model", mid]):
        result = cli._resolved_for_run(cli._parser().parse_args(["run", "task", *args]))
        assert (result["profile"], result["model"], result["api_key"]) == ("openrouter", mid, "pool-key")
        assert (result["max_tokens"], result["api"], result["fold_tokens"]) == (128, "responses", 8000)
        assert result["reasoning_effort"] == "max"  # inherited ultra does not extend this family
    assert config.resolve_profile(cfg, "legacy", {"model": selector})["model"] == selector
    assert config.parse_model_selector(cfg, "openrouter") == ("openrouter", None)
    assert config.parse_model_selector(cfg, mid) == (None, mid)
    assert config.resolve_profile(cfg, "openrouter", {"model": mid, "max_tokens": 64})["max_tokens"] == 64

    cfg["default_profile"] = "openrouter"
    assert config.resolve_profile(cfg, overrides={"model": mid})["max_tokens"] == 512
    pool["models"][mid]["reasoning_efforts"] = ["low"]
    assert config.resolve_profile(cfg, selector)["reasoning_effort"] == "low"
    pool["models"][mid]["reasoning_effort"] = None
    monkeypatch.setenv("STEWARD_EFFORT", "medium")
    assert config.resolve_profile(cfg, selector)["reasoning_effort"] is None
    assert config.resolve_profile(cfg, overrides={"model": mid})["reasoning_effort"] == "medium"

    pool["models"] = [" a ", "b", "a"]
    assert [m["id"] for m in config.model_catalog(cfg) if m["profile"] == "openrouter"] == ["openrouter/a", "openrouter/b"]
    assert config.resolve_profile(cfg, "openrouter/a")["model"] == "a"
    path.write_text(json.dumps(cfg))
    loaded = config.load_config()
    assert loaded["profiles"]["legacy"] == {"model": "old"}
    assert loaded["profiles"]["openrouter"]["models"] == {"a": {}, "b": {}}
    config.save_config(loaded)
    assert json.loads(path.read_text()) == loaded


def test_only_model_specific_defaults_extend_catalog():
    profile = {"model": "gpt-5", "reasoning_effort": "ultra", "models": {
        "gpt-5": {}, "deepseek": {}, "other": {"reasoning_effort": "ultra"}}}
    cfg = {"profiles": {"pool": profile}}
    entries = config.model_catalog(cfg)
    assert [m["name"] for m in entries] == list(profile["models"])
    assert [(m["id"], m["profile"], m["model"]) for m in entries] == [
        (f"pool/{mid}", "pool", mid) for mid in profile["models"]]
    assert [m["efforts"][-1] for m in entries] == ["ultra", "max", "ultra"]
    profile["models"] = {}
    assert config.model_catalog(cfg) == [{"id": "pool", "name": "gpt-5", "profile": "pool", "model": "gpt-5",
                                          "efforts": ("none", "low", "medium", "high", "xhigh", "ultra")}]
