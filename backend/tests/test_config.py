import os
from dataclasses import replace
from pathlib import Path

import pytest
from app.agent.rolling_context import RollingContext
from app.config import Settings
from dotenv import dotenv_values


def test_existing_llm_environment_names_are_supported(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    for name in ("OPENAI_BASE_URL", "OPENAI_MODEL", "OPENAI_API_KEY", "P0_MODEL_TIMEOUT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LLM_BASE_URL", "http://local-model.test/v1")
    monkeypatch.setenv("LLM_MODEL", "local-model")
    monkeypatch.setenv("LLM_API_KEY", "test-key")
    monkeypatch.setenv("LLM_TIMEOUT", "45")
    settings = Settings.from_env()
    assert settings.model_base_url == "http://local-model.test/v1"
    assert settings.model_name == "local-model"
    assert settings.model_api_key == "test-key"
    assert settings.model_timeout == 45


def test_explicit_openai_environment_names_take_precedence(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.setenv("LLM_BASE_URL", "http://fallback.test/v1")
    monkeypatch.setenv("LLM_MODEL", "fallback-model")
    monkeypatch.setenv("LLM_API_KEY", "fallback-key")
    monkeypatch.setenv("LLM_TIMEOUT", "45")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://preferred.test/v1")
    monkeypatch.setenv("OPENAI_MODEL", "preferred-model")
    monkeypatch.setenv("OPENAI_API_KEY", "preferred-key")
    monkeypatch.setenv("P0_MODEL_TIMEOUT", "60")
    settings = Settings.from_env()
    assert settings.model_base_url == "http://preferred.test/v1"
    assert settings.model_name == "preferred-model"
    assert settings.model_api_key == "preferred-key"
    assert settings.model_timeout == 60


def test_tavily_key_is_optional_and_stripped(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    assert not Settings.from_env().tavily_api_key
    monkeypatch.setenv("TAVILY_API_KEY", "  fixture-key  ")
    assert Settings.from_env().tavily_api_key == "fixture-key"


def test_worker_heartbeat_requires_shorter_finite_interval(monkeypatch):
    monkeypatch.setenv("P32_LEASE_SECONDS", "4")
    monkeypatch.setenv("P32_LEASE_HEARTBEAT", "2")
    settings = Settings.from_env()
    assert (settings.lease_seconds, settings.lease_heartbeat_interval) == (4, 2)
    monkeypatch.setenv("P32_LEASE_HEARTBEAT", "4")
    with pytest.raises(ValueError, match="shorter"):
        Settings.from_env()
    with pytest.raises(ValueError, match="worker_poll_interval"):
        Settings(worker_poll_interval=float("nan"))


def test_runtime_defaults_match_example_and_dataclass(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    for key in list(os.environ):
        if (
            key.startswith(
                ("P0", "P1_", "P2_", "P32_", "P33_", "P41_", "P45_", "LLM_", "OPENAI_", "TAVILY_")
            )
            or key == "DATABASE_URL"
        ):
            monkeypatch.delenv(key)
    runtime = Settings.from_env()
    # Standalone test instances keep Redis disabled. Service startup targets local Redis.
    assert runtime == replace(Settings(), redis_url="redis://127.0.0.1:6379/0")
    assert runtime.worker_concurrency == 2 and runtime.shutdown_timeout == 10
    assert runtime.degraded_poll_interval == 2
    assert runtime.context_window == runtime.model_input_tokens == 200_000
    assert runtime.input_budget == 191_296
    assert (runtime.compaction_trigger_ratio, runtime.compaction_target_ratio) == (0.8, 0.25)
    assert RollingContext(None, None, runtime).waterline == 160_000
    assert runtime.compaction_target_input == 41_296
    root = Path(__file__).resolve().parents[2]
    for key, value in dotenv_values(root / ".env.example", interpolate=False).items():
        if key.startswith(("P0", "P1_", "P2_", "P32_", "P33_", "P41_", "P45_")):
            monkeypatch.setenv(key, value)
    example = Settings.from_env()
    assert example.file_root == Path("data/r1")
    assert example.s3 and example.s3.bucket == "chatrun-r1" and example.s3.prefix == "r1/"
    assert example.redis_url == "redis://127.0.0.1:16379/0"
    assert example.redis_prefix == "chatrun_r1"
    assert (
        replace(
            example,
            file_root=runtime.file_root,
            s3=None,
            redis_url=runtime.redis_url,
            redis_prefix=runtime.redis_prefix,
        )
        == runtime
    )


def test_override_runtime_limits(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    for key, value in {
        "P1_SERVICE_CONTEXT_TOKENS": 200000,
        "P1_MODEL_CONTEXT_TOKENS": 32768,
        "P1_MODEL_INPUT_TOKENS": 200000,
        "P0_MODEL_MAX_TOKENS": 8192,
        "P1_CONTEXT_MARGIN_TOKENS": 512,
        "P32_WORKER_CONCURRENCY": 1,
        "P32_SHUTDOWN_GRACE": 4,
        "P0_MAX_OUTPUT_CHARS": 12000,
        "P0_UPSTREAM_TIMEOUT": 15,
        "P04_DELTA_CHARS": 60,
    }.items():
        monkeypatch.setenv(key, str(value))
    settings = Settings.from_env()
    assert settings.input_budget == 24064
    assert settings.worker_concurrency == 1 and settings.shutdown_timeout == 4
    assert settings.max_output_chars == 12000 and settings.delta_chars == 60
    assert settings.upstream_timeout == 15


def test_effective_compaction_window_and_rounding(monkeypatch):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.setenv("P2_COMPACTION_TRIGGER_RATIO", "0.71")
    monkeypatch.setenv("P2_COMPACTION_TARGET_RATIO", "0.29")
    settings = replace(
        Settings.from_env(),
        service_context_tokens=10001,
        model_context_tokens=20000,
        model_input_tokens=20000,
        model_max_tokens=600,
        context_margin_tokens=100,
    )
    assert settings.compaction_waterline == 7101
    assert settings.compaction_target_input == 2200
    limited = replace(settings, model_input_tokens=5000)
    assert limited.compaction_waterline == limited.input_budget == 4900
    assert limited.compaction_target_input == 2200
    assert replace(settings, model_context_tokens=2000).compaction_target_input == 0
    assert replace(settings, model_context_tokens=10000).compaction_target_input == 2200


@pytest.mark.parametrize(
    ("target", "trigger"),
    [
        ("0", "0.8"),
        ("-0.01", "0.8"),
        ("0.8", "0.8"),
        ("0.9", "0.8"),
        ("0.2", "1"),
        ("0.2", "inf"),
        ("nan", "0.8"),
        ("0.2", "nan"),
    ],
)
def test_invalid_compaction_ratios(monkeypatch, target, trigger):
    monkeypatch.setattr("dotenv.load_dotenv", lambda *_args, **_kwargs: None)
    monkeypatch.setenv("P2_COMPACTION_TRIGGER_RATIO", trigger)
    monkeypatch.setenv("P2_COMPACTION_TARGET_RATIO", target)
    with pytest.raises(ValueError, match="P2_COMPACTION"):
        Settings.from_env()
