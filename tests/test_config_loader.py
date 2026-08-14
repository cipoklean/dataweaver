"""Tests for provider-agnostic YAML and environment configuration."""

from __future__ import annotations

from pathlib import Path
import sys
from types import ModuleType

import pytest

from dataweaver.config import LLMConfig
from dataweaver.config_loader import ConfigFileError, load_config
from dataweaver.engine import SpecParser

_ENVIRONMENT_VARIABLES = (
    "DATAWEAVER_LLM_PROVIDER",
    "DATAWEAVER_LLM_MODEL",
    "DATAWEAVER_LLM_BASE_URL",
    "DATAWEAVER_API_KEY_ENV",
    "DATAWEAVER_LLM_API_KEY",
    "LLM_PROVIDER",
    "LLM_MODEL",
    "LLM_BASE_URL",
    "LLM_API_KEY_ENV",
    "LLM_API_KEY",
    "OPENAI_API_KEY",
    "OPENAI_BASE_URL",
    "ANTHROPIC_API_KEY",
    "CUSTOM_PROVIDER_KEY",
    "ENV_OVERRIDE_KEY",
)


@pytest.fixture(autouse=True)
def isolated_configuration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Isolate config discovery and credentials from the developer machine."""
    monkeypatch.chdir(tmp_path)
    for variable in _ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(variable, raising=False)


def test_valid_config_file_loads_correctly(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_path = tmp_path / "dataweaver.yaml"
    config_path.write_text(
        "provider: openai\n"
        "model: compatible-model\n"
        "base_url: https://llm.example.test/v1\n"
        "api_key_env: CUSTOM_PROVIDER_KEY\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CUSTOM_PROVIDER_KEY", "secret-from-environment")

    file_config = load_config()
    resolved = LLMConfig.from_env(require_api_key=True)

    assert file_config is not None
    assert file_config.path == config_path
    assert file_config.provider == "openai"
    assert file_config.model == "compatible-model"
    assert file_config.base_url == "https://llm.example.test/v1"
    assert file_config.api_key_env == "CUSTOM_PROVIDER_KEY"
    assert resolved.provider == "openai"
    assert resolved.model == "compatible-model"
    assert resolved.base_url == "https://llm.example.test/v1"
    assert resolved.api_key_env == "CUSTOM_PROVIDER_KEY"
    assert resolved.api_key == "secret-from-environment"
    assert "secret-from-environment" not in repr(resolved)


def test_environment_variables_override_config_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "dataweaver.yaml").write_text(
        "provider: anthropic\n"
        "model: file-model\n"
        "base_url: https://file.example.test/v1\n"
        "api_key_env: CUSTOM_PROVIDER_KEY\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DATAWEAVER_LLM_PROVIDER", "openai")
    monkeypatch.setenv("DATAWEAVER_LLM_MODEL", "environment-model")
    monkeypatch.setenv(
        "DATAWEAVER_LLM_BASE_URL",
        "https://environment.example.test/v1",
    )
    monkeypatch.setenv("DATAWEAVER_API_KEY_ENV", "ENV_OVERRIDE_KEY")
    monkeypatch.setenv("ENV_OVERRIDE_KEY", "environment-secret")

    resolved = LLMConfig.from_env(require_api_key=True)

    assert resolved.provider == "openai"
    assert resolved.model == "environment-model"
    assert resolved.base_url == "https://environment.example.test/v1"
    assert resolved.api_key_env == "ENV_OVERRIDE_KEY"
    assert resolved.api_key == "environment-secret"


def test_missing_config_file_falls_back_gracefully() -> None:
    assert load_config() is None

    resolved = LLMConfig.from_env()

    assert resolved.provider == "openai"
    assert resolved.model == "gpt-4o-mini"
    assert resolved.base_url is None
    assert resolved.api_key_env == "OPENAI_API_KEY"
    assert resolved.api_key is None


def test_plaintext_api_key_in_config_is_rejected(tmp_path: Path) -> None:
    (tmp_path / "dataweaver.yaml").write_text(
        "provider: openai\n"
        "model: gpt-4o-mini\n"
        "api_key: sk-plaintext-is-forbidden\n",
        encoding="utf-8",
    )

    with pytest.raises(ConfigFileError, match="plaintext API keys are forbidden"):
        load_config()


def test_dotfile_config_is_discovered_when_primary_name_is_absent(
    tmp_path: Path,
) -> None:
    path = tmp_path / ".dataweaver.yaml"
    path.write_text(
        "provider: anthropic\napi_key_env: ANTHROPIC_API_KEY\n",
        encoding="utf-8",
    )

    loaded = load_config()

    assert loaded is not None
    assert loaded.path == path
    assert loaded.provider == "anthropic"


@pytest.mark.parametrize("api_key_env", ["sk-live-value", "HAS SPACE", "123KEY"])
def test_api_key_env_must_be_an_environment_variable_name(
    tmp_path: Path,
    api_key_env: str,
) -> None:
    (tmp_path / "dataweaver.yaml").write_text(
        f"provider: openai\napi_key_env: {api_key_env!r}\n",
        encoding="utf-8",
    )

    with pytest.raises(ConfigFileError, match="valid environment variable name"):
        load_config()



def test_yaml_base_url_reaches_openai_compatible_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "dataweaver.yaml").write_text(
        "provider: openai\n"
        "model: compatible-model\n"
        "base_url: https://compatible.example.test/v1\n"
        "api_key_env: CUSTOM_PROVIDER_KEY\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CUSTOM_PROVIDER_KEY", "environment-secret")
    captured: dict[str, str] = {}

    class FakeOpenAI:
        def __init__(self, **kwargs: str) -> None:
            captured.update(kwargs)

    fake_openai = ModuleType("openai")
    fake_openai.OpenAI = FakeOpenAI  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "openai", fake_openai)

    parser = SpecParser()

    assert parser.provider == "openai"
    assert parser.model == "compatible-model"
    assert captured == {
        "api_key": "environment-secret",
        "base_url": "https://compatible.example.test/v1",
    }



def test_blank_primary_environment_aliases_do_not_mask_secondary_aliases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATAWEAVER_LLM_PROVIDER", "   ")
    monkeypatch.setenv("LLM_PROVIDER", "anthropic")
    monkeypatch.setenv("DATAWEAVER_LLM_MODEL", "   ")
    monkeypatch.setenv("LLM_MODEL", "secondary-model")
    monkeypatch.setenv("DATAWEAVER_LLM_BASE_URL", "   ")
    monkeypatch.setenv("LLM_BASE_URL", "https://secondary.example.test/v1")
    monkeypatch.setenv("DATAWEAVER_API_KEY_ENV", "   ")
    monkeypatch.setenv("LLM_API_KEY_ENV", "ANTHROPIC_API_KEY")
    monkeypatch.setenv("DATAWEAVER_LLM_API_KEY", "   ")
    monkeypatch.setenv("LLM_API_KEY", "secondary-secret")

    resolved = LLMConfig.from_env(require_api_key=True)

    assert resolved.provider == "anthropic"
    assert resolved.model == "secondary-model"
    assert resolved.base_url == "https://secondary.example.test/v1"
    assert resolved.api_key_env == "ANTHROPIC_API_KEY"
    assert resolved.api_key == "secondary-secret"
