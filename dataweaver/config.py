"""Provider-agnostic environment and YAML configuration for DataWeaver."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal, TypeAlias, cast

from dataweaver.config_loader import FileConfig, load_config

LLMProvider: TypeAlias = Literal["openai", "anthropic"]

_DEFAULT_PROVIDER: LLMProvider = "openai"
_DEFAULT_MODELS: dict[LLMProvider, str] = {
    "openai": "gpt-4o-mini",
    "anthropic": "claude-3-5-haiku-latest",
}
_API_KEY_VARIABLES: dict[LLMProvider, str] = {
    "openai": "OPENAI_API_KEY",
    "anthropic": "ANTHROPIC_API_KEY",
}


class LLMConfigurationError(ValueError):
    """Raised when LLM provider configuration is missing or invalid."""


def _environment_value(*names: str) -> str | None:
    """Return the first defined, nonblank environment variable value."""
    for name in names:
        value = os.getenv(name)
        if value is not None and value.strip():
            return value
    return None


def _normalized_optional(value: str | None) -> str | None:
    """Strip an optional string and collapse blanks to None."""
    if value is None:
        return None
    normalized = value.strip()
    return normalized or None


@dataclass(frozen=True, slots=True)
class LLMConfig:
    """Resolved provider configuration without implicit network behavior."""

    provider: LLMProvider
    model: str
    api_key_env: str
    base_url: str | None = None
    api_key: str | None = field(default=None, repr=False)

    @classmethod
    def from_env(
        cls,
        *,
        provider: str | None = None,
        model: str | None = None,
        require_api_key: bool = False,
    ) -> LLMConfig:
        """Resolve explicit values, environment, YAML, and defaults in order."""
        file_config = load_config() or FileConfig()

        raw_provider = (
            provider
            if provider is not None
            else _environment_value("DATAWEAVER_LLM_PROVIDER", "LLM_PROVIDER")
            or file_config.provider
            or _DEFAULT_PROVIDER
        )
        normalized_provider = raw_provider.strip().lower()
        if normalized_provider not in _DEFAULT_MODELS:
            supported = ", ".join(sorted(_DEFAULT_MODELS))
            raise LLMConfigurationError(
                f"Unsupported LLM provider {raw_provider!r}; expected one of: "
                f"{supported}. OpenAI-compatible services should use provider "
                "'openai' with a custom base_url."
            )
        resolved_provider = cast(LLMProvider, normalized_provider)

        raw_model = (
            model
            if model is not None
            else _environment_value("DATAWEAVER_LLM_MODEL", "LLM_MODEL")
            or file_config.model
            or _DEFAULT_MODELS[resolved_provider]
        )
        resolved_model = raw_model.strip()
        if not resolved_model:
            raise LLMConfigurationError("DATAWEAVER_LLM_MODEL must not be blank")

        default_key_variable = _API_KEY_VARIABLES[resolved_provider]
        raw_key_variable = (
            _environment_value("DATAWEAVER_API_KEY_ENV", "LLM_API_KEY_ENV")
            or file_config.api_key_env
            or default_key_variable
        )
        key_variable = raw_key_variable.strip()
        if not key_variable:
            raise LLMConfigurationError("API key environment variable must not be blank")

        raw_api_key = _environment_value("DATAWEAVER_LLM_API_KEY", "LLM_API_KEY")
        if raw_api_key is None:
            raw_api_key = os.getenv(key_variable)
        api_key = _normalized_optional(raw_api_key)
        if require_api_key and api_key is None:
            raise LLMConfigurationError(
                f"{key_variable} is required when using the {resolved_provider} provider"
            )

        raw_base_url = _environment_value(
            "DATAWEAVER_LLM_BASE_URL",
            "LLM_BASE_URL",
            "OPENAI_BASE_URL",
        )
        if raw_base_url is None:
            raw_base_url = file_config.base_url
        base_url = _normalized_optional(raw_base_url)

        return cls(
            provider=resolved_provider,
            model=resolved_model,
            api_key_env=key_variable,
            base_url=base_url,
            api_key=api_key,
        )
