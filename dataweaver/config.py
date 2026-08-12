"""Environment-backed configuration for DataWeaver LLM providers."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal, TypeAlias, cast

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


@dataclass(frozen=True, slots=True)
class LLMConfig:
    """Resolved provider configuration without implicit network behavior."""

    provider: LLMProvider
    model: str
    api_key: str | None = field(default=None, repr=False)

    @classmethod
    def from_env(
        cls,
        *,
        provider: str | None = None,
        model: str | None = None,
        require_api_key: bool = False,
    ) -> LLMConfig:
        """Resolve explicit overrides and then environment-backed defaults."""
        raw_provider = (
            provider
            if provider is not None
            else os.getenv("DATAWEAVER_LLM_PROVIDER", _DEFAULT_PROVIDER)
        )
        normalized_provider = raw_provider.strip().lower()
        if normalized_provider not in _DEFAULT_MODELS:
            supported = ", ".join(sorted(_DEFAULT_MODELS))
            raise LLMConfigurationError(
                f"Unsupported DATAWEAVER_LLM_PROVIDER {raw_provider!r}; "
                f"expected one of: {supported}"
            )
        resolved_provider = cast(LLMProvider, normalized_provider)

        raw_model = (
            model
            if model is not None
            else os.getenv("DATAWEAVER_LLM_MODEL")
            or _DEFAULT_MODELS[resolved_provider]
        )
        resolved_model = raw_model.strip()
        if not resolved_model:
            raise LLMConfigurationError("DATAWEAVER_LLM_MODEL must not be blank")

        key_variable = _API_KEY_VARIABLES[resolved_provider]
        raw_api_key = os.getenv(key_variable)
        api_key = raw_api_key.strip() if raw_api_key and raw_api_key.strip() else None
        if require_api_key and api_key is None:
            raise LLMConfigurationError(
                f"{key_variable} is required when using the {resolved_provider} provider"
            )

        return cls(
            provider=resolved_provider,
            model=resolved_model,
            api_key=api_key,
        )
