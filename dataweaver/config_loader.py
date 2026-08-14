"""Safe discovery and loading of DataWeaver YAML configuration files."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

import yaml

_CONFIG_FILENAMES = ("dataweaver.yaml", ".dataweaver.yaml")
_ALLOWED_FIELDS = frozenset({"provider", "model", "base_url", "api_key_env"})
_ENVIRONMENT_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ConfigFileError(ValueError):
    """Raised when a DataWeaver configuration file is unsafe or invalid."""


@dataclass(frozen=True, slots=True)
class FileConfig:
    """Validated non-secret values loaded from a DataWeaver YAML file."""

    provider: str | None = None
    model: str | None = None
    base_url: str | None = None
    api_key_env: str | None = None
    path: Path | None = None


def find_config_file(directory: str | Path | None = None) -> Path | None:
    """Return the first supported configuration file in a directory."""
    root = Path.cwd() if directory is None else Path(directory)
    for filename in _CONFIG_FILENAMES:
        candidate = root / filename
        if candidate.is_file():
            return candidate
    return None


def _optional_string(
    payload: dict[str, Any],
    field_name: str,
    *,
    path: Path,
    allow_blank: bool = False,
) -> str | None:
    value = payload.get(field_name)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ConfigFileError(
            f"{path}: '{field_name}' must be a string or null"
        )
    normalized = value.strip()
    if not normalized:
        if allow_blank:
            return None
        raise ConfigFileError(f"{path}: '{field_name}' must not be blank")
    return normalized


def load_config(directory: str | Path | None = None) -> FileConfig | None:
    """Load and validate dataweaver.yaml or .dataweaver.yaml when present."""
    path = find_config_file(directory)
    if path is None:
        return None

    try:
        with path.open("r", encoding="utf-8") as config_file:
            payload = yaml.safe_load(config_file)
    except yaml.YAMLError as exc:
        raise ConfigFileError(f"Could not parse {path}: {exc}") from exc
    except (OSError, UnicodeError) as exc:
        raise ConfigFileError(f"Could not read {path}: {exc}") from exc

    if payload is None:
        payload = {}
    if not isinstance(payload, dict):
        raise ConfigFileError(f"{path}: configuration must be a YAML mapping")
    if not all(isinstance(key, str) for key in payload):
        raise ConfigFileError(f"{path}: configuration keys must be strings")

    normalized_secret_fields = {
        key.lower().replace("_", "").replace("-", "") for key in payload
    }
    if {"apikey", "llmapikey"} & normalized_secret_fields:
        raise ConfigFileError(
            f"{path}: plaintext API keys are forbidden; use 'api_key_env' to "
            "reference an environment variable"
        )

    unknown_fields = set(payload) - _ALLOWED_FIELDS
    if unknown_fields:
        fields = ", ".join(sorted(unknown_fields))
        raise ConfigFileError(f"{path}: unknown configuration field(s): {fields}")

    provider = _optional_string(payload, "provider", path=path)
    model = _optional_string(payload, "model", path=path)
    base_url = _optional_string(
        payload,
        "base_url",
        path=path,
        allow_blank=True,
    )
    api_key_env = _optional_string(payload, "api_key_env", path=path)
    if api_key_env is not None and not _ENVIRONMENT_NAME.fullmatch(api_key_env):
        raise ConfigFileError(
            f"{path}: 'api_key_env' must be a valid environment variable name"
        )

    return FileConfig(
        provider=provider,
        model=model,
        base_url=base_url,
        api_key_env=api_key_env,
        path=path,
    )
