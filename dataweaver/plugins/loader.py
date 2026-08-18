"""Deterministic discovery and execution of trusted local plugins."""

from __future__ import annotations

from collections.abc import MutableMapping
import hashlib
import importlib.util
import inspect
import math
from pathlib import Path
import re
import sys
from types import ModuleType
from typing import Any

import pandas as pd

from dataweaver.plugins.base import TransformPlugin

_PLUGIN_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


class PluginError(ValueError):
    """Base error for plugin discovery, lookup, and execution failures."""


class PluginLoadError(PluginError):
    """Raised when a local plugin module or class cannot be loaded."""


class PluginNotFoundError(PluginError):
    """Raised when an exact plugin name is absent from the registry."""


class PluginExecutionError(PluginError):
    """Raised when plugin configuration or transformation fails."""


def default_plugin_directory() -> Path:
    """Return the default trusted-local-code plugin directory."""
    return Path.home() / ".dataweaver" / "plugins"


def discover_plugins(
    plugin_directory: str | Path | None = None,
    registry: MutableMapping[str, TransformPlugin] | None = None,
) -> MutableMapping[str, TransformPlugin]:
    """Discover concrete plugins in sorted files and add them to a registry."""
    directory = _resolve_directory(plugin_directory)
    target = {} if registry is None else registry
    _validate_registry(target)

    if not directory.exists():
        return target
    if not directory.is_dir():
        raise PluginLoadError(f"Plugin path is not a directory: {directory}")

    pending: list[tuple[str, TransformPlugin, Path, str]] = []
    origins: dict[str, str] = {
        name: f"injected registry entry {type(plugin).__name__}"
        for name, plugin in target.items()
    }
    candidates = sorted(
        path
        for path in directory.iterdir()
        if path.is_file()
        and path.suffix == ".py"
        and not path.name.startswith("_")
    )
    for path in candidates:
        module = _import_module(path)
        classes = _plugin_classes(module, path)
        for plugin_class in classes:
            if inspect.isabstract(plugin_class):
                raise PluginLoadError(
                    f"Plugin class {plugin_class.__name__} in {path} is abstract"
                )
            try:
                plugin = plugin_class()
            except Exception as exc:
                raise PluginLoadError(
                    f"Could not instantiate plugin class {plugin_class.__name__} "
                    f"in {path}: {type(exc).__name__}: {exc}"
                ) from exc
            name = _plugin_name(plugin, path, plugin_class.__name__)
            origin = f"{path} ({plugin_class.__name__})"
            if name in origins:
                raise PluginLoadError(
                    f"Duplicate plugin name {name!r}: {origins[name]} and {origin}"
                )
            origins[name] = origin
            pending.append((name, plugin, path, plugin_class.__name__))

    for name, plugin, _, _ in pending:
        target[name] = plugin
    return target


def get_plugin(
    name: str,
    *,
    plugin_directory: str | Path | None = None,
    registry: MutableMapping[str, TransformPlugin] | None = None,
) -> TransformPlugin:
    """Return a plugin by exact name or raise a contextual lookup error."""
    _validate_name(name, context="Requested plugin name")
    directory = _resolve_directory(plugin_directory)
    if registry is None:
        available = discover_plugins(directory)
    else:
        _validate_registry(registry)
        available = registry
    try:
        return available[name]
    except KeyError as exc:
        raise PluginNotFoundError(
            f"Plugin {name!r} was not found in {directory}"
        ) from exc


def execute_plugin(
    name: str,
    dataframe: pd.DataFrame,
    params: dict[str, Any] | None = None,
    *,
    plugin_directory: str | Path | None = None,
    registry: MutableMapping[str, TransformPlugin] | None = None,
) -> pd.DataFrame:
    """Configure and run a plugin on a copy, validating its DataFrame result."""
    if not isinstance(dataframe, pd.DataFrame):
        raise TypeError(
            f"Plugin input must be a pandas DataFrame, got "
            f"{type(dataframe).__name__}"
        )
    configuration = {} if params is None else params
    _validate_json_object(configuration)
    plugin = get_plugin(
        name,
        plugin_directory=plugin_directory,
        registry=registry,
    )
    try:
        plugin.configure(_copy_json_value(configuration))
        result = plugin.transform(dataframe.copy(deep=True))
    except Exception as exc:
        raise PluginExecutionError(
            f"Plugin {name!r} failed: {type(exc).__name__}: {exc}"
        ) from exc
    if not isinstance(result, pd.DataFrame):
        raise PluginExecutionError(
            f"Plugin {name!r} returned {type(result).__name__}; "
            "expected pandas DataFrame"
        )
    return result


def _resolve_directory(plugin_directory: str | Path | None) -> Path:
    return (
        default_plugin_directory()
        if plugin_directory is None
        else Path(plugin_directory).expanduser()
    )


def _validate_registry(
    registry: MutableMapping[str, TransformPlugin],
) -> None:
    if not isinstance(registry, MutableMapping):
        raise TypeError("Plugin registry must be a mutable mapping")
    for name, plugin in registry.items():
        _validate_name(name, context="Registry plugin name")
        if not isinstance(plugin, TransformPlugin):
            raise TypeError(
                f"Registry entry {name!r} must be a TransformPlugin, got "
                f"{type(plugin).__name__}"
            )
        actual_name = _plugin_name(plugin, None, type(plugin).__name__)
        if actual_name != name:
            raise PluginLoadError(
                f"Registry key {name!r} does not match plugin name "
                f"{actual_name!r}"
            )


def _import_module(path: Path) -> ModuleType:
    digest = hashlib.sha256(str(path.resolve()).encode("utf-8")).hexdigest()[:16]
    module_name = f"_dataweaver_plugin_{path.stem}_{digest}"
    try:
        spec = importlib.util.spec_from_file_location(module_name, path)
        if spec is None or spec.loader is None:
            raise ImportError("no Python module loader is available")
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
    except Exception as exc:
        sys.modules.pop(module_name, None)
        raise PluginLoadError(
            f"Could not import plugin module {path}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    return module


def _plugin_classes(
    module: ModuleType,
    path: Path,
) -> list[type[TransformPlugin]]:
    classes: list[type[TransformPlugin]] = []
    seen: set[type[Any]] = set()
    for _, candidate in inspect.getmembers(module, inspect.isclass):
        if candidate in seen or candidate.__module__ != module.__name__:
            continue
        seen.add(candidate)
        if issubclass(candidate, TransformPlugin) and candidate is not TransformPlugin:
            classes.append(candidate)
    if not classes:
        raise PluginLoadError(
            f"Plugin module {path} does not define a TransformPlugin subclass"
        )
    return classes


def _plugin_name(
    plugin: TransformPlugin,
    path: Path | None,
    class_name: str,
) -> str:
    location = f" in {path}" if path is not None else ""
    try:
        name = plugin.name
    except Exception as exc:
        raise PluginLoadError(
            f"Could not read plugin name from {class_name}{location}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    _validate_name(name, context=f"Plugin name for {class_name}{location}")
    return name


def _validate_name(name: object, *, context: str) -> None:
    if not isinstance(name, str):
        raise PluginLoadError(
            f"{context} must be a string matching {_PLUGIN_NAME.pattern!r}"
        )
    if _PLUGIN_NAME.fullmatch(name) is None:
        raise PluginLoadError(
            f"{context} {name!r} must match {_PLUGIN_NAME.pattern!r}"
        )


def _validate_json_object(params: object) -> None:
    if not isinstance(params, dict):
        raise PluginExecutionError("Plugin params must be a JSON object")
    _validate_json_value(params, path="params", active=set())


def _validate_json_value(value: object, *, path: str, active: set[int]) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if math.isfinite(value):
            return
        raise PluginExecutionError(f"Plugin {path} must contain only finite numbers")
    if isinstance(value, (list, dict)):
        identity = id(value)
        if identity in active:
            raise PluginExecutionError(f"Plugin {path} must not contain cycles")
        active.add(identity)
        try:
            if isinstance(value, list):
                for index, item in enumerate(value):
                    _validate_json_value(
                        item,
                        path=f"{path}[{index}]",
                        active=active,
                    )
            else:
                for key, item in value.items():
                    if not isinstance(key, str):
                        raise PluginExecutionError(
                            f"Plugin {path} keys must be strings"
                        )
                    _validate_json_value(
                        item,
                        path=f"{path}.{key}",
                        active=active,
                    )
        finally:
            active.remove(identity)
        return
    raise PluginExecutionError(
        f"Plugin {path} contains non-JSON value {type(value).__name__}"
    )


def _copy_json_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _copy_json_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy_json_value(item) for item in value]
    return value
