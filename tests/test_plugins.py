"""Tests for standalone trusted-local-code transform plugins."""

from __future__ import annotations

from pathlib import Path
import textwrap
from typing import Any

import pandas as pd
import pytest

from dataweaver.plugins import (
    PluginExecutionError,
    PluginLoadError,
    PluginNotFoundError,
    TransformPlugin,
    default_plugin_directory,
    discover_plugins,
    execute_plugin,
    get_plugin,
)
from dataweaver.plugins.examples import ScoreCalculatorPlugin


def _write_plugin(directory: Path, filename: str, body: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / filename
    path.write_text(textwrap.dedent(body), encoding="utf-8")
    return path


def _plugin_source(class_name: str, name: str) -> str:
    return f"""
        import pandas as pd
        from dataweaver.plugins.base import TransformPlugin

        class {class_name}(TransformPlugin):
            name = {name!r}

            def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
                dataframe[{name!r}] = True
                return dataframe
    """


def test_base_class_and_incomplete_subclass_are_abstract() -> None:
    with pytest.raises(TypeError):
        TransformPlugin()

    class MissingTransform(TransformPlugin):
        name = "missing_transform"

    with pytest.raises(TypeError):
        MissingTransform()


def test_default_configure_preserves_the_required_interface() -> None:
    class IdentityPlugin(TransformPlugin):
        name = "identity"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            return dataframe

    plugin = IdentityPlugin()
    assert plugin.configure({"unused": True}) is None
    frame = pd.DataFrame({"value": [1]})
    assert plugin.transform(frame) is frame


def test_discovery_is_sorted_ignores_private_files_and_executes_local_code(
    tmp_path: Path,
) -> None:
    plugin_dir = tmp_path / "plugins"
    marker = tmp_path / "imports.txt"
    _write_plugin(
        plugin_dir,
        "b_plugin.py",
        f"""
        from pathlib import Path
        Path({str(marker)!r}).open("a", encoding="utf-8").write("b")
        {_plugin_source("BetaPlugin", "beta")}
        """,
    )
    _write_plugin(
        plugin_dir,
        "a_plugin.py",
        f"""
        from pathlib import Path
        Path({str(marker)!r}).open("a", encoding="utf-8").write("a")
        {_plugin_source("AlphaPlugin", "alpha")}
        """,
    )
    _write_plugin(plugin_dir, "_private.py", "raise RuntimeError('must be ignored')")
    _write_plugin(plugin_dir, "__init__.py", "raise RuntimeError('must be ignored')")
    (plugin_dir / "notes.txt").write_text(
        "raise RuntimeError('must be ignored')",
        encoding="utf-8",
    )

    registry = discover_plugins(plugin_dir)

    assert list(registry) == ["alpha", "beta"]
    assert marker.read_text(encoding="utf-8") == "ab"
    assert all(isinstance(plugin, TransformPlugin) for plugin in registry.values())


def test_discovery_instantiates_each_concrete_class_once(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "plugins"
    marker = tmp_path / "instances.txt"
    _write_plugin(
        plugin_dir,
        "multiple.py",
        f"""
        from pathlib import Path
        import pandas as pd
        from dataweaver.plugins.base import TransformPlugin

        class FirstPlugin(TransformPlugin):
            name = "first"

            def __init__(self):
                Path({str(marker)!r}).open("a", encoding="utf-8").write("1")

            def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
                return dataframe

        class SecondPlugin(TransformPlugin):
            name = "second"

            def __init__(self):
                Path({str(marker)!r}).open("a", encoding="utf-8").write("2")

            def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
                return dataframe
        """,
    )

    registry = discover_plugins(plugin_dir)

    assert list(registry) == ["first", "second"]
    assert marker.read_text(encoding="utf-8") == "12"


def test_execution_passes_params_uses_a_copy_and_validates_result() -> None:
    class ConfigurablePlugin(TransformPlugin):
        name = "configurable"

        def __init__(self) -> None:
            self.params: dict[str, Any] = {}

        def configure(self, params: dict[str, Any]) -> None:
            self.params = params
            params["mutated_by_plugin"] = True

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            dataframe["result"] = dataframe["value"] * self.params["factor"]
            return dataframe

    plugin = ConfigurablePlugin()
    registry = {plugin.name: plugin}
    original = pd.DataFrame({"value": [2, 3]})
    params = {"factor": 4}

    result = execute_plugin(
        "configurable",
        original,
        params,
        registry=registry,
    )

    pd.testing.assert_frame_equal(original, pd.DataFrame({"value": [2, 3]}))
    pd.testing.assert_frame_equal(
        result,
        pd.DataFrame({"value": [2, 3], "result": [8, 12]}),
    )
    assert params == {"factor": 4}
    assert plugin.params == {"factor": 4, "mutated_by_plugin": True}


def test_registry_injection_does_not_discover_the_default_directory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    default_dir = default_plugin_directory()
    marker = tmp_path / "unexpected-import.txt"
    _write_plugin(
        default_dir,
        "unexpected.py",
        f"""
        from pathlib import Path
        Path({str(marker)!r}).write_text("executed", encoding="utf-8")
        {_plugin_source("UnexpectedPlugin", "unexpected")}
        """,
    )

    class InjectedPlugin(TransformPlugin):
        name = "injected"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            return dataframe

    plugin = InjectedPlugin()

    assert get_plugin("injected", registry={"injected": plugin}) is plugin
    assert not marker.exists()


def test_default_directory_is_resolved_at_call_time(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    plugin_dir = tmp_path / ".dataweaver" / "plugins"
    _write_plugin(plugin_dir, "home_plugin.py", _plugin_source("HomePlugin", "home"))

    assert list(discover_plugins()) == ["home"]


def test_duplicate_names_are_rejected_deterministically_and_atomically(
    tmp_path: Path,
) -> None:
    plugin_dir = tmp_path / "plugins"
    first = _write_plugin(
        plugin_dir,
        "a_first.py",
        _plugin_source("FirstPlugin", "duplicate"),
    )
    second = _write_plugin(
        plugin_dir,
        "b_second.py",
        _plugin_source("SecondPlugin", "duplicate"),
    )
    target: dict[str, TransformPlugin] = {}

    with pytest.raises(PluginLoadError) as error:
        discover_plugins(plugin_dir, target)

    message = str(error.value)
    assert "Duplicate plugin name 'duplicate'" in message
    assert message.index(str(first)) < message.index(str(second))
    assert target == {}


@pytest.mark.parametrize(
    ("filename", "source", "message"),
    [
        ("syntax.py", "def broken(:\n", "SyntaxError"),
        ("import_failure.py", "raise RuntimeError('import boom')\n", "import boom"),
    ],
)
def test_import_failures_are_contextual(
    tmp_path: Path,
    filename: str,
    source: str,
    message: str,
) -> None:
    plugin_dir = tmp_path / "plugins"
    path = _write_plugin(plugin_dir, filename, source)

    with pytest.raises(PluginLoadError) as error:
        discover_plugins(plugin_dir)

    assert str(path) in str(error.value)
    assert message in str(error.value)


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (
            """
            from dataweaver.plugins.base import TransformPlugin
            class AbstractPlugin(TransformPlugin):
                name = "abstract"
            """,
            "is abstract",
        ),
        ("class NotAPlugin: pass", "does not define a TransformPlugin subclass"),
        (
            """
            import pandas as pd
            from dataweaver.plugins.base import TransformPlugin
            class InvalidNamePlugin(TransformPlugin):
                name = "Invalid Name"
                def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
                    return dataframe
            """,
            "must match",
        ),
        (
            """
            import pandas as pd
            from dataweaver.plugins.base import TransformPlugin
            class ConstructorPlugin(TransformPlugin):
                name = "constructor"
                def __init__(self, required):
                    self.required = required
                def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
                    return dataframe
            """,
            "Could not instantiate",
        ),
    ],
)
def test_malformed_plugins_fail_clearly(
    tmp_path: Path,
    source: str,
    message: str,
) -> None:
    plugin_dir = tmp_path / "plugins"
    _write_plugin(plugin_dir, "malformed.py", source)

    with pytest.raises(PluginLoadError, match=message):
        discover_plugins(plugin_dir)


def test_duplicate_against_injected_registry_is_rejected(tmp_path: Path) -> None:
    class ExistingPlugin(TransformPlugin):
        name = "existing"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            return dataframe

    plugin_dir = tmp_path / "plugins"
    _write_plugin(
        plugin_dir,
        "duplicate.py",
        _plugin_source("DuplicatePlugin", "existing"),
    )
    existing = ExistingPlugin()
    registry = {"existing": existing}

    with pytest.raises(PluginLoadError, match="Duplicate plugin name 'existing'"):
        discover_plugins(plugin_dir, registry)

    assert registry == {"existing": existing}


def test_non_dataframe_return_and_input_fail_clearly() -> None:
    class InvalidReturnPlugin(TransformPlugin):
        name = "invalid_return"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            return [1, 2]  # type: ignore[return-value]

    registry = {"invalid_return": InvalidReturnPlugin()}

    with pytest.raises(
        PluginExecutionError,
        match="invalid_return.*returned list.*expected pandas DataFrame",
    ):
        execute_plugin("invalid_return", pd.DataFrame(), registry=registry)
    with pytest.raises(TypeError, match="input must be a pandas DataFrame"):
        execute_plugin("invalid_return", object(), registry=registry)  # type: ignore[arg-type]


def test_missing_lookup_identifies_name_and_directory(tmp_path: Path) -> None:
    plugin_dir = tmp_path / "plugins"

    with pytest.raises(PluginNotFoundError) as error:
        get_plugin("missing_plugin", plugin_directory=plugin_dir)

    assert "'missing_plugin'" in str(error.value)
    assert str(plugin_dir) in str(error.value)


@pytest.mark.parametrize(
    "params",
    [
        [],
        {"bad": {1, 2}},
        {"bad": float("nan")},
        {1: "non-string key"},
    ],
)
def test_execution_rejects_non_json_params(params: Any) -> None:
    class IdentityPlugin(TransformPlugin):
        name = "identity"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            return dataframe

    with pytest.raises(PluginExecutionError, match="Plugin params"):
        execute_plugin(
            "identity",
            pd.DataFrame(),
            params,
            registry={"identity": IdentityPlugin()},
        )


def test_score_calculator_adds_score_only_with_required_columns() -> None:
    plugin = ScoreCalculatorPlugin()
    complete = pd.DataFrame({"value": [10, 4], "weight": [0.5, 2.0]})
    incomplete = pd.DataFrame({"value": [10, 4]})

    scored = plugin.transform(complete)
    unchanged = plugin.transform(incomplete)

    pd.testing.assert_frame_equal(
        scored,
        pd.DataFrame(
            {"value": [10, 4], "weight": [0.5, 2.0], "score": [5.0, 8.0]}
        ),
    )
    pd.testing.assert_frame_equal(unchanged, incomplete)
    assert "score" not in incomplete.columns
