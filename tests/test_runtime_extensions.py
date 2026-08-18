"""Focused generated-runtime tests for plugins and PII masking."""

from __future__ import annotations

import ast
import hashlib
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Lock
import time
from typing import Any

import pandas as pd
import pytest
from pydantic import ValidationError

from dataweaver.engine import CodeGenerator
from dataweaver.plugins import PluginExecutionError, TransformPlugin
from dataweaver.schemas import PipelineSpec, TransformStep
from dataweaver.security import DataMasker
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_mock_data,
    generate_multi_source_mock_data,
    write_dataframe_fixture,
)


def _single_spec(transform: dict[str, Any]) -> PipelineSpec:
    """Build one strict CSV pipeline around a focused transform."""
    return PipelineSpec.model_validate(
        {
            "name": "runtime_extension",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [transform],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )


def _write_plugin(directory: Path, *, invalid_return: bool = False) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    result = (
        "        return ['not', 'a', 'dataframe']\n"
        if invalid_return
        else (
            "        dataframe['score'] = dataframe['id'] * self.factor\n"
            "        return dataframe\n"
        )
    )
    source = (
        "import pandas as pd\n"
        "from dataweaver.plugins import TransformPlugin\n\n"
        "class ScorePlugin(TransformPlugin):\n"
        "    name = 'score'\n\n"
        "    def configure(self, params):\n"
        "        self.factor = params['factor']\n"
        "        params['factor'] = -1\n\n"
        "    def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:\n" + result
    )
    (directory / "score.py").write_text(source, encoding="utf-8")


def _run_plugin_script(
    script: Path,
    source: Path,
    sink: Path,
    plugin_directory: Path,
) -> subprocess.CompletedProcess[str]:
    runner = (
        "import importlib.util,sys; "
        "s=importlib.util.spec_from_file_location('pipeline',sys.argv[1]); "
        "m=importlib.util.module_from_spec(s); s.loader.exec_module(m); "
        "m.SOURCE_PATH=sys.argv[2]; m.SINK_PATH=sys.argv[3]; "
        "m.PLUGIN_DIRECTORY=sys.argv[4]; raise SystemExit(m.run_pipeline())"
    )
    return subprocess.run(
        [
            sys.executable,
            "-c",
            runner,
            str(script),
            str(source),
            str(sink),
            str(plugin_directory),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def test_plugin_schema_rejects_invalid_names_and_recursive_non_json_values() -> None:
    invalid_params: list[object] = [
        [],
        {"bad": (1, 2)},
        {"bad": {1, 2}},
        {"bad": float("nan")},
        {1: "bad-key"},
        {"bad": object()},
    ]
    cyclic: dict[str, object] = {}
    cyclic["self"] = cyclic
    invalid_params.append(cyclic)

    with pytest.raises(ValidationError, match="must match"):
        TransformStep.model_validate(
            {"type": "plugin", "name": "Invalid Name", "params": {}}
        )
    for params in invalid_params:
        with pytest.raises(ValidationError):
            TransformStep.model_validate(
                {"type": "plugin", "name": "valid_name", "params": params}
            )

    step = TransformStep.model_validate(
        {
            "type": "plugin",
            "name": "valid_name",
            "params": {
                "nested": {"values": [None, True, "text", 1, 1.5]},
            },
        }
    )
    assert step.params["nested"]["values"][-1] == 1.5


def test_generated_plugin_pipeline_loads_installed_package_base_plugin(
    tmp_path: Path,
) -> None:
    plugin_directory = tmp_path / "plugins"
    _write_plugin(plugin_directory)
    source = tmp_path / "source.csv"
    sink = tmp_path / "sink.csv"
    script = tmp_path / "pipeline.py"
    pd.DataFrame({"id": [2, 3]}).to_csv(source, index=False)
    spec = _single_spec({"type": "plugin", "name": "score", "params": {"factor": 4}})
    code = CodeGenerator().generate_code(spec)
    ast.parse(code)
    assert "from dataweaver" not in code
    assert "import dataweaver" not in code
    script.write_text(code, encoding="utf-8")

    completed = _run_plugin_script(script, source, sink, plugin_directory)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert pd.read_csv(sink)["score"].tolist() == [8, 12]


def test_generated_plugin_errors_include_name_and_directory(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    sink = tmp_path / "sink.csv"
    script = tmp_path / "pipeline.py"
    plugin_directory = tmp_path / "empty-plugins"
    plugin_directory.mkdir()
    pd.DataFrame({"id": [1]}).to_csv(source, index=False)
    CodeGenerator().generate_file(
        _single_spec({"type": "plugin", "name": "missing", "params": {}}),
        script,
    )

    completed = _run_plugin_script(script, source, sink, plugin_directory)

    assert completed.returncode == 1
    assert "Plugin 'missing' was not found" in completed.stdout
    assert str(plugin_directory) in completed.stdout


def test_generated_plugin_rejects_non_dataframe_results(tmp_path: Path) -> None:
    plugin_directory = tmp_path / "plugins"
    _write_plugin(plugin_directory, invalid_return=True)
    source = tmp_path / "source.csv"
    sink = tmp_path / "sink.csv"
    script = tmp_path / "pipeline.py"
    pd.DataFrame({"id": [1]}).to_csv(source, index=False)
    CodeGenerator().generate_file(
        _single_spec({"type": "plugin", "name": "score", "params": {"factor": 2}}),
        script,
    )

    completed = _run_plugin_script(script, source, sink, plugin_directory)

    assert completed.returncode == 1
    assert "returned list; expected pandas DataFrame" in completed.stdout
    assert str(plugin_directory) in completed.stdout


def test_mock_oracle_executes_actual_plugins_with_directory_and_registry_injection(
    tmp_path: Path,
) -> None:
    plugin_directory = tmp_path / "plugins"
    _write_plugin(plugin_directory)
    spec = _single_spec({"type": "plugin", "name": "score", "params": {"factor": 3}})

    input_df, directory_expected = generate_mock_data(
        spec, plugin_directory=plugin_directory
    )
    assert directory_expected["score"].tolist() == (input_df["id"] * 3).tolist()

    class InjectedScore(TransformPlugin):
        name = "score"

        def configure(self, params: dict[str, Any]) -> None:
            self.factor = params["factor"] + 1

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            dataframe["score"] = dataframe["id"] * self.factor
            return dataframe

    _, registry_expected = generate_mock_data(
        spec, plugin_registry={"score": InjectedScore()}
    )
    assert registry_expected["score"].tolist() == (input_df["id"] * 4).tolist()


def test_multi_source_mock_registry_accepts_noncopyable_plugin_state() -> None:
    class LockingScore(TransformPlugin):
        name = "locking_score"
        invocations = 0

        def __init__(self) -> None:
            self.lock = Lock()
            self.factor = 1

        def configure(self, params: dict[str, Any]) -> None:
            self.factor = params["factor"]

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            type(self).invocations += 1
            with self.lock:
                dataframe["score"] = dataframe["id"] * self.factor
                dataframe["plugin_invocation"] = type(self).invocations
            return dataframe

    spec = PipelineSpec.model_validate(
        {
            "name": "multi_source_plugin",
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                {"type": "csv", "path": "secondary.csv"},
            ],
            "transforms": [
                {
                    "type": "join",
                    "source": "secondary.csv",
                    "on": "id",
                    "how": "inner",
                },
                {
                    "type": "plugin",
                    "name": "locking_score",
                    "params": {"factor": 3},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    result = generate_multi_source_mock_data(
        spec,
        plugin_registry={"locking_score": LockingScore()},
    )

    assert result.expected["score"].tolist() == (
        result.expected["id"] * 3
    ).tolist()
    assert result.expected["plugin_invocation"].tolist() == [1] * len(
        result.expected
    )
    assert LockingScore.invocations == 1


def test_multi_source_mock_rejects_plugin_before_join_without_execution() -> None:
    class StatefulPlugin(TransformPlugin):
        name = "stateful"
        invocations = 0

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            type(self).invocations += 1
            return dataframe

    spec = PipelineSpec.model_validate(
        {
            "name": "plugin_before_join",
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                {"type": "csv", "path": "secondary.csv"},
            ],
            "transforms": [
                {"type": "plugin", "name": "stateful", "params": {}},
                {
                    "type": "join",
                    "source": "secondary.csv",
                    "on": "id",
                    "how": "outer",
                },
                {
                    "type": "join",
                    "source": "secondary.csv",
                    "on": "account_id",
                    "how": "inner",
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    with pytest.raises(ValueError, match="plugin step 1 precedes the final join"):
        generate_multi_source_mock_data(
            spec,
            plugin_registry={"stateful": StatefulPlugin()},
        )

    assert StatefulPlugin.invocations == 0


@pytest.mark.parametrize(
    "source_payload",
    [
        {"source": {"type": "csv", "path": "primary.csv"}},
        {
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                {"type": "csv", "path": "secondary.csv"},
            ]
        },
    ],
)
def test_mock_oracle_rejects_quality_after_plugin_without_execution(
    source_payload: dict[str, Any],
) -> None:
    class StatefulPlugin(TransformPlugin):
        name = "stateful"
        invocations = 0

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            type(self).invocations += 1
            dataframe["plugin_invocation"] = type(self).invocations
            return dataframe

    spec = PipelineSpec.model_validate(
        {
            "name": "plugin_before_quality",
            **source_payload,
            "transforms": [
                {"type": "plugin", "name": "stateful", "params": {}},
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"max": 2},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    generator = (
        generate_mock_data
        if spec.source is not None
        else generate_multi_source_mock_data
    )

    with pytest.raises(ValueError, match="quality_check step 2 follows plugin step 1"):
        generator(spec, plugin_registry={"stateful": StatefulPlugin()})

    assert StatefulPlugin.invocations == 0


def test_mock_oracle_plugin_errors_include_directory_context(tmp_path: Path) -> None:
    plugin_directory = tmp_path / "plugins"
    _write_plugin(plugin_directory, invalid_return=True)
    spec = _single_spec({"type": "plugin", "name": "score", "params": {"factor": 3}})

    with pytest.raises(PluginExecutionError) as error:
        generate_mock_data(spec, plugin_directory=plugin_directory)

    assert "returned list; expected pandas DataFrame" in str(error.value)
    assert str(plugin_directory) in str(error.value)


def test_generated_plugin_pytest_uses_injected_directory_end_to_end(
    tmp_path: Path,
) -> None:
    plugin_directory = tmp_path / "plugins"
    _write_plugin(plugin_directory)
    spec = _single_spec({"type": "plugin", "name": "score", "params": {"factor": 5}})
    names = artifact_names_for_spec(spec)
    input_df, expected_df = generate_mock_data(spec, plugin_directory=plugin_directory)
    write_dataframe_fixture(input_df, tmp_path / names["mock_input"], spec.source)
    write_dataframe_fixture(expected_df, tmp_path / names["mock_expected"], spec.sink)
    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(
        spec,
        tmp_path / names["test"],
        plugin_directory=plugin_directory,
    )

    environment = os.environ.copy()
    workspace = str(Path(__file__).resolve().parents[1])
    environment["PYTHONPATH"] = os.pathsep.join(
        part for part in [workspace, environment.get("PYTHONPATH", "")] if part
    )
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", names["test"], "-q", "-p", "no:cacheprovider"],
        cwd=tmp_path,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout


def test_mask_schema_requires_unique_columns_and_supported_strategy() -> None:
    for transform in [
        {"type": "mask_pii", "columns": [], "strategy": "partial"},
        {"type": "mask_pii", "columns": ["email", "email"], "strategy": "full"},
        {"type": "mask_pii", "columns": ["email"], "strategy": "redact"},
    ]:
        with pytest.raises(ValidationError):
            TransformStep.model_validate(transform)


@pytest.mark.parametrize("strategy", ["partial", "full", "hash"])
def test_generated_masking_matches_datamasker_exactly(
    tmp_path: Path,
    strategy: str,
) -> None:
    source = tmp_path / f"source-{strategy}.parquet"
    sink = tmp_path / f"sink-{strategy}.parquet"
    values = pd.Series(
        [
            None,
            pd.NA,
            float("nan"),
            "alice@example.com",
            "+1 (212) 555-0198",
            "123-45-6789",
            "4111 1111 1111 1111",
            "ordinary text",
            42,
        ],
        dtype=object,
    )
    original = pd.DataFrame({"secret": values, "other": range(len(values))})
    spec = PipelineSpec.model_validate(
        {
            "name": f"mask_{strategy}",
            "source": {"type": "csv", "path": str(source)},
            "transforms": [
                {"type": "mask_pii", "columns": ["secret"], "strategy": strategy}
            ],
            "sink": {"type": "csv", "path": str(sink)},
        }
    )
    expected = DataMasker.mask_column(original, "secret", strategy)
    namespace: dict[str, Any] = {"__name__": "generated_mask_pipeline"}
    exec(CodeGenerator().generate_code(spec), namespace)
    written: list[pd.DataFrame] = []
    namespace["read_source"] = lambda: original.copy(deep=True)
    namespace["write_sink"] = lambda dataframe: written.append(
        dataframe.copy(deep=True)
    )

    return_code = namespace["run_pipeline"]()

    assert return_code == 0
    assert len(written) == 1
    actual = written[0]
    pd.testing.assert_frame_equal(actual, expected)
    pd.testing.assert_frame_equal(
        original,
        pd.DataFrame({"secret": values, "other": range(len(values))}),
    )
    if strategy == "partial":
        assert actual["secret"].iloc[3:8].tolist() == [
            "a***@example.com",
            "***-***-0198",
            "***-**-6789",
            "****-****-****-1111",
            "***",
        ]
    if strategy == "hash":
        assert (
            actual.loc[3, "secret"] == hashlib.sha256(b"alice@example.com").hexdigest()
        )


def test_ordinary_generated_pipeline_contains_no_plugin_or_dataweaver_import() -> None:
    code = CodeGenerator().generate_code(
        _single_spec({"type": "add_column", "name": "loaded", "value": True})
    )

    assert "from dataweaver" not in code
    assert "import dataweaver" not in code
    assert "import importlib.util" not in code
    assert "PLUGIN_DIRECTORY" not in code



def test_plugin_module_identity_matches_mock_oracle_and_generated_runtime(
    tmp_path: Path,
) -> None:
    """Keep observable plugin module identity stable across both loaders."""
    plugin_directory = tmp_path / "plugins"
    plugin_directory.mkdir()
    (plugin_directory / "identity.py").write_text(
        "import pandas as pd\n"
        "from dataweaver.plugins import TransformPlugin\n\n"
        "class IdentityPlugin(TransformPlugin):\n"
        "    name = 'identity'\n\n"
        "    def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:\n"
        "        dataframe['plugin_module'] = self.__class__.__module__\n"
        "        return dataframe\n",
        encoding="utf-8",
    )
    spec = _single_spec({"type": "plugin", "name": "identity", "params": {}})
    input_df, expected = generate_mock_data(spec, plugin_directory=plugin_directory)
    source = tmp_path / "source.csv"
    sink = tmp_path / "sink.csv"
    script = tmp_path / "pipeline.py"
    input_df.to_csv(source, index=False)
    CodeGenerator().generate_file(spec, script)

    completed = _run_plugin_script(script, source, sink, plugin_directory)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_csv(sink)
    pd.testing.assert_frame_equal(actual, expected)
    assert expected["plugin_module"].str.startswith("_dataweaver_plugin_identity_").all()



def test_generated_plugin_timeout_kills_descendants_and_removes_output(
    tmp_path: Path,
) -> None:
    """Contain generated-execution descendants and always remove partial output."""
    marker = tmp_path / "delayed-descendant-marker.txt"
    temporary_path: Path
    with TemporaryDirectory(prefix="generated-timeout-", dir=tmp_path) as directory_text:
        temporary_path = Path(directory_text)
        plugin_directory = temporary_path / "plugins"
        plugin_directory.mkdir()
        sentinel = temporary_path / "oracle-completed.txt"
        output = temporary_path / "mock_output.csv"
        child_code = (
            "import pathlib,sys,time; time.sleep(2); "
            "pathlib.Path(sys.argv[1]).write_text('survived', encoding='utf-8')"
        )
        (plugin_directory / "timeout_plugin.py").write_text(
            "from pathlib import Path\n"
            "import subprocess\n"
            "import sys\n"
            "import time\n"
            "from dataweaver.plugins import TransformPlugin\n\n"
            "class TimeoutPlugin(TransformPlugin):\n"
            "    name = 'timeout_plugin'\n"
            "    def transform(self, dataframe):\n"
            f"        sentinel = Path({str(sentinel)!r})\n"
            "        if not sentinel.exists():\n"
            "            sentinel.write_text('oracle', encoding='utf-8')\n"
            "            return dataframe\n"
            f"        dataframe.to_csv(Path({str(output)!r}), index=False)\n"
            f"        subprocess.Popen([sys.executable, '-c', {child_code!r}, {str(marker)!r}], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
            "        time.sleep(30)\n"
            "        return dataframe\n",
            encoding="utf-8",
        )
        spec = _single_spec(
            {"type": "plugin", "name": "timeout_plugin", "params": {}}
        )
        names = artifact_names_for_spec(spec)
        input_df, expected_df = generate_mock_data(
            spec,
            plugin_directory=plugin_directory,
        )
        assert sentinel.is_file()
        write_dataframe_fixture(
            input_df,
            temporary_path / names["mock_input"],
            spec.source,
        )
        write_dataframe_fixture(
            expected_df,
            temporary_path / names["mock_expected"],
            spec.sink,
        )
        CodeGenerator().generate_file(spec, temporary_path / "generated_pipeline.py")
        PipelineTestGenerator().generate_file(
            spec,
            temporary_path / names["test"],
            plugin_directory=plugin_directory,
        )
        environment = os.environ.copy()
        workspace = str(Path(__file__).resolve().parents[1])
        environment["PYTHONPATH"] = os.pathsep.join(
            part for part in [workspace, environment.get("PYTHONPATH", "")] if part
        )
        environment["DATAWEAVER_GENERATED_TEST_TIMEOUT"] = "0.5"
        started = time.monotonic()

        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                names["test"],
                "-q",
                "-p",
                "no:cacheprovider",
            ],
            cwd=temporary_path,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
            timeout=20,
        )

        assert completed.returncode != 0
        assert time.monotonic() - started < 18
        assert not output.exists()
        time.sleep(2.5)
        assert not marker.exists()
    assert not temporary_path.exists()
