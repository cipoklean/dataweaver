"""Focused integration tests for ordered multi-source pipelines."""

from __future__ import annotations

import ast
from pathlib import Path
import subprocess
import sys
from typing import Any

import pandas as pd
import pytest
from pydantic import ValidationError

from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_multi_source_mock_data,
    write_dataframe_fixture,
)


def _multi_spec(
    *,
    how: str = "inner",
    secondary: dict[str, Any] | None = None,
    transforms: list[dict[str, Any]] | None = None,
) -> PipelineSpec:
    """Build a strict two-source spec for focused integration tests."""
    secondary_config = secondary or {"type": "csv", "path": "secondary.csv"}
    return PipelineSpec.model_validate(
        {
            "name": "customer_orders",
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                secondary_config,
            ],
            "transforms": transforms
            or [
                {
                    "type": "join",
                    "source": secondary_config["path"],
                    "on": "id",
                    "how": how,
                }
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )


def _run_with_overrides(
    script: Path,
    primary: Path,
    secondary: Path,
    sink: Path,
) -> subprocess.CompletedProcess[str]:
    runner = (
        "import importlib.util, sys; "
        "s=importlib.util.spec_from_file_location('pipeline', sys.argv[1]); "
        "m=importlib.util.module_from_spec(s); s.loader.exec_module(m); "
        "m.SOURCE_PATHS=[sys.argv[2],sys.argv[3]]; m.SINK_PATH=sys.argv[4]; "
        "raise SystemExit(m.run_pipeline())"
    )
    return subprocess.run(
        [
            sys.executable,
            "-c",
            runner,
            str(script),
            str(primary),
            str(secondary),
            str(sink),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def test_source_modes_and_root_dumps_are_strictly_backward_compatible() -> None:
    legacy = PipelineSpec.model_validate(
        {
            "name": "legacy",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "add_column", "name": "loaded", "value": True}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    multi = _multi_spec()

    assert legacy.model_dump() == {
        "name": "legacy",
        "source": {"type": "csv", "path": "input.csv"},
        "transforms": [
            {
                "type": "add_column",
                "column": None,
                "operator": None,
                "value": True,
                "columns": None,
                "operation": None,
                "new_name": None,
                "aggregations": None,
                "alias": None,
                "old_value": None,
                "new_value": None,
                "target_type": None,
                "keep": None,
                "ascending": None,
                "name": "loaded",
                "check": None,
                "params": None,
            }
        ],
        "sink": {"type": "csv", "path": "output.csv"},
    }
    assert "sources" not in legacy.model_dump()
    assert "source" not in multi.model_dump()
    assert [source.path for source in multi.configured_sources()] == [
        "primary.csv",
        "secondary.csv",
    ]

    invalid_payloads = [
        {"name": "none", "sink": {"type": "csv", "path": "out.csv"}},
        {
            "name": "both",
            "source": {"type": "csv", "path": "one.csv"},
            "sources": [{"type": "csv", "path": "two.csv"}],
            "sink": {"type": "csv", "path": "out.csv"},
        },
        {
            "name": "empty",
            "sources": [],
            "sink": {"type": "csv", "path": "out.csv"},
        },
    ]
    for payload in invalid_payloads:
        with pytest.raises(ValidationError):
            PipelineSpec.model_validate(payload)


def test_source_paths_are_preserved_but_normalized_duplicates_are_rejected() -> None:
    with pytest.raises(ValidationError, match="unique.*normalized physical path"):
        PipelineSpec.model_validate(
            {
                "name": "duplicates",
                "sources": [
                    {"type": "csv", "path": "data.csv"},
                    {"type": "json", "path": "./data.csv", "orientation": "records"},
                ],
                "sink": {"type": "csv", "path": "output.csv"},
            }
        )

    spec = _multi_spec(
        secondary={"type": "csv", "path": "folder/../secondary.csv"},
        transforms=[
            {
                "type": "join",
                "source": "./secondary.csv",
                "on": "id",
                "how": "left",
            }
        ],
    )
    assert spec.sources is not None
    assert spec.sources[1].path == "folder/../secondary.csv"
    assert spec.transforms[0].source == "./secondary.csv"


def test_join_rejects_primary_and_undeclared_references() -> None:
    for source, message in [
        ("./primary.csv", "primary source"),
        ("missing.csv", "undeclared secondary"),
    ]:
        with pytest.raises(ValidationError, match=message):
            _multi_spec(
                transforms=[
                    {"type": "join", "source": source, "on": "id", "how": "inner"}
                ]
            )


def test_multi_source_mock_generation_supports_zero_row_quality_maximum() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "empty_multi_source",
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                {"type": "csv", "path": "secondary.csv"},
            ],
            "transforms": [
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"max": 0},
                }
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    result = generate_multi_source_mock_data(spec)

    assert [len(source.dataframe) for source in result.sources] == [0, 0]
    assert result.expected.empty


@pytest.mark.parametrize(
    ("how", "expected_ids"),
    [
        ("inner", [2, 3]),
        ("left", [1, 2, 3]),
        ("right", [2, 3, 4]),
        ("outer", [1, 2, 3, 4]),
    ],
)
def test_generated_runtime_executes_every_join_mode_in_order(
    tmp_path: Path,
    how: str,
    expected_ids: list[int],
) -> None:
    primary = tmp_path / "fixture-primary.csv"
    secondary = tmp_path / "fixture-secondary.csv"
    sink = tmp_path / "actual.csv"
    script = tmp_path / "pipeline.py"
    pd.DataFrame({"id": [1, 2, 3], "left_value": [10, 20, 30]}).to_csv(
        primary, index=False
    )
    pd.DataFrame({"id": [2, 3, 4], "right_value": [200, 300, 400]}).to_csv(
        secondary, index=False
    )
    CodeGenerator().generate_file(_multi_spec(how=how), script)

    completed = _run_with_overrides(script, primary, secondary, sink)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert pd.read_csv(sink)["id"].tolist() == expected_ids
    assert completed.stdout.count("Loaded 3 rows from") == 2
    assert f"Step 1 join: 3 -> {len(expected_ids)} rows" in completed.stdout


@pytest.mark.parametrize(
    ("io_type", "extra", "extension"),
    [
        ("csv", {}, ".csv"),
        ("excel", {"sheet_name": "Data"}, ".xlsx"),
        ("json", {"orientation": "records"}, ".json"),
        ("parquet", {}, ".parquet"),
        ("sqlite", {"table": "records"}, ".sqlite"),
    ],
)
def test_generated_runtime_reads_secondary_sources_in_all_formats(
    tmp_path: Path,
    io_type: str,
    extra: dict[str, str],
    extension: str,
) -> None:
    primary_path = tmp_path / "primary.csv"
    secondary_path = tmp_path / f"secondary{extension}"
    sink = tmp_path / f"result-{io_type}.csv"
    script = tmp_path / f"pipeline-{io_type}.py"
    spec = PipelineSpec.model_validate(
        {
            "name": f"join_{io_type}",
            "sources": [
                {"type": "csv", "path": str(primary_path)},
                {"type": io_type, "path": str(secondary_path), **extra},
            ],
            "transforms": [
                {
                    "type": "join",
                    "source": str(secondary_path),
                    "on": "id",
                    "how": "inner",
                }
            ],
            "sink": {"type": "csv", "path": str(sink)},
        }
    )
    assert spec.sources is not None
    pd.DataFrame({"id": [1, 2], "left": [10, 20]}).to_csv(primary_path, index=False)
    write_dataframe_fixture(
        pd.DataFrame({"id": [2, 3], "right": [200, 300]}),
        secondary_path,
        spec.sources[1],
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_csv(sink)
    assert actual.to_dict("records") == [{"id": 2, "left": 20, "right": 200}]


def test_missing_join_key_is_actionable_for_the_named_secondary(tmp_path: Path) -> None:
    primary = tmp_path / "primary.csv"
    secondary = tmp_path / "secondary.csv"
    sink = tmp_path / "output.csv"
    script = tmp_path / "pipeline.py"
    pd.DataFrame({"id": [1]}).to_csv(primary, index=False)
    pd.DataFrame({"other": [1]}).to_csv(secondary, index=False)
    CodeGenerator().generate_file(_multi_spec(), script)

    completed = _run_with_overrides(script, primary, secondary, sink)

    assert completed.returncode == 1
    assert "step 1 join source secondary.csv: missing column(s): id" in completed.stdout
    assert not sink.exists()


def test_mock_generation_is_ordered_deterministic_and_exercises_unmatched_keys() -> (
    None
):
    spec = _multi_spec(how="outer")

    first = generate_multi_source_mock_data(spec)
    second = generate_multi_source_mock_data(spec)

    assert [source.artifact_name for source in first.sources] == [
        "mock_input_1.csv",
        "mock_input_2.csv",
    ]
    for left, right in zip(first.sources, second.sources):
        pd.testing.assert_frame_equal(left.dataframe, right.dataframe)
    primary_ids = set(first.sources[0].dataframe["id"])
    secondary_ids = set(first.sources[1].dataframe["id"])
    assert primary_ids & secondary_ids
    assert primary_ids - secondary_ids
    assert secondary_ids - primary_ids
    assert set(first.expected["id"]) == primary_ids | secondary_ids


def test_mock_generation_uses_join_key_domain_after_ordered_transforms() -> None:
    spec = _multi_spec(
        how="outer",
        transforms=[
            {
                "type": "string_operation",
                "column": "customer_name",
                "operation": "lower",
                "alias": "normalized_name",
            },
            {
                "type": "join",
                "source": "secondary.csv",
                "on": "normalized_name",
                "how": "outer",
            },
        ],
    )

    result = generate_multi_source_mock_data(spec)

    primary_keys = set(
        result.sources[0].dataframe["customer_name"].str.lower().dropna()
    )
    secondary_keys = set(result.sources[1].dataframe["normalized_name"].dropna())
    assert primary_keys & secondary_keys
    assert primary_keys - secondary_keys
    assert secondary_keys - primary_keys
    assert set(result.expected["normalized_name"].dropna()) == (
        primary_keys | secondary_keys
    )


def test_mock_generation_preserves_boolean_csv_keys_after_cast_round_trip(
    tmp_path: Path,
) -> None:
    spec = _multi_spec(
        transforms=[
            {"type": "type_cast", "column": "id", "target_type": "bool"},
            {
                "type": "join",
                "source": "secondary.csv",
                "on": "id",
                "how": "inner",
            },
        ]
    )

    result = generate_multi_source_mock_data(spec)
    primary_path = tmp_path / "primary.csv"
    secondary_path = tmp_path / "secondary.csv"
    write_dataframe_fixture(
        result.sources[0].dataframe,
        primary_path,
        result.sources[0].config,
    )
    write_dataframe_fixture(
        result.sources[1].dataframe,
        secondary_path,
        result.sources[1].config,
    )

    primary_keys = pd.read_csv(primary_path)["id"].astype(bool)
    secondary_keys = pd.read_csv(secondary_path)["id"]
    assert secondary_keys.dtype == bool
    assert set(primary_keys) & set(secondary_keys)
    assert set(primary_keys) - set(secondary_keys)
    assert not result.expected.empty


def test_mock_generation_rejects_datetime_csv_keys_after_cast_round_trip() -> None:
    spec = _multi_spec(
        transforms=[
            {"type": "type_cast", "column": "id", "target_type": "datetime"},
            {
                "type": "join",
                "source": "secondary.csv",
                "on": "id",
                "how": "inner",
            },
        ]
    )

    with pytest.raises(ValueError) as exc_info:
        generate_multi_source_mock_data(spec)

    message = str(exc_info.value)
    assert "step 2 inner join source 'secondary.csv' (csv) on 'id'" in message
    assert "after csv round-trip" in message
    assert "left dtype datetime64[" in message
    assert "secondary dtype" in message
    assert "post-reader key domains are not merge-compatible" in message


def test_generated_multi_source_pytest_passes_end_to_end(tmp_path: Path) -> None:
    spec = _multi_spec(how="outer")
    result = generate_multi_source_mock_data(spec)
    names = artifact_names_for_spec(spec)
    assert names["mock_inputs"] == ["mock_input_1.csv", "mock_input_2.csv"]
    for source_result in result.sources:
        write_dataframe_fixture(
            source_result.dataframe,
            tmp_path / source_result.artifact_name,
            source_result.config,
        )
    write_dataframe_fixture(
        result.expected, tmp_path / names["mock_expected"], spec.sink
    )
    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(spec, tmp_path / names["test"])
    ast.parse((tmp_path / names["test"]).read_text(encoding="utf-8"))

    completed = subprocess.run(
        [sys.executable, "-m", "pytest", names["test"], "-q", "-p", "no:cacheprovider"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / names["mock_output"]).exists()


def test_generated_pytest_reuses_one_complete_secondary_on_distinct_keys(
    tmp_path: Path,
) -> None:
    spec = _multi_spec(
        transforms=[
            {
                "type": "join",
                "source": "secondary.csv",
                "on": "id",
                "how": "outer",
            },
            {
                "type": "sort",
                "column": "account_id",
                "ascending": False,
            },
            {
                "type": "join",
                "source": "secondary.csv",
                "on": "account_id",
                "how": "inner",
            },
        ]
    )

    first = generate_multi_source_mock_data(spec)
    second = generate_multi_source_mock_data(spec)
    names = artifact_names_for_spec(spec)

    assert "account_id" not in first.sources[0].dataframe.columns
    assert {"id", "account_id"}.issubset(first.sources[1].dataframe.columns)
    for left, right in zip(first.sources, second.sources):
        pd.testing.assert_frame_equal(left.dataframe, right.dataframe)
    pd.testing.assert_frame_equal(first.expected, second.expected)

    for source_result in first.sources:
        write_dataframe_fixture(
            source_result.dataframe,
            tmp_path / source_result.artifact_name,
            source_result.config,
        )
    write_dataframe_fixture(
        first.expected, tmp_path / names["mock_expected"], spec.sink
    )
    serialized_primary = pd.read_csv(tmp_path / names["mock_inputs"][0])
    serialized_secondary = pd.read_csv(tmp_path / names["mock_inputs"][1])
    first_join_states = set(
        serialized_primary[["id"]]
        .drop_duplicates()
        .merge(
            serialized_secondary[["id"]].drop_duplicates(),
            on="id",
            how="outer",
            indicator=True,
        )["_merge"]
        .tolist()
    )
    after_first_join = serialized_primary.merge(
        serialized_secondary, on="id", how="outer"
    )
    assert first_join_states == {"both", "left_only", "right_only"}
    assert set(after_first_join["account_id"].dropna()) & set(
        serialized_secondary["account_id"].dropna()
    )
    assert {"id_x", "id_y"}.issubset(first.expected.columns)
    assert not first.expected.empty

    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(spec, tmp_path / names["test"])
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", names["test"], "-q", "-p", "no:cacheprovider"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / names["mock_output"]).exists()


def test_every_source_is_checked_for_sink_collisions_with_container_exceptions() -> (
    None
):
    with pytest.raises(ValidationError, match="source and sink logical resources"):
        PipelineSpec.model_validate(
            {
                "name": "collision",
                "sources": [
                    {"type": "csv", "path": "primary.csv"},
                    {"type": "csv", "path": "secondary.csv"},
                ],
                "sink": {
                    "type": "json",
                    "path": "./secondary.csv",
                    "orientation": "records",
                },
            }
        )

    spec = PipelineSpec.model_validate(
        {
            "name": "container_exception",
            "sources": [
                {"type": "csv", "path": "primary.csv"},
                {"type": "excel", "path": "book.xlsx", "sheet_name": "Raw"},
            ],
            "sink": {"type": "excel", "path": "./book.xlsx", "sheet_name": "Clean"},
        }
    )
    assert spec.sink.sheet_name == "Clean"
