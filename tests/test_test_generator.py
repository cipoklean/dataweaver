"""Tests for deterministic Phase 5 mock data and pytest generation."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

import dataweaver.utils.test_generator as test_generator_module
from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_mock_data,
    write_dataframe_fixture,
)


def complex_spec() -> PipelineSpec:
    """Return a pipeline exercising every supported transform category."""
    return PipelineSpec.model_validate(
        {
            "name": "verified_orders",
            "source": {"type": "csv", "path": "real_input.csv"},
            "transforms": [
                {
                    "type": "filter",
                    "column": "age",
                    "operator": "gte",
                    "value": 18,
                },
                {"type": "drop_null", "columns": ["amount"]},
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "multiply",
                    "value": 2,
                },
                {
                    "type": "rename_column",
                    "column": "amount",
                    "new_name": "total",
                },
            ],
            "sink": {"type": "csv", "path": "real_output.csv"},
        }
    )


def test_generate_mock_data_includes_edge_cases_and_exact_expected_output() -> None:
    spec = complex_spec()

    input_df, expected_df = generate_mock_data(spec)

    assert input_df.columns.tolist() == ["age", "amount"]
    assert len(input_df) >= 6
    assert (input_df["age"] >= 18).any()
    assert (input_df["age"] < 18).any()
    assert input_df["amount"].isna().any()
    assert input_df["amount"].dropna().gt(0).all()

    manual = input_df.loc[input_df["age"] >= 18].copy()
    manual = manual.dropna(subset=["amount"])
    manual["amount"] = manual["amount"] * 2
    manual = manual.rename(columns={"amount": "total"}).reset_index(drop=True)
    pd.testing.assert_frame_equal(expected_df, manual)
    assert expected_df.index.equals(pd.RangeIndex(len(expected_df)))
    assert expected_df.columns.tolist() == ["age", "total"]
    assert expected_df["age"].ge(18).all()
    assert expected_df["total"].notna().all()


def test_generated_pytest_file_is_valid_python_with_relative_paths() -> None:
    code = PipelineTestGenerator().generate_code(
        complex_spec(),
        pipeline_path="generated_pipeline.py",
    )

    ast.parse(code)
    assert "def test_pipeline_execution()" in code
    assert "import subprocess" in code
    assert "pd.testing.assert_frame_equal(actual, expected)" in code
    assert "Path('generated_pipeline.py')" in code
    assert "Path('mock_input.csv')" in code
    assert "Path('mock_expected.csv')" in code
    assert "real_input.csv" not in code
    assert "real_output.csv" not in code


def test_generated_pytest_passes_end_to_end(tmp_path: Path) -> None:
    spec = complex_spec()
    pipeline_path = tmp_path / "generated_pipeline.py"
    test_path = tmp_path / "test_pipeline.py"
    mock_input_path = tmp_path / "mock_input.csv"
    mock_expected_path = tmp_path / "mock_expected.csv"

    input_df, expected_df = generate_mock_data(spec)
    input_df.to_csv(mock_input_path, index=False, lineterminator="\n")
    expected_df.to_csv(mock_expected_path, index=False, lineterminator="\n")
    CodeGenerator().generate_file(spec, pipeline_path)
    PipelineTestGenerator().generate_file(
        spec,
        test_path,
        pipeline_path=pipeline_path.name,
    )

    completed = subprocess.run(
        [sys.executable, "-m", "pytest", test_path.name, "-q"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / "mock_output.csv").exists()
    assert not (tmp_path / spec.source.path).exists()
    assert not (tmp_path / spec.sink.path).exists()



@pytest.mark.parametrize("filter_value", ["NA", "N/A", ""])
def test_expected_data_uses_the_generated_csv_roundtrip(filter_value: str) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "na_like_filter",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "filter",
                    "column": "status",
                    "operator": "eq",
                    "value": filter_value,
                }
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert input_df["status"].eq(filter_value).any()
    assert expected_df.empty
    assert expected_df.columns.tolist() == ["status"]


@pytest.mark.parametrize(
    "invalid_path",
    [
        "../outside.py",
        "/outside.py",
        "\\outside\\pipeline.py",
        "C:outside.py",
        "nested/pipeline.py",
        "nested\\pipeline.py",
        "\\\\server\\share\\pipeline.py",
    ],
)
def test_generated_pytest_rejects_non_filename_artifact_paths(
    invalid_path: str,
) -> None:
    with pytest.raises(ValueError, match="plain filename"):
        PipelineTestGenerator().generate_code(
            complex_spec(),
            pipeline_path=invalid_path,
        )


def test_na_like_string_generated_pytest_passes_end_to_end(tmp_path: Path) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "na_like_filter",
            "source": {"type": "csv", "path": "real_input.csv"},
            "transforms": [
                {
                    "type": "filter",
                    "column": "status",
                    "operator": "eq",
                    "value": "NA",
                }
            ],
            "sink": {"type": "csv", "path": "real_output.csv"},
        }
    )
    input_df, expected_df = generate_mock_data(spec)
    input_df.to_csv(tmp_path / "mock_input.csv", index=False, lineterminator="\n")
    expected_df.to_csv(
        tmp_path / "mock_expected.csv",
        index=False,
        lineterminator="\n",
    )
    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(
        spec,
        tmp_path / "test_pipeline.py",
    )

    completed = subprocess.run(
        [sys.executable, "-m", "pytest", "test_pipeline.py", "-q"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / "mock_output.csv").exists()



@pytest.mark.parametrize(
    ("io_type", "extra", "extension"),
    [
        ("excel", {"sheet_name": "Data"}, ".xlsx"),
        ("json", {"orientation": "records"}, ".json"),
        ("parquet", {}, ".parquet"),
        ("sqlite", {"table": "records"}, ".sqlite"),
    ],
)
def test_non_csv_generated_pytest_artifacts_pass_end_to_end(
    tmp_path: Path,
    io_type: str,
    extra: dict[str, str],
    extension: str,
) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": f"verify_{io_type}",
            "source": {"type": io_type, "path": f"real_input{extension}", **extra},
            "transforms": [
                {"type": "add_column", "name": "source", "value": io_type},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1}},
            ],
            "sink": {"type": io_type, "path": f"real_output{extension}", **extra},
        }
    )
    names = artifact_names_for_spec(spec)
    input_df, expected_df = generate_mock_data(spec)
    write_dataframe_fixture(input_df, tmp_path / names["mock_input"], spec.source)
    write_dataframe_fixture(expected_df, tmp_path / names["mock_expected"], spec.sink)
    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(
        spec,
        tmp_path / names["test"],
    )

    generated_test = (tmp_path / names["test"]).read_text(encoding="utf-8")
    assert f"Path('{names['mock_input']}')" in generated_test
    assert f"Path('{names['mock_expected']}')" in generated_test
    assert "from dataweaver" not in generated_test
    completed = subprocess.run(
        [sys.executable, "-m", "pytest", names["test"], "-q"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / names["mock_output"]).exists()


@pytest.mark.parametrize(
    "orientation", ["split", "index", "columns", "table", "records"]
)
def test_json_orientations_preserve_runtime_index_semantics_end_to_end(
    tmp_path: Path,
    orientation: str,
) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": f"verify_json_{orientation}",
            "source": {"type": "csv", "path": "real_input.csv"},
            "transforms": [
                {"type": "filter", "column": "score", "operator": "gt", "value": 0},
                {"type": "deduplicate", "columns": ["id"], "keep": "first"},
                {"type": "sort", "column": "id", "ascending": False},
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {
                "type": "json",
                "path": "real_output.json",
                "orientation": orientation,
            },
        }
    )
    names = artifact_names_for_spec(spec)
    input_df, expected_df = generate_mock_data(spec)
    assert expected_df.index.equals(pd.RangeIndex(len(expected_df)))

    write_dataframe_fixture(input_df, tmp_path / names["mock_input"], spec.source)
    write_dataframe_fixture(expected_df, tmp_path / names["mock_expected"], spec.sink)
    CodeGenerator().generate_file(spec, tmp_path / "generated_pipeline.py")
    PipelineTestGenerator().generate_file(spec, tmp_path / names["test"])

    completed = subprocess.run(
        [sys.executable, "-m", "pytest", names["test"], "-q"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert "1 passed" in completed.stdout
    assert not (tmp_path / names["mock_output"]).exists()


def test_generate_mock_data_exercises_new_transforms_and_satisfies_quality() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "mock_new_transforms",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "string_operation", "column": "name", "operation": "contains", "alias": "matched", "value": "vip"},
                {"type": "type_cast", "column": "amount", "target_type": "float"},
                {"type": "deduplicate", "columns": ["id"], "keep": "first"},
                {"type": "sort", "column": "amount", "ascending": False},
                {"type": "add_column", "name": "source", "value": "mock"},
                {"type": "quality_check", "check": "assert_unique", "params": {"columns": ["id"]}},
                {"type": "quality_check", "check": "assert_range", "params": {"column": "amount", "min": 0, "max": 100}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert input_df.duplicated(subset=["id"]).any()
    assert expected_df["id"].is_unique
    assert expected_df["amount"].is_monotonic_decreasing
    assert expected_df["matched"].dtype == bool
    assert expected_df["source"].eq("mock").all()
    assert expected_df["amount"].between(0, 100).all()



def test_generate_mock_data_back_propagates_addition_range() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "bounded_addition",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "add",
                    "value": 100,
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "amount", "max": 10},
                },
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)
    repeated_input, repeated_expected = generate_mock_data(spec)

    assert not expected_df.empty
    assert input_df["amount"].le(-90).all()
    assert expected_df["amount"].le(10).all()
    pd.testing.assert_frame_equal(input_df, repeated_input)
    pd.testing.assert_frame_equal(expected_df, repeated_expected)


@pytest.mark.parametrize(
    ("multiplier", "minimum", "maximum", "source_minimum", "source_maximum"),
    [
        (2, -4, 10, -2, 5),
        (-2, 0, 10, -5, 0),
    ],
)
def test_generate_mock_data_back_propagates_multiplication_range(
    multiplier: int,
    minimum: int,
    maximum: int,
    source_minimum: int,
    source_maximum: int,
) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "bounded_multiplication",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "multiply",
                    "value": multiplier,
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {
                        "column": "amount",
                        "min": minimum,
                        "max": maximum,
                    },
                },
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert not expected_df.empty
    assert input_df["amount"].between(source_minimum, source_maximum).all()
    assert expected_df["amount"].between(minimum, maximum).all()


def test_generate_mock_data_composes_ordered_arithmetic_through_rename() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "ordered_arithmetic",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "add",
                    "value": 2,
                },
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "multiply",
                    "value": -3,
                },
                {
                    "type": "rename_column",
                    "column": "amount",
                    "new_name": "total",
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "total", "min": 3, "max": 12},
                },
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert input_df["amount"].between(-6, -3).all()
    assert expected_df["total"].between(3, 12).all()


def test_generate_mock_data_accepts_satisfiable_zero_multiplication() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "zero_multiplication",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "multiply",
                    "value": 0,
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "amount", "min": 0, "max": 0},
                },
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    _, expected_df = generate_mock_data(spec)

    assert not expected_df.empty
    assert expected_df["amount"].eq(0).all()


def test_generate_mock_data_rejects_unsatisfiable_zero_multiplication() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "impossible_zero_multiplication",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "math_operation",
                    "column": "amount",
                    "operation": "multiply",
                    "value": 0,
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "amount", "min": 1},
                },
                {
                    "type": "quality_check",
                    "check": "assert_row_count",
                    "params": {"min": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    with pytest.raises(ValueError, match="mathematically unsatisfiable"):
        generate_mock_data(spec)


def test_generate_mock_data_resizes_input_to_satisfy_row_count_maximum() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "small_fixture",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "quality_check", "check": "assert_row_count", "params": {"max": 3}}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert len(input_df) == 3
    assert len(expected_df) == 3



def test_generate_mock_data_supports_zero_row_quality_maximum() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "empty_fixture",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "quality_check", "check": "assert_row_count", "params": {"max": 0}}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert input_df.empty
    assert expected_df.empty
    assert input_df.columns.tolist() == ["id"]


def test_generate_mock_data_scales_selective_filter_for_row_minimum() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "filtered_minimum",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "filter", "column": "score", "operator": "gt", "value": 100},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 6}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert len(input_df) == 7
    assert len(expected_df) == 6
    assert expected_df["score"].gt(100).all()



def test_generate_mock_data_solves_compound_filters_for_row_minimum() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "compound_filters",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "filter", "column": "score", "operator": "gt", "value": 0},
                {"type": "filter", "column": "score", "operator": "ne", "value": 1},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 6}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    _, expected_df = generate_mock_data(spec)

    assert len(expected_df) >= 6
    assert expected_df["score"].gt(0).all()
    assert expected_df["score"].ne(1).all()


def test_generate_mock_data_propagates_grouped_sum_range_bounds() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "bounded_groups",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "group_by", "column": "region", "aggregations": [
                    {"column": "amount", "operation": "sum", "alias": "total"}
                ]},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 3}},
                {"type": "quality_check", "check": "assert_range", "params": {"column": "total", "max": 3}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert len(input_df) == 6
    assert len(expected_df) == 3
    assert expected_df["total"].le(3).all()



def test_generate_mock_data_combines_filter_with_grouped_sum_bound() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "filtered_group_sum",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "filter", "column": "amount", "operator": "gt", "value": 0},
                {"type": "group_by", "column": "region", "aggregations": [
                    {"column": "amount", "operation": "sum", "alias": "total"}
                ]},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1}},
                {"type": "quality_check", "check": "assert_range", "params": {"column": "total", "min": 10}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    _, expected_df = generate_mock_data(spec)

    assert not expected_df.empty
    assert expected_df["total"].ge(10).all()


def test_generate_mock_data_derives_group_size_from_count_bound() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "group_count",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "group_by", "column": "region", "aggregations": [
                    {"column": "id", "operation": "count", "alias": "items"}
                ]},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1}},
                {"type": "quality_check", "check": "assert_range", "params": {"column": "items", "min": 3}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert len(input_df) == 6
    assert len(expected_df) == 2
    assert expected_df["items"].ge(3).all()



def test_generate_mock_data_exercises_chained_string_aliases() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "chained_strings",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "string_operation",
                    "column": "name",
                    "operation": "strip",
                    "alias": "stripped",
                },
                {
                    "type": "string_operation",
                    "column": "stripped",
                    "operation": "lower",
                    "alias": "lowered",
                },
                {
                    "type": "string_operation",
                    "column": "lowered",
                    "operation": "replace",
                    "alias": "replaced",
                    "old_value": "_",
                    "new_value": " ",
                },
                {
                    "type": "string_operation",
                    "column": "replaced",
                    "operation": "contains",
                    "alias": "is_vip",
                    "value": "vip",
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    _, expected_df = generate_mock_data(spec)

    assert expected_df["replaced"].ne(expected_df["lowered"]).any()
    assert set(expected_df["is_vip"].tolist()) == {False, True}


def test_generate_mock_data_does_not_use_empty_grouped_fallback() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "coupled_group_constraints",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "group_by",
                    "column": "region",
                    "aggregations": [
                        {"column": "amount", "operation": "sum", "alias": "total"},
                        {"column": "amount", "operation": "count", "alias": "items"},
                    ],
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "total", "min": 4},
                },
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "items", "max": 1},
                },
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    with pytest.raises(
        ValueError,
        match="Cannot generate deterministic mock data satisfying all quality checks",
    ):
        generate_mock_data(spec)



@pytest.mark.parametrize(
    ("operation", "operand", "rename", "operator", "threshold"),
    [
        ("add", 10, False, "gt", 12),
        ("multiply", -2, True, "gte", 0),
    ],
)
def test_post_arithmetic_filter_fixture_has_passing_and_failing_rows(
    operation: str,
    operand: int,
    rename: bool,
    operator: str,
    threshold: int,
) -> None:
    transforms: list[dict[str, object]] = [
        {
            "type": "math_operation",
            "column": "amount",
            "operation": operation,
            "value": operand,
        }
    ]
    filter_column = "amount"
    if rename:
        transforms.append(
            {
                "type": "rename_column",
                "column": "amount",
                "new_name": "total",
            }
        )
        filter_column = "total"
    transforms.append(
        {
            "type": "filter",
            "column": filter_column,
            "operator": operator,
            "value": threshold,
        }
    )
    spec = PipelineSpec.model_validate(
        {
            "name": f"post_{operation}_filter",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": transforms,
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)
    post_arithmetic = (
        input_df["amount"] + operand
        if operation == "add"
        else input_df["amount"] * operand
    )
    mask = post_arithmetic > threshold if operator == "gt" else post_arithmetic >= threshold

    assert mask.any()
    assert (~mask).any()
    assert len(expected_df) == int(mask.sum())
    assert len(expected_df) < len(input_df)
    if operator == "gt":
        assert expected_df[filter_column].gt(threshold).all()
    else:
        assert expected_df[filter_column].ge(threshold).all()


@pytest.mark.parametrize("target_type", ["int", "float", "str", "bool", "datetime"])
def test_type_cast_fixture_observably_changes_every_target(target_type: str) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": f"cast_{target_type}",
            "source": {"type": "parquet", "path": "input.parquet"},
            "transforms": [
                {"type": "type_cast", "column": "value", "target_type": target_type}
            ],
            "sink": {"type": "parquet", "path": "output.parquet"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    if target_type == "int":
        assert input_df["value"].dtype.kind == "f"
        assert expected_df["value"].dtype.kind in "iu"
        assert expected_df["value"].tolist() != input_df["value"].tolist()
    elif target_type == "float":
        assert input_df["value"].dtype.kind in "iu"
        assert expected_df["value"].dtype.kind == "f"
    elif target_type == "str":
        assert input_df["value"].dtype.kind in "iu"
        assert expected_df["value"].map(type).eq(str).all()
    elif target_type == "bool":
        assert input_df["value"].dtype.kind in "iu"
        assert expected_df["value"].dtype == bool
    else:
        assert input_df["value"].map(type).eq(str).all()
        assert pd.api.types.is_datetime64_any_dtype(expected_df["value"])


@pytest.mark.parametrize("ascending", [True, False])
def test_sort_fixture_is_non_monotonic_and_exercises_direction(ascending: bool) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": f"sort_{ascending}",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "sort", "column": "score", "ascending": ascending}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)

    assert not input_df["score"].is_monotonic_increasing
    assert not input_df["score"].is_monotonic_decreasing
    assert not expected_df["score"].equals(input_df["score"])
    assert (
        expected_df["score"].is_monotonic_increasing
        if ascending
        else expected_df["score"].is_monotonic_decreasing
    )


@pytest.mark.parametrize(
    ("keep", "retained_marker", "discarded_marker"),
    [("first", "row_0", "row_1"), ("last", "row_1", "row_0")],
)
def test_deduplicate_fixture_distinguishes_retention_policy(
    keep: str,
    retained_marker: str,
    discarded_marker: str,
) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": f"deduplicate_{keep}",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "deduplicate", "columns": ["id"], "keep": keep}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    input_df, expected_df = generate_mock_data(spec)
    marker = "__dataweaver_row_marker"

    assert input_df.loc[0, "id"] == input_df.loc[1, "id"]
    assert input_df.loc[0, marker] != input_df.loc[1, marker]
    assert retained_marker in expected_df[marker].tolist()
    assert discarded_marker not in expected_df[marker].tolist()


@pytest.mark.parametrize(
    "values",
    [
        [False, True],
        pd.Series([1, True], dtype=object),
    ],
)
def test_mock_oracle_rejects_boolean_range_values(values: object) -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "boolean_range",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {
                    "type": "quality_check",
                    "check": "assert_range",
                    "params": {"column": "value", "min": 0, "max": 1},
                }
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    dataframe = pd.DataFrame({"value": values})

    with pytest.raises(
        test_generator_module._MockQualityError,
        match=r"step 1 assert_range failed for column value: .*bool",
    ):
        test_generator_module._apply_transforms(dataframe, spec)
