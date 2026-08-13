"""Tests for deterministic Phase 5 mock data and pytest generation."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import PipelineTestGenerator, generate_mock_data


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
