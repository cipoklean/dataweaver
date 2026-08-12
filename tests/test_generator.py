"""Tests for deterministic Phase 2 Python code generation."""

from __future__ import annotations

import ast
import csv
import subprocess
import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec


def pipeline_spec(
    *,
    source: str = "input.csv",
    sink: str = "output.csv",
    transforms: list[dict[str, Any]] | None = None,
    name: str = "generated_pipeline",
) -> PipelineSpec:
    """Build a validated pipeline for generator tests."""
    return PipelineSpec.model_validate(
        {
            "name": name,
            "source": {"type": "csv", "path": source},
            "transforms": transforms or [],
            "sink": {"type": "csv", "path": sink},
        }
    )


def test_simple_filter_pipeline_generates_standalone_valid_python() -> None:
    spec = pipeline_spec(
        transforms=[
            {"type": "filter", "column": "age", "operator": "gte", "value": 18}
        ]
    )

    code = CodeGenerator().generate_code(spec)

    ast.parse(code)
    assert "import logging" in code
    assert "import os" in code
    assert "import sys" in code
    assert "import pandas as pd" in code
    assert "SOURCE_PATH = 'input.csv'" in code
    assert "SINK_PATH = 'output.csv'" in code
    assert "dataframe = dataframe.loc[dataframe['age'] >= 18].copy()" in code
    assert 'if __name__ == "__main__":' in code
    assert "from dataweaver" not in code
    assert "import dataweaver" not in code


def test_generation_is_deterministic() -> None:
    spec = pipeline_spec(
        transforms=[
            {"type": "drop_null", "columns": ["id", "amount"]},
            {
                "type": "math_operation",
                "column": "amount",
                "operation": "add",
                "value": 2,
            },
        ]
    )
    generator = CodeGenerator()

    first = generator.generate_code(spec)
    second = generator.generate_code(spec)

    assert first == second
    assert first.endswith("\n")


@pytest.mark.parametrize(
    ("operator", "symbol"),
    [
        ("eq", "=="),
        ("ne", "!="),
        ("gt", ">"),
        ("gte", ">="),
        ("lt", "<"),
        ("lte", "<="),
    ],
)
def test_every_filter_operator_is_rendered(operator: str, symbol: str) -> None:
    spec = pipeline_spec(
        transforms=[
            {"type": "filter", "column": "score", "operator": operator, "value": 10}
        ]
    )

    code = CodeGenerator().generate_code(spec)

    ast.parse(code)
    assert (
        f"dataframe = dataframe.loc[dataframe['score'] {symbol} 10].copy()" in code
    )


@pytest.mark.parametrize(
    ("operation", "symbol"),
    [("add", "+"), ("multiply", "*")],
)
def test_every_math_operation_is_rendered(operation: str, symbol: str) -> None:
    spec = pipeline_spec(
        transforms=[
            {
                "type": "math_operation",
                "column": "amount",
                "operation": operation,
                "value": 2.5,
            }
        ]
    )

    code = CodeGenerator().generate_code(spec)

    ast.parse(code)
    assert f"dataframe['amount'] = dataframe['amount'] {symbol} 2.5" in code


def test_all_transform_types_are_rendered_in_specified_order() -> None:
    spec = pipeline_spec(
        transforms=[
            {"type": "filter", "column": "active", "operator": "eq", "value": True},
            {"type": "drop_null", "columns": ["id", "amount"]},
            {
                "type": "math_operation",
                "column": "amount",
                "operation": "multiply",
                "value": 3,
            },
            {"type": "rename_column", "column": "amount", "new_name": "total"},
        ]
    )

    code = CodeGenerator().generate_code(spec)

    ast.parse(code)
    step_positions = [code.index(f"# Step {number}:") for number in range(1, 5)]
    assert step_positions == sorted(step_positions)
    assert "dataframe.loc[dataframe['active'] == True].copy()" in code
    assert "dataframe = dataframe.dropna(subset=['id', 'amount'])" in code
    assert "dataframe['amount'] = dataframe['amount'] * 3" in code
    assert "columns={ 'amount': 'total' }" in code
    for number, transform_type in enumerate(
        ["filter", "drop_null", "math_operation", "rename_column"], start=1
    ):
        assert f"Step {number} {transform_type}: %d -> %d rows" in code


@pytest.mark.parametrize(
    "expected_fragment",
    [
        "except FileNotFoundError as exc:",
        "except pd.errors.EmptyDataError as exc:",
        "except KeyError as exc:",
        "except PermissionError as exc:",
        "except (pd.errors.ParserError, OSError, TypeError, ValueError) as exc:",
        "except Exception:",
        'logger.error("Column error: %s", exc)',
        'logger.exception("Unexpected pipeline failure")',
    ],
)
def test_generated_code_contains_error_handling(expected_fragment: str) -> None:
    code = CodeGenerator().generate_code(pipeline_spec())

    assert expected_fragment in code


def test_generated_code_contains_logging_and_row_summaries() -> None:
    code = CodeGenerator().generate_code(
        pipeline_spec(
            transforms=[
                {"type": "drop_null", "columns": ["id"]},
            ]
        )
    )

    assert "logging.basicConfig(" in code
    assert "stream=sys.stdout" in code
    assert 'logger.info("Loaded %d rows from %s"' in code
    assert "Step 1 drop_null: %d -> %d rows" in code
    assert "processed %d input rows into %d output rows" in code


def test_generate_file_creates_parent_and_writes_exact_code(tmp_path: Path) -> None:
    spec = pipeline_spec()
    generator = CodeGenerator()
    output = tmp_path / "nested" / "run_pipeline.py"

    result = generator.generate_file(spec, output)

    assert result == output
    assert isinstance(result, Path)
    assert output.read_text(encoding="utf-8") == generator.generate_code(spec)
    ast.parse(output.read_text(encoding="utf-8"))


@pytest.mark.parametrize("invalid_spec", [None, {}, "pipeline", 1])
def test_generator_rejects_unvalidated_input(invalid_spec: Any) -> None:
    with pytest.raises(TypeError, match="validated PipelineSpec"):
        CodeGenerator().generate_code(invalid_spec)


def test_schema_strings_render_as_safe_python_literals() -> None:
    name = "pipeline'; __import__('os').system('false') #"
    source = "input'file.csv"
    sink = "output\\file.csv"
    column = "odd'column"
    value = "x'); raise SystemExit(99) #"
    spec = pipeline_spec(
        name=name,
        source=source,
        sink=sink,
        transforms=[
            {"type": "filter", "column": column, "operator": "eq", "value": value}
        ],
    )

    code = CodeGenerator().generate_code(spec)
    tree = ast.parse(code)

    assignments = {
        node.targets[0].id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and isinstance(node.value, ast.Constant)
    }
    assert assignments["PIPELINE_NAME"] == name
    assert assignments["SOURCE_PATH"] == source
    assert assignments["SINK_PATH"] == sink
    assert repr(column) in code
    assert repr(value) in code


def test_generated_script_executes_all_transforms_in_order(tmp_path: Path) -> None:
    source = tmp_path / "input.csv"
    sink = tmp_path / "result" / "output.csv"
    script = tmp_path / "run_pipeline.py"
    source.write_text(
        "id,status,amount,nickname\n"
        "1,paid,10,A\n"
        "2,pending,20,B\n"
        "3,paid,,C\n"
        "4,paid,5,D\n",
        encoding="utf-8",
    )
    spec = pipeline_spec(
        source=str(source),
        sink=str(sink),
        transforms=[
            {"type": "filter", "column": "status", "operator": "eq", "value": "paid"},
            {"type": "drop_null", "columns": ["amount"]},
            {
                "type": "math_operation",
                "column": "amount",
                "operation": "multiply",
                "value": 2,
            },
            {"type": "rename_column", "column": "amount", "new_name": "total"},
        ],
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert sink.exists()
    output = pd.read_csv(sink)
    assert output.columns.tolist() == ["id", "status", "total", "nickname"]
    assert output["id"].tolist() == [1, 4]
    assert output["total"].tolist() == [20.0, 10.0]
    assert "Loaded 4 rows" in completed.stdout
    assert "Step 1 filter: 4 -> 3 rows" in completed.stdout
    assert "Step 2 drop_null: 3 -> 2 rows" in completed.stdout
    assert "Step 3 math_operation: 2 -> 2 rows" in completed.stdout
    assert "Step 4 rename_column: 2 -> 2 rows" in completed.stdout
    assert "Pipeline complete" in completed.stdout


def test_generated_script_reports_missing_source(tmp_path: Path) -> None:
    missing_source = tmp_path / "missing.csv"
    sink = tmp_path / "output.csv"
    script = tmp_path / "run_missing.py"
    spec = pipeline_spec(source=str(missing_source), sink=str(sink))
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "File error:" in completed.stdout
    assert f"Source CSV not found: {missing_source}" in completed.stdout
    assert not sink.exists()


def test_generated_script_reports_missing_transform_column(tmp_path: Path) -> None:
    source = tmp_path / "input.csv"
    sink = tmp_path / "output.csv"
    script = tmp_path / "run_bad_column.py"
    with source.open("w", encoding="utf-8", newline="") as source_file:
        writer = csv.DictWriter(source_file, fieldnames=["id", "value"])
        writer.writeheader()
        writer.writerow({"id": 1, "value": 10})
    spec = pipeline_spec(
        source=str(source),
        sink=str(sink),
        transforms=[
            {"type": "filter", "column": "missing", "operator": "eq", "value": 1}
        ],
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "Column error:" in completed.stdout
    assert "step 1 filter: missing column(s): missing" in completed.stdout
    assert not sink.exists()
