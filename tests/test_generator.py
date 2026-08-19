"""Tests for deterministic Phase 2 Python code generation."""

from __future__ import annotations

import ast
import csv
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import PipelineTestGenerator, write_dataframe_fixture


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



def test_generated_script_executes_every_new_transform(tmp_path: Path) -> None:
    source = tmp_path / "input.csv"
    sink = tmp_path / "output.csv"
    script = tmp_path / "pipeline.py"
    pd.DataFrame(
        {
            "id": [1, 1, 2, 3],
            "region": ["east", "east", "west", "east"],
            "revenue": ["10", "99", "20", "5"],
            "name": [" VIP ", "duplicate", " regular ", "vip customer"],
        }
    ).to_csv(source, index=False)
    spec = PipelineSpec.model_validate(
        {
            "name": "new_transforms",
            "source": {"type": "csv", "path": str(source)},
            "transforms": [
                {"type": "string_operation", "column": "name", "operation": "strip", "alias": "clean_name"},
                {"type": "string_operation", "column": "clean_name", "operation": "lower", "alias": "lower_name"},
                {"type": "string_operation", "column": "lower_name", "operation": "replace", "alias": "display_name", "old_value": " ", "new_value": "_"},
                {"type": "string_operation", "column": "display_name", "operation": "contains", "alias": "is_vip", "value": "vip"},
                {"type": "type_cast", "column": "revenue", "target_type": "float"},
                {"type": "deduplicate", "columns": ["id"], "keep": "first"},
                {"type": "add_column", "name": "source_name", "value": "fixture"},
                {"type": "sort", "column": "revenue", "ascending": False},
                {"type": "quality_check", "check": "assert_no_nulls", "params": {"columns": ["id", "revenue"]}},
                {"type": "quality_check", "check": "assert_range", "params": {"column": "revenue", "min": 0, "max": 100}},
                {"type": "quality_check", "check": "assert_unique", "params": {"columns": ["id"]}},
                {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1, "max": 3}},
                {"type": "group_by", "column": "region", "aggregations": [
                    {"column": "revenue", "operation": "sum", "alias": "total"},
                    {"column": "revenue", "operation": "count", "alias": "count"},
                    {"column": "revenue", "operation": "mean", "alias": "average"},
                    {"column": "revenue", "operation": "min", "alias": "minimum"},
                    {"column": "revenue", "operation": "max", "alias": "maximum"},
                ]},
            ],
            "sink": {"type": "csv", "path": str(sink)},
        }
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_csv(sink).sort_values("region").reset_index(drop=True)
    expected = pd.DataFrame(
        {
            "region": ["east", "west"],
            "total": [15.0, 20.0],
            "count": [2, 1],
            "average": [7.5, 20.0],
            "minimum": [5.0, 20.0],
            "maximum": [10.0, 20.0],
        }
    )
    pd.testing.assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    ("io_type", "extra", "extension"),
    [
        ("csv", {}, ".csv"),
        ("excel", {"sheet_name": "Data"}, ".xlsx"),
        ("json", {"orientation": "records"}, ".json"),
        ("parquet", {}, ".parquet"),
        ("sqlite", {"table": 'odd"table'}, ".sqlite"),
    ],
)
def test_generated_script_reads_and_writes_every_io_type(
    tmp_path: Path,
    io_type: str,
    extra: dict[str, str],
    extension: str,
) -> None:
    source = tmp_path / f"input{extension}"
    sink = tmp_path / f"output{extension}"
    script = tmp_path / f"pipeline_{io_type}.py"
    payload = pd.DataFrame({"id": [1, 2], "value": [10.5, 20.5]})
    spec = PipelineSpec.model_validate(
        {
            "name": f"io_{io_type}",
            "source": {"type": io_type, "path": str(source), **extra},
            "transforms": [{"type": "add_column", "name": "loaded", "value": True}],
            "sink": {"type": io_type, "path": str(sink), **extra},
        }
    )
    write_dataframe_fixture(payload, source, spec.source)
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    if io_type == "csv":
        actual = pd.read_csv(sink)
    elif io_type == "excel":
        actual = pd.read_excel(sink, sheet_name=extra["sheet_name"])
    elif io_type == "json":
        actual = pd.read_json(sink, orient=extra["orientation"])
    elif io_type == "parquet":
        actual = pd.read_parquet(sink)
    else:
        with sqlite3.connect(sink) as connection:
            quoted = '"' + extra["table"].replace('"', '""') + '"'
            actual = pd.read_sql_query(f"SELECT * FROM {quoted}", connection)
    assert actual["id"].tolist() == [1, 2]
    assert actual["loaded"].astype(bool).tolist() == [True, True]


@pytest.mark.parametrize(
    ("check", "params", "expected_message"),
    [
        ("assert_row_count", {"min": 3}, "expected at least 3 rows, found 2"),
        ("assert_no_nulls", {"columns": ["value"]}, "value (1 nulls)"),
        ("assert_range", {"column": "value", "min": 0, "max": 5}, "outside the configured range"),
        ("assert_unique", {"columns": ["id"]}, "2 duplicate row(s)"),
    ],
)
def test_generated_quality_checks_raise_actionable_data_quality_errors(
    tmp_path: Path,
    check: str,
    params: dict[str, Any],
    expected_message: str,
) -> None:
    source = tmp_path / f"{check}.csv"
    sink = tmp_path / f"{check}_output.csv"
    script = tmp_path / f"{check}.py"
    pd.DataFrame({"id": [1, 1], "value": [10, None]}).to_csv(source, index=False)
    spec = PipelineSpec.model_validate(
        {
            "name": check,
            "source": {"type": "csv", "path": str(source)},
            "transforms": [{"type": "quality_check", "check": check, "params": params}],
            "sink": {"type": "csv", "path": str(sink)},
        }
    )
    code = CodeGenerator().generate_code(spec)
    assert "class DataQualityError(ValueError):" in code
    script.write_text(code, encoding="utf-8")

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode != 0
    assert "DataQualityError" in completed.stderr
    assert expected_message in completed.stderr
    assert not sink.exists()



def test_excel_different_sheet_same_workbook_preserves_source_sheet(tmp_path: Path) -> None:
    workbook = tmp_path / "workbook.xlsx"
    script = tmp_path / "excel_pipeline.py"
    original = pd.DataFrame({"id": [1, 2], "value": [10, 20]})
    original.to_excel(workbook, sheet_name="Raw", index=False)
    workbook_alias = str(workbook.parent) + "/./" + workbook.name
    spec = PipelineSpec.model_validate(
        {
            "name": "excel_sheets",
            "source": {"type": "excel", "path": str(workbook), "sheet_name": "Raw"},
            "transforms": [{"type": "add_column", "name": "clean", "value": True}],
            "sink": {"type": "excel", "path": workbook_alias, "sheet_name": "Clean"},
        }
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    pd.testing.assert_frame_equal(pd.read_excel(workbook, sheet_name="Raw"), original)
    clean = pd.read_excel(workbook, sheet_name="Clean")
    assert clean["clean"].tolist() == [True, True]



def test_mutable_path_overrides_cannot_overwrite_source(tmp_path: Path) -> None:
    """Runtime path overrides must preserve logical-resource overwrite safety."""
    source = tmp_path / "source.csv"
    script = tmp_path / "pipeline.py"
    original = "id,value\n1,10\n"
    source.write_text(original, encoding="utf-8")
    spec = pipeline_spec(
        source="configured-input.csv",
        sink="configured-output.csv",
        transforms=[{"type": "add_column", "name": "loaded", "value": True}],
    )
    CodeGenerator().generate_file(spec, script)
    runner = (
        "import importlib.util, sys; "
        "module_spec = importlib.util.spec_from_file_location('pipeline', sys.argv[1]); "
        "pipeline = importlib.util.module_from_spec(module_spec); "
        "module_spec.loader.exec_module(pipeline); "
        "pipeline.SOURCE_PATH = sys.argv[2]; "
        "pipeline.SINK_PATH = sys.argv[2]; "
        "raise SystemExit(pipeline.run_pipeline())"
    )

    completed = subprocess.run(
        [sys.executable, "-c", runner, str(script), str(source)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "source and sink logical resources must differ" in completed.stdout
    assert source.read_text(encoding="utf-8") == original



def test_cross_format_mutable_path_overrides_cannot_overwrite_source(
    tmp_path: Path,
) -> None:
    shared_path = tmp_path / "shared.data"
    script = tmp_path / "cross_format_pipeline.py"
    original = b"id,value\n1,10\n"
    shared_path.write_bytes(original)
    spec = PipelineSpec.model_validate(
        {
            "name": "cross_format_override",
            "source": {"type": "csv", "path": str(tmp_path / "input.csv")},
            "transforms": [{"type": "add_column", "name": "loaded", "value": True}],
            "sink": {
                "type": "json",
                "path": str(tmp_path / "output.json"),
                "orientation": "records",
            },
        }
    )
    CodeGenerator().generate_file(spec, script)
    runner = (
        "import importlib.util, sys; "
        "module_spec = importlib.util.spec_from_file_location('pipeline', sys.argv[1]); "
        "pipeline = importlib.util.module_from_spec(module_spec); "
        "module_spec.loader.exec_module(pipeline); "
        "pipeline.SOURCE_PATH = sys.argv[2]; "
        "pipeline.SINK_PATH = sys.argv[2]; "
        "raise SystemExit(pipeline.run_pipeline())"
    )

    completed = subprocess.run(
        [sys.executable, "-c", runner, str(script), str(shared_path)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "source and sink logical resources must differ" in completed.stdout
    assert shared_path.read_bytes() == original


@pytest.mark.parametrize(
    ("io_type", "extension", "resource_field"),
    [
        ("excel", ".xlsx", "sheet_name"),
        ("sqlite", ".sqlite", "table"),
    ],
)
def test_case_only_container_overrides_cannot_overwrite_source(
    tmp_path: Path,
    io_type: str,
    extension: str,
    resource_field: str,
) -> None:
    shared_path = tmp_path / f"shared{extension}"
    script = tmp_path / f"{io_type}_case_pipeline.py"
    original_frame = pd.DataFrame({"id": [1, 2], "value": [10, 20]})
    if io_type == "excel":
        original_frame.to_excel(shared_path, sheet_name="Raw", index=False)
    else:
        with sqlite3.connect(shared_path) as connection:
            original_frame.to_sql("Raw", connection, index=False)
    original_bytes = shared_path.read_bytes()
    spec = PipelineSpec.model_validate(
        {
            "name": f"{io_type}_case_override",
            "source": {
                "type": io_type,
                "path": str(tmp_path / f"configured_input{extension}"),
                resource_field: "Raw",
            },
            "transforms": [{"type": "add_column", "name": "loaded", "value": True}],
            "sink": {
                "type": io_type,
                "path": str(tmp_path / f"configured_output{extension}"),
                resource_field: "raw",
            },
        }
    )
    CodeGenerator().generate_file(spec, script)
    runner = (
        "import importlib.util, sys; "
        "module_spec = importlib.util.spec_from_file_location('pipeline', sys.argv[1]); "
        "pipeline = importlib.util.module_from_spec(module_spec); "
        "module_spec.loader.exec_module(pipeline); "
        "pipeline.SOURCE_PATH = sys.argv[2]; "
        "pipeline.SINK_PATH = sys.argv[2]; "
        "raise SystemExit(pipeline.run_pipeline())"
    )

    completed = subprocess.run(
        [sys.executable, "-c", runner, str(script), str(shared_path)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "source and sink logical resources must differ" in completed.stdout
    assert shared_path.read_bytes() == original_bytes


def test_sqlite_different_tables_same_database_preserve_source(
    tmp_path: Path,
) -> None:
    database = tmp_path / "shared.sqlite"
    script = tmp_path / "sqlite_tables_pipeline.py"
    original = pd.DataFrame({"id": [1, 2], "value": [10, 20]})
    with sqlite3.connect(database) as connection:
        original.to_sql("Raw", connection, index=False)
    spec = PipelineSpec.model_validate(
        {
            "name": "sqlite_distinct_tables",
            "source": {"type": "sqlite", "path": str(database), "table": "Raw"},
            "transforms": [{"type": "add_column", "name": "loaded", "value": True}],
            "sink": {"type": "sqlite", "path": str(database), "table": "Clean"},
        }
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    with sqlite3.connect(database) as connection:
        preserved = pd.read_sql_query('SELECT * FROM "Raw"', connection)
        written = pd.read_sql_query('SELECT * FROM "Clean"', connection)
    pd.testing.assert_frame_equal(preserved, original)
    assert written["id"].tolist() == [1, 2]
    assert written["loaded"].astype(bool).tolist() == [True, True]


@pytest.mark.parametrize(
    ("transform", "expected_message"),
    [
        (
            {
                "type": "quality_check",
                "check": "assert_no_nulls",
                "params": {"columns": ["missing"]},
            },
            "step 1 assert_no_nulls failed: missing checked column(s): missing",
        ),
        (
            {
                "type": "quality_check",
                "check": "assert_range",
                "params": {"column": "value", "min": 0},
            },
            "step 1 assert_range failed for column value: expected non-boolean numeric values, found type(s): str",
        ),
    ],
)
def test_quality_check_input_failures_raise_data_quality_error(
    tmp_path: Path,
    transform: dict[str, Any],
    expected_message: str,
) -> None:
    source = tmp_path / "quality_input.csv"
    sink = tmp_path / "quality_output.csv"
    script = tmp_path / "quality_pipeline.py"
    pd.DataFrame({"id": [1, 2], "value": ["low", "high"]}).to_csv(
        source, index=False
    )
    spec = pipeline_spec(
        source=str(source), sink=str(sink), transforms=[transform]
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode != 0
    assert "DataQualityError" in completed.stderr
    assert expected_message in completed.stderr
    assert not sink.exists()



@pytest.mark.parametrize(
    ("target_type", "source_values", "expected_values"),
    [
        ("int", [1.9, -2.1], [1, -2]),
        ("float", ["1.25", "-2.5"], [1.25, -2.5]),
        ("str", [10, -2], ["10", "-2"]),
        ("bool", [0, 2], [False, True]),
        (
            "datetime",
            ["2024-01-01T01:02:03", "2024-02-03T04:05:06"],
            [pd.Timestamp("2024-01-01T01:02:03"), pd.Timestamp("2024-02-03T04:05:06")],
        ),
    ],
)
def test_generated_runtime_observably_casts_every_target(
    tmp_path: Path,
    target_type: str,
    source_values: list[object],
    expected_values: list[object],
) -> None:
    source = tmp_path / f"cast_{target_type}_input.parquet"
    sink = tmp_path / f"cast_{target_type}_output.parquet"
    script = tmp_path / f"cast_{target_type}.py"
    pd.DataFrame({"value": source_values}).to_parquet(source, index=False)
    spec = PipelineSpec.model_validate(
        {
            "name": f"cast_{target_type}",
            "source": {"type": "parquet", "path": str(source)},
            "transforms": [
                {"type": "type_cast", "column": "value", "target_type": target_type}
            ],
            "sink": {"type": "parquet", "path": str(sink)},
        }
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_parquet(sink)["value"]
    assert actual.tolist() == expected_values
    if target_type == "int":
        assert actual.dtype.kind in "iu"
    elif target_type == "float":
        assert actual.dtype.kind == "f"
    elif target_type == "str":
        assert actual.map(type).eq(str).all()
    elif target_type == "bool":
        assert actual.dtype == bool
    else:
        assert pd.api.types.is_datetime64_any_dtype(actual)


def test_generated_runtime_ascending_sort_reorders_non_monotonic_rows(
    tmp_path: Path,
) -> None:
    source = tmp_path / "ascending_input.csv"
    sink = tmp_path / "ascending_output.csv"
    script = tmp_path / "ascending.py"
    pd.DataFrame({"id": [1, 2, 3, 4], "score": [30, 10, 40, 20]}).to_csv(
        source, index=False
    )
    spec = pipeline_spec(
        source=str(source),
        sink=str(sink),
        transforms=[{"type": "sort", "column": "score", "ascending": True}],
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_csv(sink)
    assert actual["score"].tolist() == [10, 20, 30, 40]
    assert actual["id"].tolist() == [2, 4, 1, 3]


def test_generated_runtime_deduplicate_keep_last_retains_last_payload(
    tmp_path: Path,
) -> None:
    source = tmp_path / "deduplicate_input.csv"
    sink = tmp_path / "deduplicate_output.csv"
    script = tmp_path / "deduplicate.py"
    pd.DataFrame(
        {
            "id": [1, 1, 2],
            "payload": ["first", "last", "only"],
        }
    ).to_csv(source, index=False)
    spec = pipeline_spec(
        source=str(source),
        sink=str(sink),
        transforms=[
            {"type": "deduplicate", "columns": ["id"], "keep": "last"}
        ],
    )
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_csv(sink)
    assert actual["id"].tolist() == [1, 2]
    assert actual["payload"].tolist() == ["last", "only"]


@pytest.mark.parametrize(
    "values",
    [
        pd.Series([False, True], dtype=bool),
        pd.Series([1, True], dtype=object),
    ],
    ids=["pure-boolean", "mixed-object"],
)
def test_generated_assert_range_rejects_boolean_values_before_bounds(
    tmp_path: Path,
    values: pd.Series,
) -> None:
    sink = tmp_path / "range_output.csv"
    spec = pipeline_spec(
        source=str(tmp_path / "unused.csv"),
        sink=str(sink),
        transforms=[
            {
                "type": "quality_check",
                "check": "assert_range",
                "params": {"column": "value", "min": 0, "max": 1},
            }
        ],
    )
    namespace: dict[str, object] = {"__name__": "generated_range_pipeline"}
    exec(CodeGenerator().generate_code(spec), namespace)
    namespace["read_source"] = lambda: pd.DataFrame({"value": values})

    with pytest.raises(
        namespace["DataQualityError"],
        match=r"step 1 assert_range failed for column value: .*type\(s\): bool",
    ):
        namespace["run_pipeline"]()

    assert not sink.exists()


def _read_generated_sink(
    path: Path,
    io_type: str,
    extra: dict[str, str],
) -> pd.DataFrame:
    if io_type == "csv":
        return pd.read_csv(path)
    if io_type == "excel":
        return pd.read_excel(path, sheet_name=extra["sheet_name"])
    if io_type == "json":
        return pd.read_json(path, orient=extra["orientation"])
    if io_type == "parquet":
        return pd.read_parquet(path)
    with sqlite3.connect(path) as connection:
        quoted = '"' + extra["table"].replace('"', '""') + '"'
        return pd.read_sql_query(f"SELECT * FROM {quoted}", connection)


@pytest.mark.parametrize(
    (
        "source_type",
        "source_extra",
        "source_extension",
        "sink_type",
        "sink_extra",
        "sink_extension",
    ),
    [
        ("csv", {}, ".csv", "parquet", {}, ".parquet"),
        ("parquet", {}, ".parquet", "excel", {"sheet_name": "Data"}, ".xlsx"),
        ("excel", {"sheet_name": "Data"}, ".xlsx", "json", {"orientation": "records"}, ".json"),
        ("json", {"orientation": "records"}, ".json", "sqlite", {"table": "items"}, ".sqlite"),
        ("sqlite", {"table": "items"}, ".sqlite", "csv", {}, ".csv"),
    ],
)
def test_generated_runtime_converts_across_formats_consistently(
    tmp_path: Path,
    source_type: str,
    source_extra: dict[str, str],
    source_extension: str,
    sink_type: str,
    sink_extra: dict[str, str],
    sink_extension: str,
) -> None:
    source = tmp_path / f"source_{source_type}{source_extension}"
    sink = tmp_path / f"sink_{sink_type}{sink_extension}"
    script = tmp_path / f"convert_{source_type}_to_{sink_type}.py"
    payload = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "amount": [10.5, -2.25, 0.0],
            "enabled": [True, False, True],
            "optional_text": ["present", None, "also present"],
            "event_time_text": [
                "2024-01-01T01:02:03",
                "2024-02-03T04:05:06",
                "2024-03-05T06:07:08",
            ],
        }
    )
    spec = PipelineSpec.model_validate(
        {
            "name": f"convert_{source_type}_to_{sink_type}",
            "source": {
                "type": source_type,
                "path": str(source),
                **source_extra,
            },
            "transforms": [],
            "sink": {"type": sink_type, "path": str(sink), **sink_extra},
        }
    )
    write_dataframe_fixture(payload, source, spec.source)
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = _read_generated_sink(sink, sink_type, sink_extra)
    assert actual["id"].tolist() == [1, 2, 3]
    assert actual["amount"].tolist() == pytest.approx([10.5, -2.25, 0.0])
    assert actual["enabled"].astype(bool).tolist() == [True, False, True]
    assert actual["optional_text"].isna().tolist() == [False, True, False]
    assert actual["event_time_text"].astype(str).tolist() == payload[
        "event_time_text"
    ].tolist()


@pytest.mark.parametrize(
    "orientation", ["split", "records", "index", "columns", "table"]
)
def test_generated_runtime_reads_every_json_source_orientation(
    tmp_path: Path,
    orientation: str,
) -> None:
    source = tmp_path / f"source_{orientation}.json"
    sink = tmp_path / f"sink_{orientation}.parquet"
    script = tmp_path / f"json_{orientation}.py"
    payload = pd.DataFrame(
        {
            "id": [1, 2],
            "amount": [1.5, None],
            "enabled": [True, False],
            "event_time_text": [
                "2024-01-01T01:02:03",
                "2024-02-03T04:05:06",
            ],
        }
    )
    spec = PipelineSpec.model_validate(
        {
            "name": f"json_source_{orientation}",
            "source": {
                "type": "json",
                "path": str(source),
                "orientation": orientation,
            },
            "transforms": [],
            "sink": {"type": "parquet", "path": str(sink)},
        }
    )
    write_dataframe_fixture(payload, source, spec.source)
    CodeGenerator().generate_file(spec, script)

    completed = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=False
    )

    assert completed.returncode == 0, completed.stdout + completed.stderr
    actual = pd.read_parquet(sink)
    assert actual["id"].tolist() == [1, 2]
    assert actual["amount"].iloc[0] == pytest.approx(1.5)
    assert pd.isna(actual["amount"].iloc[1])
    assert actual["enabled"].tolist() == [True, False]
    assert actual["event_time_text"].tolist() == payload["event_time_text"].tolist()



def test_csv_generated_artifacts_omit_unused_sqlite_imports() -> None:
    """Keep generated CSV pipeline and test imports minimal and lint-clean."""
    spec = pipeline_spec()

    generated_code = CodeGenerator().generate_code(spec)
    generated_test = PipelineTestGenerator().generate_code(spec)

    for artifact in (generated_code, generated_test):
        assert "from contextlib import closing" not in artifact
        assert "import sqlite3" not in artifact
        ast.parse(artifact)
