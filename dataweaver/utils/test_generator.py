"""Deterministic mock-data and pytest generation for DataWeaver pipelines."""

from __future__ import annotations

from dataclasses import dataclass, field
from io import StringIO
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

import pandas as pd
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from dataweaver.schemas import PipelineSpec

_TEST_TEMPLATE_NAME = "test_pipeline.py.jinja"
_MINIMUM_ROWS = 6


@dataclass
class _ColumnPlan:
    """Mock-data requirements for one original source column."""

    name: str
    filters: list[tuple[str, str | int | float | bool]] = field(
        default_factory=list
    )
    requires_numeric: bool = False
    requires_null: bool = False


def _analyze_columns(spec: PipelineSpec) -> list[_ColumnPlan]:
    """Infer source columns and requirements from ordered transform lineage."""
    active: dict[str, str] = {}
    retired: set[str] = set()
    plans: dict[str, _ColumnPlan] = {}

    def require(column: str) -> _ColumnPlan:
        if column in active:
            return plans[active[column]]
        if column in retired:
            raise ValueError(
                f"Cannot generate mock data: column '{column}' is referenced after "
                "it was renamed away"
            )
        active[column] = column
        plans[column] = _ColumnPlan(name=column)
        return plans[column]

    for index, step in enumerate(spec.transforms, start=1):
        if step.type == "filter":
            assert step.column is not None
            assert step.operator is not None
            assert step.value is not None
            require(step.column).filters.append((step.operator, step.value))
        elif step.type == "drop_null":
            assert step.columns is not None
            for column in step.columns:
                require(column).requires_null = True
        elif step.type == "math_operation":
            assert step.column is not None
            require(step.column).requires_numeric = True
        elif step.type == "rename_column":
            assert step.column is not None
            assert step.new_name is not None
            source_plan = require(step.column)
            if step.new_name in active:
                raise ValueError(
                    "Cannot generate mock data: "
                    f"step {index} rename destination already exists: {step.new_name}"
                )
            del active[step.column]
            retired.add(step.column)
            retired.discard(step.new_name)
            active[step.new_name] = source_plan.name

    if not plans:
        plans["id"] = _ColumnPlan(name="id")
    return list(plans.values())


def _column_kind(plan: _ColumnPlan) -> str:
    """Choose one CSV-stable scalar domain for a source column."""
    value_kinds: set[str] = set()
    for _, value in plan.filters:
        if isinstance(value, bool):
            value_kinds.add("bool")
        elif isinstance(value, (int, float)):
            value_kinds.add("numeric")
        else:
            value_kinds.add("string")

    if plan.requires_numeric:
        if value_kinds - {"numeric"}:
            raise ValueError(
                f"Cannot generate mock data: column '{plan.name}' combines a math "
                "operation with a non-numeric filter"
            )
        return "numeric"
    if len(value_kinds) > 1:
        kinds = ", ".join(sorted(value_kinds))
        raise ValueError(
            f"Cannot generate mock data: column '{plan.name}' has incompatible "
            f"filter value types: {kinds}"
        )
    return next(iter(value_kinds), "numeric")


def _string_before(value: str) -> str:
    """Return a non-empty string ordered before value when one is practical."""
    if not value:
        return value
    first_codepoint = ord(value[0])
    if first_codepoint <= 1:
        return value
    return chr(first_codepoint - 1) + "\uffff"


def _comparison_candidates(
    operator: str,
    value: str | int | float | bool,
) -> tuple[Any, Any]:
    """Return deterministic pass/fail candidates for one filter."""
    if isinstance(value, bool):
        before: Any = False
        after: Any = True
        other: Any = not value
    elif isinstance(value, (int, float)):
        delta = 1.0 if isinstance(value, float) else 1
        before = value - delta
        after = value + delta
        other = after
    else:
        before = _string_before(value)
        after = value + "\uffff"
        other = after

    candidates = {
        "eq": (value, other),
        "ne": (other, value),
        "gt": (after, value),
        "gte": (value, before),
        "lt": (before, value),
        "lte": (value, after),
    }
    return candidates[operator]


def _column_values(plan: _ColumnPlan, row_count: int) -> list[Any]:
    """Create deterministic values satisfying a column's edge-case plan."""
    kind = _column_kind(plan)
    candidates: list[Any] = []
    for operator, value in plan.filters:
        passing, failing = _comparison_candidates(operator, value)
        candidates.extend([passing, failing])

    if candidates:
        default = candidates[0]
    elif kind == "bool":
        default = True
    elif kind == "string":
        default = "value"
    else:
        default = 1

    values = candidates[:row_count]
    while len(values) < row_count:
        if kind == "numeric" and not plan.filters:
            values.append(len(values) + 1)
        else:
            values.append(default)

    if plan.requires_null:
        values[-1] = None
    return values


def _apply_transforms(input_df: pd.DataFrame, spec: PipelineSpec) -> pd.DataFrame:
    """Apply the generated runtime's pandas semantics to a dataframe copy."""
    dataframe = input_df.copy(deep=True)
    for index, step in enumerate(spec.transforms, start=1):
        if step.type == "filter":
            assert step.column is not None
            assert step.operator is not None
            series = dataframe[step.column]
            if step.operator == "eq":
                mask = series == step.value
            elif step.operator == "ne":
                mask = series != step.value
            elif step.operator == "gt":
                mask = series > step.value
            elif step.operator == "gte":
                mask = series >= step.value
            elif step.operator == "lt":
                mask = series < step.value
            else:
                mask = series <= step.value
            dataframe = dataframe.loc[mask].copy()
        elif step.type == "drop_null":
            assert step.columns is not None
            dataframe = dataframe.dropna(subset=step.columns)
        elif step.type == "math_operation":
            assert step.column is not None
            assert step.operation is not None
            if step.operation == "add":
                dataframe[step.column] = dataframe[step.column] + step.value
            else:
                dataframe[step.column] = dataframe[step.column] * step.value
        elif step.type == "rename_column":
            assert step.column is not None
            assert step.new_name is not None
            if step.new_name in dataframe.columns:
                raise ValueError(
                    f"step {index} rename_column: destination column already exists: "
                    f"{step.new_name}"
                )
            dataframe = dataframe.rename(
                columns={step.column: step.new_name}
            )
    return dataframe.reset_index(drop=True)


def generate_mock_data(spec: PipelineSpec) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Create deterministic edge-case input and exact expected output dataframes."""
    if not isinstance(spec, PipelineSpec):
        raise TypeError("spec must be a validated PipelineSpec instance")

    plans = _analyze_columns(spec)
    row_count = max(
        _MINIMUM_ROWS,
        max((len(plan.filters) * 2 + 2 for plan in plans), default=0),
    )
    input_df = pd.DataFrame(
        {
            plan.name: _column_values(plan, row_count)
            for plan in plans
        }
    )
    csv_buffer = StringIO()
    input_df.to_csv(csv_buffer, index=False, lineterminator="\n")
    csv_buffer.seek(0)
    runtime_input_df = pd.read_csv(csv_buffer)
    expected_df = _apply_transforms(runtime_input_df, spec)
    return input_df, expected_df


def _relative_artifact_name(value: str | Path, *, label: str) -> str:
    """Require a plain filename that remains relative on Windows and POSIX."""
    text = str(value)
    windows_path = PureWindowsPath(text)
    posix_path = PurePosixPath(text)
    invalid = (
        not text
        or text in {".", ".."}
        or bool(windows_path.drive)
        or bool(windows_path.root)
        or bool(posix_path.root)
        or len(windows_path.parts) != 1
        or len(posix_path.parts) != 1
    )
    if invalid:
        raise ValueError(f"{label} must be a plain filename in the test directory")
    return text


class PipelineTestGenerator:
    """Render standalone pytest modules for generated DataWeaver pipelines."""

    def __init__(self, template_dir: str | Path | None = None) -> None:
        resolved_template_dir = (
            Path(template_dir)
            if template_dir is not None
            else Path(__file__).resolve().parent.parent / "templates"
        )
        self._environment = Environment(
            loader=FileSystemLoader(str(resolved_template_dir)),
            autoescape=False,
            undefined=StrictUndefined,
            trim_blocks=True,
            lstrip_blocks=True,
            keep_trailing_newline=True,
            newline_sequence="\n",
        )
        self._environment.filters["py_repr"] = repr
        self._template = self._environment.get_template(_TEST_TEMPLATE_NAME)

    def generate_code(
        self,
        spec: PipelineSpec,
        *,
        pipeline_path: str | Path = "generated_pipeline.py",
        mock_input_path: str | Path = "mock_input.csv",
        expected_path: str | Path = "mock_expected.csv",
        actual_output_path: str | Path = "mock_output.csv",
    ) -> str:
        """Render deterministic pytest source using relative artifact paths."""
        if not isinstance(spec, PipelineSpec):
            raise TypeError("spec must be a validated PipelineSpec instance")
        paths = {
            "pipeline_path": _relative_artifact_name(
                pipeline_path, label="pipeline_path"
            ),
            "mock_input_path": _relative_artifact_name(
                mock_input_path, label="mock_input_path"
            ),
            "expected_path": _relative_artifact_name(
                expected_path, label="expected_path"
            ),
            "actual_output_path": _relative_artifact_name(
                actual_output_path, label="actual_output_path"
            ),
        }
        return self._template.render(spec=spec, **paths)

    def generate_file(
        self,
        spec: PipelineSpec,
        output_path: str | Path,
        **artifact_paths: str | Path,
    ) -> Path:
        """Render and write a generated pytest module with LF newlines."""
        code = self.generate_code(spec, **artifact_paths)
        destination = Path(output_path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("w", encoding="utf-8", newline="\n") as output_file:
            output_file.write(code)
        return destination
