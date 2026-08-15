"""Deterministic mock-data and pytest generation for DataWeaver pipelines."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, field
from io import StringIO
from math import ceil, floor
from pathlib import Path, PurePosixPath, PureWindowsPath
import sqlite3
from tempfile import TemporaryDirectory
from typing import Any

import pandas as pd
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from dataweaver.schemas import PipelineSpec, SinkConfig, SourceConfig

_TEST_TEMPLATE_NAME = "test_pipeline.py.jinja"
_MINIMUM_ROWS = 6


class _MockQualityError(ValueError):
    """Internal signal used to resize deterministic quality-check fixtures."""


_FORMAT_EXTENSIONS = {
    "csv": ".csv",
    "excel": ".xlsx",
    "json": ".json",
    "parquet": ".parquet",
    "sqlite": ".sqlite",
}


@dataclass
class _ColumnPlan:
    """Mock-data requirements for one original source column."""

    name: str
    filters: list[tuple[str, str | int | float | bool]] = field(default_factory=list)
    requires_numeric: bool = False
    requires_string: bool = False
    requires_null: bool = False
    duplicate: bool = False
    requires_non_monotonic: bool = False
    row_marker: bool = False
    group_key: bool = False
    group_size: int = 2
    protect_aggregation: bool = False
    target_type: str | None = None
    range_min: int | float | None = None
    range_max: int | float | None = None
    string_seeds: list[str] = field(default_factory=list)


@dataclass
class _ArithmeticLineage:
    """Affine relationship between a current column and its source values."""

    plan: _ColumnPlan
    scale: int | float = 1
    offset: int | float = 0

    def apply(self, operation: str, value: int | float) -> None:
        if operation == "add":
            self.offset += value
        else:
            self.scale *= value
            self.offset *= value


@dataclass
class _AggregationLineage:
    """Source arithmetic plus arithmetic applied to one grouped result."""

    source: _ArithmeticLineage
    operation: str
    group_plan: _ColumnPlan | None
    result_scale: int | float = 1
    result_offset: int | float = 0

    def apply(self, operation: str, value: int | float) -> None:
        if operation == "add":
            self.result_offset += value
        else:
            self.result_scale *= value
            self.result_offset *= value

    def effective_affine(self) -> tuple[int | float, int | float]:
        group_factor = (
            self.group_plan.group_size
            if self.operation == "sum" and self.group_plan is not None
            else 1
        )
        return (
            self.result_scale * group_factor * self.source.scale,
            self.result_scale * group_factor * self.source.offset + self.result_offset,
        )


def _unsatisfiable_range(step_index: int, column: str) -> ValueError:
    return ValueError(
        "Cannot generate mock data: "
        f"step {step_index} assert_range on '{column}' is mathematically unsatisfiable"
    )


def _constrain_source_range(
    lineage: _ArithmeticLineage,
    minimum: int | float | None,
    maximum: int | float | None,
    *,
    step_index: int,
    column: str,
    effective_affine: tuple[int | float, int | float] | None = None,
) -> None:
    """Invert a final inclusive range and intersect it with source bounds."""
    scale, offset = effective_affine or (lineage.scale, lineage.offset)
    if scale == 0:
        if (minimum is not None and offset < minimum) or (
            maximum is not None and offset > maximum
        ):
            raise _unsatisfiable_range(step_index, column)
        return

    source_minimum: int | float | None
    source_maximum: int | float | None
    if scale > 0:
        source_minimum = (minimum - offset) / scale if minimum is not None else None
        source_maximum = (maximum - offset) / scale if maximum is not None else None
    else:
        source_minimum = (maximum - offset) / scale if maximum is not None else None
        source_maximum = (minimum - offset) / scale if minimum is not None else None

    plan = lineage.plan
    if source_minimum is not None:
        plan.range_min = (
            source_minimum
            if plan.range_min is None
            else max(plan.range_min, source_minimum)
        )
    if source_maximum is not None:
        plan.range_max = (
            source_maximum
            if plan.range_max is None
            else min(plan.range_max, source_maximum)
        )
    if (
        plan.range_min is not None
        and plan.range_max is not None
        and plan.range_min > plan.range_max
    ):
        raise _unsatisfiable_range(step_index, column)


def _constrain_count_group_size(
    lineage: _AggregationLineage,
    minimum: int | float | None,
    maximum: int | float | None,
    *,
    step_index: int,
    column: str,
) -> None:
    """Choose a positive integer group size satisfying a transformed count range."""
    assert lineage.group_plan is not None
    scale = lineage.result_scale
    offset = lineage.result_offset
    if scale == 0:
        if (minimum is not None and offset < minimum) or (
            maximum is not None and offset > maximum
        ):
            raise _unsatisfiable_range(step_index, column)
        return

    if scale > 0:
        lower = (minimum - offset) / scale if minimum is not None else 1
        upper = (maximum - offset) / scale if maximum is not None else None
    else:
        lower = (maximum - offset) / scale if maximum is not None else 1
        upper = (minimum - offset) / scale if minimum is not None else None
    candidate = max(1, ceil(lower))
    if upper is not None and candidate > floor(upper):
        raise _unsatisfiable_range(step_index, column)
    lineage.group_plan.group_size = candidate


def _invert_affine_filter(
    lineage: _ArithmeticLineage,
    operator: str,
    value: str | int | float | bool,
    *,
    step_index: int,
    column: str,
) -> tuple[str, str | int | float | bool]:
    """Map a current numeric filter back into its original source domain."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        if lineage.scale != 1 or lineage.offset != 0:
            raise ValueError(
                "Cannot generate mock data: "
                f"step {step_index} filter on '{column}' compares an arithmetically "
                "transformed column with a non-numeric value"
            )
        return operator, value
    if lineage.scale == 0:
        raise ValueError(
            "Cannot generate mock data: "
            f"step {step_index} filter on '{column}' cannot contain both passing and "
            "failing rows after multiplication by zero"
        )
    source_value = (value - lineage.offset) / lineage.scale
    if lineage.scale < 0:
        operator = {
            "eq": "eq",
            "ne": "ne",
            "gt": "lt",
            "gte": "lte",
            "lt": "gt",
            "lte": "gte",
        }[operator]
    return operator, source_value


def _analyze_columns(spec: PipelineSpec) -> list[_ColumnPlan]:
    """Infer source columns and requirements from ordered transform lineage."""
    active: dict[str, _ColumnPlan | None] = {}
    arithmetic_lineage: dict[str, _ArithmeticLineage] = {}
    aggregation_lineage: dict[str, _AggregationLineage] = {}
    string_lineage: dict[str, _ColumnPlan] = {}
    retired: set[str] = set()
    plans: dict[str, _ColumnPlan] = {}

    def require(column: str) -> _ColumnPlan | None:
        if column in active:
            return active[column]
        if column in retired:
            raise ValueError(
                f"Cannot generate mock data: column '{column}' is referenced after "
                "it was renamed away"
            )
        plan = _ColumnPlan(name=column)
        active[column] = plan
        arithmetic_lineage[column] = _ArithmeticLineage(plan)
        string_lineage[column] = plan
        plans[column] = plan
        return plan

    for index, step in enumerate(spec.transforms, start=1):
        if step.type == "filter":
            assert step.column is not None and step.operator is not None
            plan = require(step.column)
            if plan is not None:
                source_filter = (step.operator, step.value)
                if step.column in arithmetic_lineage:
                    source_filter = _invert_affine_filter(
                        arithmetic_lineage[step.column],
                        step.operator,
                        step.value,  # type: ignore[arg-type]
                        step_index=index,
                        column=step.column,
                    )
                plan.filters.append(source_filter)  # type: ignore[arg-type]
        elif step.type == "drop_null":
            assert step.columns is not None
            for column in step.columns:
                plan = require(column)
                if plan is not None:
                    plan.requires_null = True
        elif step.type == "math_operation":
            assert step.column is not None and step.operation is not None
            assert isinstance(step.value, (int, float)) and not isinstance(
                step.value, bool
            )
            plan = require(step.column)
            if plan is not None:
                plan.requires_numeric = True
            if step.column in arithmetic_lineage:
                arithmetic_lineage[step.column].apply(step.operation, step.value)
            elif step.column in aggregation_lineage:
                aggregation_lineage[step.column].apply(step.operation, step.value)
        elif step.type == "rename_column":
            assert step.column is not None and step.new_name is not None
            source_plan = require(step.column)
            if step.new_name in active:
                raise ValueError(
                    "Cannot generate mock data: "
                    f"step {index} rename destination already exists: {step.new_name}"
                )
            del active[step.column]
            retired.add(step.column)
            retired.discard(step.new_name)
            active[step.new_name] = source_plan
            if step.column in arithmetic_lineage:
                arithmetic_lineage[step.new_name] = arithmetic_lineage.pop(step.column)
            if step.column in aggregation_lineage:
                aggregation_lineage[step.new_name] = aggregation_lineage.pop(
                    step.column
                )
            if step.column in string_lineage:
                string_lineage[step.new_name] = string_lineage.pop(step.column)
            else:
                string_lineage.pop(step.new_name, None)
        elif step.type == "group_by":
            assert step.column is not None and step.aggregations is not None
            group_plan = require(step.column)
            if group_plan is not None:
                group_plan.group_key = True
            grouped_active: dict[str, _ColumnPlan | None] = {step.column: group_plan}
            grouped_arithmetic: dict[str, _ArithmeticLineage] = {}
            if step.column in arithmetic_lineage:
                grouped_arithmetic[step.column] = arithmetic_lineage[step.column]
            grouped_string_lineage: dict[str, _ColumnPlan] = {}
            if step.column in string_lineage:
                grouped_string_lineage[step.column] = string_lineage[step.column]
            grouped_lineage: dict[str, _AggregationLineage] = {}
            for aggregation in step.aggregations:
                plan = require(aggregation.column)
                if plan is not None:
                    if aggregation.operation != "count":
                        plan.requires_numeric = True
                    grouped_lineage[aggregation.alias] = _AggregationLineage(
                        source=arithmetic_lineage[aggregation.column],
                        operation=aggregation.operation,
                        group_plan=group_plan,
                    )
                grouped_active[aggregation.alias] = None
            active = grouped_active
            arithmetic_lineage = grouped_arithmetic
            aggregation_lineage = grouped_lineage
            string_lineage = grouped_string_lineage
        elif step.type == "string_operation":
            assert step.column is not None and step.alias is not None
            plan = require(step.column)
            if plan is None:
                plan = string_lineage.get(step.column)
            if plan is not None:
                plan.requires_string = True
                if step.operation == "replace" and step.old_value is not None:
                    plan.string_seeds.append(step.old_value + " sample")
                elif step.operation == "contains" and isinstance(step.value, str):
                    plan.string_seeds.append("prefix " + step.value + " suffix")
            active[step.alias] = None
            arithmetic_lineage.pop(step.alias, None)
            aggregation_lineage.pop(step.alias, None)
            if plan is not None and step.operation != "contains":
                string_lineage[step.alias] = plan
            else:
                string_lineage.pop(step.alias, None)
        elif step.type == "type_cast":
            assert step.column is not None and step.target_type is not None
            plan = require(step.column)
            if plan is not None:
                plan.target_type = step.target_type
        elif step.type == "deduplicate":
            assert step.columns is not None
            for column in step.columns:
                plan = require(column)
                if plan is not None:
                    plan.duplicate = True
        elif step.type == "sort":
            assert step.column is not None
            plan = require(step.column)
            if plan is not None:
                plan.requires_non_monotonic = True
        elif step.type == "add_column":
            assert step.name is not None
            active[step.name] = None
            arithmetic_lineage.pop(step.name, None)
            aggregation_lineage.pop(step.name, None)
            string_lineage.pop(step.name, None)
        elif step.type == "quality_check":
            assert step.check is not None and step.params is not None
            if step.check in {"assert_no_nulls", "assert_unique"}:
                assert step.params.columns is not None
                for column in step.params.columns:
                    require(column)
            elif step.check == "assert_range":
                assert step.params.column is not None
                column = step.params.column
                plan = require(column)
                minimum = step.params.min
                maximum = step.params.max
                if column in arithmetic_lineage:
                    lineage = arithmetic_lineage[column]
                    lineage.plan.requires_numeric = True
                    _constrain_source_range(
                        lineage,
                        minimum,
                        maximum,
                        step_index=index,
                        column=column,
                    )
                elif column in aggregation_lineage:
                    grouped = aggregation_lineage[column]
                    grouped.source.plan.protect_aggregation = True
                    if grouped.operation == "count":
                        _constrain_count_group_size(
                            grouped,
                            minimum,
                            maximum,
                            step_index=index,
                            column=column,
                        )
                    else:
                        grouped.source.plan.requires_numeric = True
                        _constrain_source_range(
                            grouped.source,
                            minimum,
                            maximum,
                            step_index=index,
                            column=column,
                            effective_affine=grouped.effective_affine(),
                        )
                elif plan is not None:
                    plan.requires_numeric = True

    if any(plan.duplicate for plan in plans.values()):
        marker_name = "__dataweaver_row_marker"
        suffix = 2
        while marker_name in plans:
            marker_name = f"__dataweaver_row_marker_{suffix}"
            suffix += 1
        plans[marker_name] = _ColumnPlan(name=marker_name, row_marker=True)
    if not plans:
        plans["id"] = _ColumnPlan(name="id")
    return list(plans.values())


def _column_kind(plan: _ColumnPlan) -> str:
    """Choose a serialization-stable scalar domain for a source column."""
    if plan.target_type == "datetime":
        return "datetime"
    if plan.requires_string:
        return "string"
    value_kinds: set[str] = set()
    for _, value in plan.filters:
        if isinstance(value, bool):
            value_kinds.add("bool")
        elif isinstance(value, (int, float)):
            value_kinds.add("numeric")
        else:
            value_kinds.add("string")
    if plan.requires_numeric or plan.target_type in {"int", "float", "str", "bool"}:
        if value_kinds - {"numeric"}:
            raise ValueError(
                f"Cannot generate mock data: column '{plan.name}' combines a numeric "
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
    return {
        "eq": (value, other),
        "ne": (other, value),
        "gt": (after, value),
        "gte": (value, before),
        "lt": (before, value),
        "lte": (value, after),
    }[operator]


def _value_satisfies_filters(
    value: Any,
    filters: list[tuple[str, str | int | float | bool]],
) -> bool:
    """Return whether one scalar satisfies every ordered filter constraint."""
    try:
        for operator, target in filters:
            if operator == "eq" and value != target:
                return False
            if operator == "ne" and value == target:
                return False
            if operator == "gt" and not value > target:
                return False
            if operator == "gte" and not value >= target:
                return False
            if operator == "lt" and not value < target:
                return False
            if operator == "lte" and not value <= target:
                return False
        return True
    except TypeError:
        return False


def _value_satisfies_plan(value: Any, plan: _ColumnPlan) -> bool:
    """Return whether one scalar satisfies filters and downstream range bounds."""
    if not _value_satisfies_filters(value, plan.filters):
        return False
    try:
        if plan.range_min is not None and value < plan.range_min:
            return False
        if plan.range_max is not None and value > plan.range_max:
            return False
    except TypeError:
        return False
    return True


def _numeric_values(plan: _ColumnPlan, row_count: int) -> list[int | float]:
    if plan.target_type == "bool" and plan.range_min is None and plan.range_max is None:
        return [index % 2 for index in range(row_count)]

    upper = plan.range_max
    if plan.range_min is not None:
        lower = plan.range_min
    elif upper is not None:
        lower = min(1, upper - max(row_count - 1, 0))
    else:
        lower = 1
    if upper is not None and lower > upper:
        raise ValueError(f"Cannot generate mock data for empty range on '{plan.name}'")
    if upper is None:
        values: list[int | float] = [lower + index for index in range(row_count)]
    elif upper == lower:
        values = [lower] * row_count
    else:
        span = upper - lower
        values = [
            lower + (span * index / max(row_count - 1, 1)) for index in range(row_count)
        ]
    if (
        plan.target_type == "int"
        and plan.range_min is None
        and plan.range_max is None
        and not plan.filters
    ):
        values = [value + 0.5 for value in values]
    elif plan.target_type in {"float", "str"}:
        values = [int(value) for value in values]
    return values


def _column_values(plan: _ColumnPlan, row_count: int) -> list[Any]:
    """Create deterministic values satisfying a column's edge-case plan."""
    kind = _column_kind(plan)
    if plan.row_marker:
        values: list[Any] = [f"row_{index}" for index in range(row_count)]
    elif plan.group_key:
        values = [
            f"group_{index // plan.group_size + 1}" for index in range(row_count)
        ]
    elif kind == "datetime":
        values = [f"2024-01-{index + 1:02d}" for index in range(row_count)]
    elif kind == "bool":
        values = [index % 2 == 0 for index in range(row_count)]
    elif kind == "string":
        seeds = [*plan.string_seeds, " Alpha ", "Beta", "gamma"]
        seeds = list(dict.fromkeys(seeds))
        values = [seeds[index % len(seeds)] for index in range(row_count)]
    else:
        values = _numeric_values(plan, row_count)

    candidates: list[Any] = []
    for operator, value in plan.filters:
        passing, failing = _comparison_candidates(operator, value)
        candidates.extend([passing, failing])
    repeated_value = next(
        (
            candidate
            for candidate in [*values, *candidates]
            if _value_satisfies_plan(candidate, plan)
        ),
        candidates[0] if candidates else (values[0] if values else None),
    )
    if plan.protect_aggregation:
        values = [repeated_value for _ in range(row_count)]
    else:
        if candidates:
            for index, candidate in enumerate(candidates[:row_count]):
                values[index] = candidate
            for index in range(len(candidates), row_count):
                values[index] = repeated_value

    if plan.requires_non_monotonic and len(values) >= 4:
        values = values[::2] + values[1::2]
    if plan.duplicate and not plan.protect_aggregation and row_count >= 2:
        values[1] = values[0]
    if plan.requires_null and not plan.protect_aggregation and values:
        values[-1] = None
    return values


def _apply_transforms(input_df: pd.DataFrame, spec: PipelineSpec) -> pd.DataFrame:
    """Apply the generated runtime's pandas semantics to a dataframe copy."""
    dataframe = input_df.copy(deep=True)
    for index, step in enumerate(spec.transforms, start=1):
        if step.type == "filter":
            series = dataframe[step.column]
            masks = {
                "eq": series == step.value,
                "ne": series != step.value,
                "gt": series > step.value,
                "gte": series >= step.value,
                "lt": series < step.value,
                "lte": series <= step.value,
            }
            dataframe = dataframe.loc[masks[step.operator]].copy()
        elif step.type == "drop_null":
            dataframe = dataframe.dropna(subset=step.columns)
        elif step.type == "math_operation":
            if step.operation == "add":
                dataframe[step.column] = dataframe[step.column] + step.value
            else:
                dataframe[step.column] = dataframe[step.column] * step.value
        elif step.type == "rename_column":
            if step.new_name in dataframe.columns:
                raise ValueError(
                    f"step {index} rename_column: destination column already exists: "
                    f"{step.new_name}"
                )
            dataframe = dataframe.rename(columns={step.column: step.new_name})
        elif step.type == "group_by":
            named = {
                aggregation.alias: (aggregation.column, aggregation.operation)
                for aggregation in step.aggregations or []
            }
            dataframe = dataframe.groupby(
                step.column, as_index=False, dropna=False
            ).agg(**named)
        elif step.type == "string_operation":
            series = dataframe[step.column]
            if step.operation == "lower":
                dataframe[step.alias] = series.str.lower()
            elif step.operation == "upper":
                dataframe[step.alias] = series.str.upper()
            elif step.operation == "strip":
                dataframe[step.alias] = series.str.strip()
            elif step.operation == "replace":
                dataframe[step.alias] = series.str.replace(
                    step.old_value, step.new_value, regex=False
                )
            else:
                dataframe[step.alias] = series.str.contains(
                    step.value, regex=False, na=False
                )
        elif step.type == "type_cast":
            if step.target_type == "datetime":
                dataframe[step.column] = pd.to_datetime(dataframe[step.column])
            else:
                cast_type = {"int": int, "float": float, "str": str, "bool": bool}[
                    step.target_type
                ]
                dataframe[step.column] = dataframe[step.column].astype(cast_type)
        elif step.type == "deduplicate":
            dataframe = dataframe.drop_duplicates(subset=step.columns, keep=step.keep)
        elif step.type == "sort":
            dataframe = dataframe.sort_values(by=step.column, ascending=step.ascending)
        elif step.type == "add_column":
            dataframe[step.name] = step.value
        elif step.type == "quality_check":
            _assert_quality(dataframe, step, index)
    return dataframe.reset_index(drop=True)


def _range_type_names(series: pd.Series) -> list[str]:
    """Return non-numeric or boolean value types forbidden by assert_range."""
    invalid_types = {
        type(value).__name__
        for value in series.dropna()
        if pd.api.types.is_bool(value) or not pd.api.types.is_number(value)
    }
    return sorted(invalid_types)


def _assert_quality(dataframe: pd.DataFrame, step: Any, index: int) -> None:
    params = step.params
    if step.check == "assert_row_count":
        if params.min is not None and len(dataframe) < params.min:
            raise _MockQualityError(f"Mock data cannot satisfy row-count minimum at step {index}")
        if params.max is not None and len(dataframe) > params.max:
            raise _MockQualityError(f"Mock data cannot satisfy row-count maximum at step {index}")
    elif step.check == "assert_no_nulls":
        if dataframe[params.columns].isna().any().any():
            raise _MockQualityError(f"Mock data cannot satisfy no-nulls check at step {index}")
    elif step.check == "assert_range":
        series = dataframe[params.column]
        invalid_types = _range_type_names(series)
        if invalid_types:
            raise _MockQualityError(
                f"step {index} assert_range failed for column {params.column}: "
                "expected non-boolean numeric values, found type(s): "
                + ", ".join(invalid_types)
            )
        invalid = series.isna()
        if params.min is not None:
            invalid |= series < params.min
        if params.max is not None:
            invalid |= series > params.max
        if invalid.any():
            raise _MockQualityError(f"Mock data cannot satisfy range check at step {index}")
    elif dataframe.duplicated(subset=params.columns, keep=False).any():
        raise _MockQualityError(f"Mock data cannot satisfy uniqueness check at step {index}")


def write_dataframe_fixture(
    dataframe: pd.DataFrame,
    path: str | Path,
    config: SourceConfig | SinkConfig,
) -> Path:
    """Serialize a dataframe exactly as the generated runtime handles a format."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if config.type == "csv":
        dataframe.to_csv(destination, index=False, lineterminator="\n")
    elif config.type == "excel":
        dataframe.to_excel(destination, sheet_name=config.sheet_name, index=False)
    elif config.type == "json":
        dataframe.to_json(destination, orient=config.orientation)
    elif config.type == "parquet":
        dataframe.to_parquet(destination, index=False)
    else:
        with closing(sqlite3.connect(destination)) as connection:
            dataframe.to_sql(config.table, connection, if_exists="replace", index=False)
    return destination


def _read_dataframe_fixture(
    path: str | Path,
    config: SourceConfig | SinkConfig,
) -> pd.DataFrame:
    source = Path(path)
    if config.type == "csv":
        return pd.read_csv(source)
    if config.type == "excel":
        return pd.read_excel(source, sheet_name=config.sheet_name)
    if config.type == "json":
        return pd.read_json(source, orient=config.orientation)
    if config.type == "parquet":
        return pd.read_parquet(source)
    with closing(sqlite3.connect(source)) as connection:
        quoted = '"' + config.table.replace('"', '""') + '"'
        return pd.read_sql_query(f"SELECT * FROM {quoted}", connection)


def _normalize_source(input_df: pd.DataFrame, spec: PipelineSpec) -> pd.DataFrame:
    if spec.source.type == "csv":
        csv_buffer = StringIO()
        input_df.to_csv(csv_buffer, index=False, lineterminator="\n")
        csv_buffer.seek(0)
        return pd.read_csv(csv_buffer)
    with TemporaryDirectory(prefix="dataweaver-mock-") as temporary_directory:
        path = Path(temporary_directory) / ("source" + _FORMAT_EXTENSIONS[spec.source.type])
        write_dataframe_fixture(input_df, path, spec.source)
        return _read_dataframe_fixture(path, spec.source)


def generate_mock_data(spec: PipelineSpec) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Create deterministic input and exact expected output dataframes."""
    if not isinstance(spec, PipelineSpec):
        raise TypeError("spec must be a validated PipelineSpec instance")
    plans = _analyze_columns(spec)
    row_minimums = [
        step.params.min
        for step in spec.transforms
        if step.type == "quality_check"
        and step.check == "assert_row_count"
        and step.params.min is not None
    ]
    base_row_count = max(
        _MINIMUM_ROWS,
        max((len(plan.filters) * 2 + 2 for plan in plans), default=0),
        max(row_minimums, default=0),
    )
    allow_zero_rows = any(
        step.type == "quality_check"
        and step.check == "assert_row_count"
        and step.params.max == 0
        for step in spec.transforms
    )
    descending_counts = range(
        base_row_count - 1,
        -1 if allow_zero_rows else 0,
        -1,
    )
    candidate_counts = [
        base_row_count,
        *descending_counts,
        *range(base_row_count + 1, base_row_count * 4 + 21),
    ]
    last_quality_error: _MockQualityError | None = None
    for row_count in candidate_counts:
        input_df = pd.DataFrame(
            {plan.name: _column_values(plan, row_count) for plan in plans}
        )
        runtime_input_df = _normalize_source(input_df, spec)
        try:
            expected_df = _apply_transforms(runtime_input_df, spec)
        except _MockQualityError as exc:
            last_quality_error = exc
            continue
        return input_df, expected_df
    raise ValueError(
        "Cannot generate deterministic mock data satisfying all quality checks"
    ) from last_quality_error


def artifact_names_for_spec(spec: PipelineSpec) -> dict[str, str]:
    """Return fixed extension-matched verification artifact names."""
    if not isinstance(spec, PipelineSpec):
        raise TypeError("spec must be a validated PipelineSpec instance")
    source_extension = _FORMAT_EXTENSIONS[spec.source.type]
    sink_extension = _FORMAT_EXTENSIONS[spec.sink.type]
    return {
        "mock_input": "mock_input" + source_extension,
        "mock_expected": "mock_expected" + sink_extension,
        "mock_output": "mock_output" + sink_extension,
        "test": "test_pipeline.py",
    }


def _relative_artifact_name(value: str | Path, *, label: str) -> str:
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
        mock_input_path: str | Path | None = None,
        expected_path: str | Path | None = None,
        actual_output_path: str | Path | None = None,
    ) -> str:
        """Render deterministic pytest source using relative artifact paths."""
        if not isinstance(spec, PipelineSpec):
            raise TypeError("spec must be a validated PipelineSpec instance")
        names = artifact_names_for_spec(spec)
        paths = {
            "pipeline_path": _relative_artifact_name(pipeline_path, label="pipeline_path"),
            "mock_input_path": _relative_artifact_name(
                mock_input_path or names["mock_input"], label="mock_input_path"
            ),
            "expected_path": _relative_artifact_name(
                expected_path or names["mock_expected"], label="expected_path"
            ),
            "actual_output_path": _relative_artifact_name(
                actual_output_path or names["mock_output"], label="actual_output_path"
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
