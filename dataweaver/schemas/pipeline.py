"""Strict schema models for DataWeaver pipeline specifications."""

from __future__ import annotations

from math import isfinite
import os
from pathlib import Path
from typing import Annotated, Any, Literal, TypeAlias

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_serializer,
    model_validator,
)

NonEmptyString: TypeAlias = Annotated[
    str,
    StringConstraints(strict=True, strip_whitespace=True, min_length=1),
]
ScalarValue: TypeAlias = str | int | float | bool
TransformType: TypeAlias = Literal[
    "filter",
    "drop_null",
    "math_operation",
    "rename_column",
    "group_by",
    "string_operation",
    "type_cast",
    "deduplicate",
    "sort",
    "add_column",
    "quality_check",
]
FilterOperator: TypeAlias = Literal["eq", "ne", "gt", "gte", "lt", "lte"]
TransformOperation: TypeAlias = Literal[
    "add",
    "multiply",
    "sum",
    "count",
    "mean",
    "min",
    "max",
    "lower",
    "upper",
    "strip",
    "replace",
    "contains",
]
TargetType: TypeAlias = Literal["int", "float", "str", "bool", "datetime"]
KeepOption: TypeAlias = Literal["first", "last"]
QualityCheck: TypeAlias = Literal[
    "assert_row_count",
    "assert_no_nulls",
    "assert_range",
    "assert_unique",
]
JsonOrientation: TypeAlias = Literal[
    "split",
    "records",
    "index",
    "columns",
    "table",
]


class _StrictModel(BaseModel):
    """Shared strict validation policy for externally supplied specifications."""

    model_config = ConfigDict(extra="forbid", strict=True)


class _IOConfig(_StrictModel):
    """Strict format-specific input/output configuration."""

    type: Literal["csv", "excel", "json", "parquet", "sqlite"]
    path: NonEmptyString
    sheet_name: NonEmptyString | None = None
    orientation: JsonOrientation | None = None
    table: NonEmptyString | None = None

    @model_validator(mode="after")
    def validate_format_shape(self) -> _IOConfig:
        format_fields = {
            "csv": set(),
            "excel": {"sheet_name"},
            "json": {"orientation"},
            "parquet": set(),
            "sqlite": {"table"},
        }
        expected = format_fields[self.type]
        variant_fields = {"sheet_name", "orientation", "table"}
        explicitly_set = self.model_fields_set & variant_fields
        missing = {field for field in expected if getattr(self, field) is None}
        if missing:
            raise ValueError(
                f"{self.type} requires field(s): {', '.join(sorted(missing))}"
            )
        unexpected = explicitly_set - expected
        if unexpected:
            raise ValueError(
                f"{self.type} does not allow field(s): "
                f"{', '.join(sorted(unexpected))}"
            )
        if self.type == "excel" and Path(self.path).suffix.casefold() != ".xlsx":
            raise ValueError("excel path must use the .xlsx extension")
        return self

    @model_serializer(mode="wrap")
    def serialize_format_shape(self, handler: Any) -> dict[str, Any]:
        """Omit fields that do not belong to the selected I/O variant."""
        payload = handler(self)
        for field_name in ("sheet_name", "orientation", "table"):
            if payload.get(field_name) is None:
                payload.pop(field_name, None)
        return payload

    def physical_path_identity(self) -> str:
        """Return the normalized physical path addressed by this configuration."""
        return os.path.normcase(os.path.realpath(os.path.abspath(self.path)))

    def resource_identity(self) -> tuple[str, str, str | None]:
        """Return the case-normalized logical resource identity."""
        resource: str | None = None
        if self.type == "excel":
            resource = self.sheet_name.casefold() if self.sheet_name is not None else None
        elif self.type == "sqlite":
            resource = self.table.casefold() if self.table is not None else None
        return (self.type, self.physical_path_identity(), resource)


class SourceConfig(_IOConfig):
    """Configuration for one supported pipeline input."""


class Aggregation(_StrictModel):
    """One named aggregation in a group_by transform."""

    column: NonEmptyString
    operation: Literal["sum", "count", "mean", "min", "max"]
    alias: NonEmptyString


class QualityCheckParams(_StrictModel):
    """Superset of quality-check parameters, narrowed by the selected check."""

    min: int | float | None = None
    max: int | float | None = None
    columns: list[NonEmptyString] | None = None
    column: NonEmptyString | None = None


class TransformStep(_StrictModel):
    """One validated operation in the ordered transform sequence."""

    type: TransformType
    column: NonEmptyString | None = None
    operator: FilterOperator | None = None
    value: ScalarValue | None = None
    columns: list[NonEmptyString] | None = None
    operation: TransformOperation | None = None
    new_name: NonEmptyString | None = None
    aggregations: list[Aggregation] | None = None
    alias: NonEmptyString | None = None
    old_value: str | None = None
    new_value: str | None = None
    target_type: TargetType | None = None
    keep: KeepOption | None = None
    ascending: bool | None = None
    name: NonEmptyString | None = None
    check: QualityCheck | None = None
    params: QualityCheckParams | None = None

    @model_validator(mode="after")
    def validate_transform_shape(self) -> TransformStep:
        """Require exactly the fields defined for the selected transform type."""
        shape_fields = {
            "filter": {"column", "operator", "value"},
            "drop_null": {"columns"},
            "math_operation": {"column", "operation", "value"},
            "rename_column": {"column", "new_name"},
            "group_by": {"column", "aggregations"},
            "string_operation": {"column", "operation", "alias"},
            "type_cast": {"column", "target_type"},
            "deduplicate": {"columns", "keep"},
            "sort": {"column", "ascending"},
            "add_column": {"name", "value"},
            "quality_check": {"check", "params"},
        }
        all_fields = set().union(*shape_fields.values()) | {"old_value", "new_value"}
        expected = set(shape_fields[self.type])
        if self.type == "string_operation" and self.operation == "replace":
            expected |= {"old_value", "new_value"}
        elif self.type == "string_operation" and self.operation == "contains":
            expected |= {"value"}

        explicitly_set = self.model_fields_set & all_fields
        missing = {
            field_name
            for field_name in expected
            if getattr(self, field_name) is None
        }
        if missing:
            raise ValueError(
                f"{self.type} requires field(s): {', '.join(sorted(missing))}"
            )
        unexpected = explicitly_set - expected
        if unexpected:
            raise ValueError(
                f"{self.type} does not allow field(s): "
                f"{', '.join(sorted(unexpected))}"
            )

        self._validate_operation()
        self._validate_columns()
        self._validate_values()
        self._validate_quality_params()
        return self

    def _validate_operation(self) -> None:
        if self.type == "math_operation" and self.operation not in {"add", "multiply"}:
            raise ValueError("math_operation operation must be add or multiply")
        if self.type == "string_operation" and self.operation not in {
            "lower", "upper", "strip", "replace", "contains"
        }:
            raise ValueError(
                "string_operation operation must be lower, upper, strip, replace, "
                "or contains"
            )

    def _validate_columns(self) -> None:
        if self.type in {"drop_null", "deduplicate"}:
            assert self.columns is not None
            if not self.columns:
                raise ValueError(f"{self.type} requires at least one column")
            if len(self.columns) != len(set(self.columns)):
                raise ValueError(f"{self.type} columns must not contain duplicates")
        if self.type == "group_by":
            assert self.aggregations is not None
            if not self.aggregations:
                raise ValueError("group_by requires at least one aggregation")
            aliases = [aggregation.alias for aggregation in self.aggregations]
            if len(aliases) != len(set(aliases)):
                raise ValueError("group_by aggregation aliases must be unique")
            if self.column in aliases:
                raise ValueError(
                    "group_by aggregation aliases must differ from the grouping column"
                )

    def _validate_values(self) -> None:
        if self.type == "math_operation":
            if isinstance(self.value, bool) or not isinstance(self.value, (int, float)):
                raise ValueError("math_operation value must be a number, not a boolean")
        if self.type == "string_operation":
            if self.operation == "contains" and not isinstance(self.value, str):
                raise ValueError("string_operation contains value must be a string")
        if self.type in {"math_operation", "filter", "add_column"}:
            value = self.value
            if isinstance(value, float) and not isfinite(value):
                raise ValueError(f"{self.type} value must be finite")
        if self.type == "rename_column" and self.column == self.new_name:
            raise ValueError("rename_column source and destination must differ")

    def _validate_quality_params(self) -> None:
        if self.type != "quality_check":
            return
        assert self.check is not None
        assert self.params is not None
        parameter_fields = {"min", "max", "columns", "column"}
        explicitly_set = self.params.model_fields_set & parameter_fields
        provided = {
            field
            for field in parameter_fields
            if getattr(self.params, field) is not None
        }
        allowed = {
            "assert_row_count": {"min", "max"},
            "assert_no_nulls": {"columns"},
            "assert_range": {"column", "min", "max"},
            "assert_unique": {"columns"},
        }[self.check]
        unexpected = explicitly_set - allowed
        if unexpected:
            raise ValueError(
                f"{self.check} does not allow param(s): "
                f"{', '.join(sorted(unexpected))}"
            )
        if self.check in {"assert_row_count", "assert_range"}:
            if not ({"min", "max"} & provided):
                raise ValueError(f"{self.check} requires at least one of min or max")
        if self.check == "assert_range" and self.params.column is None:
            raise ValueError("assert_range requires param: column")
        if self.check in {"assert_no_nulls", "assert_unique"}:
            if self.params.columns is None:
                raise ValueError(f"{self.check} requires param: columns")
            assert self.params.columns is not None
            if not self.params.columns:
                raise ValueError(f"{self.check} columns must not be empty")
            if len(self.params.columns) != len(set(self.params.columns)):
                raise ValueError(f"{self.check} columns must not contain duplicates")

        for bound_name in ("min", "max"):
            bound = getattr(self.params, bound_name)
            if bound is None:
                continue
            if isinstance(bound, bool) or not isinstance(bound, (int, float)):
                raise ValueError(f"{self.check} {bound_name} must be numeric")
            if not isfinite(bound):
                raise ValueError(f"{self.check} {bound_name} must be finite")
            if self.check == "assert_row_count" and (
                not isinstance(bound, int) or bound < 0
            ):
                raise ValueError(
                    f"assert_row_count {bound_name} must be a non-negative integer"
                )
        if (
            self.params.min is not None
            and self.params.max is not None
            and self.params.min > self.params.max
        ):
            raise ValueError(f"{self.check} min must not exceed max")


class SinkConfig(_IOConfig):
    """Configuration for one supported pipeline output."""


class PipelineSpec(_StrictModel):
    """Complete, ordered ETL pipeline contract."""

    name: NonEmptyString
    source: SourceConfig
    transforms: list[TransformStep] = Field(default_factory=list)
    sink: SinkConfig

    @model_validator(mode="after")
    def source_and_sink_must_differ(self) -> PipelineSpec:
        """Allow a shared path only for genuinely distinct container resources."""
        if self.source.physical_path_identity() != self.sink.physical_path_identity():
            return self
        distinct_excel_sheets = (
            self.source.type == self.sink.type == "excel"
            and self.source.sheet_name is not None
            and self.sink.sheet_name is not None
            and self.source.sheet_name.casefold() != self.sink.sheet_name.casefold()
        )
        distinct_sqlite_tables = (
            self.source.type == self.sink.type == "sqlite"
            and self.source.table is not None
            and self.sink.table is not None
            and self.source.table.casefold() != self.sink.table.casefold()
        )
        if not (distinct_excel_sheets or distinct_sqlite_tables):
            raise ValueError("source and sink logical resources must differ")
        return self
