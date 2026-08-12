"""Pydantic models for DataWeaver pipeline specifications."""

from __future__ import annotations

from math import isfinite
from typing import Annotated, Literal, TypeAlias

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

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
]
FilterOperator: TypeAlias = Literal["eq", "ne", "gt", "gte", "lt", "lte"]
MathOperation: TypeAlias = Literal["add", "multiply"]


class _StrictModel(BaseModel):
    """Shared strict validation policy for externally supplied specifications."""

    model_config = ConfigDict(extra="forbid", strict=True)


class SourceConfig(_StrictModel):
    """Configuration for a CSV pipeline input."""

    type: Literal["csv"]
    path: NonEmptyString


class TransformStep(_StrictModel):
    """One validated operation in the ordered transform sequence."""

    type: TransformType
    column: NonEmptyString | None = None
    operator: FilterOperator | None = None
    value: ScalarValue | None = None
    columns: list[NonEmptyString] | None = None
    operation: MathOperation | None = None
    new_name: NonEmptyString | None = None

    @model_validator(mode="after")
    def validate_transform_shape(self) -> TransformStep:
        """Require exactly the fields defined for the selected transform type."""
        shape_fields = {
            "filter": {"column", "operator", "value"},
            "drop_null": {"columns"},
            "math_operation": {"column", "operation", "value"},
            "rename_column": {"column", "new_name"},
        }
        expected = shape_fields[self.type]
        supplied = {
            field_name
            for field_name in shape_fields["filter"]
            | shape_fields["drop_null"]
            | shape_fields["math_operation"]
            | shape_fields["rename_column"]
            if getattr(self, field_name) is not None
        }

        missing = expected - supplied
        if missing:
            fields = ", ".join(sorted(missing))
            raise ValueError(f"{self.type} requires field(s): {fields}")

        unexpected = supplied - expected
        if unexpected:
            fields = ", ".join(sorted(unexpected))
            raise ValueError(f"{self.type} does not allow field(s): {fields}")

        if self.type == "drop_null":
            assert self.columns is not None
            if not self.columns:
                raise ValueError("drop_null requires at least one column")
            if len(self.columns) != len(set(self.columns)):
                raise ValueError("drop_null columns must not contain duplicates")

        if self.type == "math_operation":
            if isinstance(self.value, bool) or not isinstance(self.value, (int, float)):
                raise ValueError("math_operation value must be a number, not a boolean")
            if not isfinite(self.value):
                raise ValueError("math_operation value must be finite")

        if self.type == "filter" and isinstance(self.value, float):
            if not isfinite(self.value):
                raise ValueError("filter value must be finite")

        if self.type == "rename_column" and self.column == self.new_name:
            raise ValueError("rename_column source and destination must differ")

        return self


class SinkConfig(_StrictModel):
    """Configuration for a CSV pipeline output."""

    type: Literal["csv"]
    path: NonEmptyString


class PipelineSpec(_StrictModel):
    """Complete, ordered ETL pipeline contract."""

    name: NonEmptyString
    source: SourceConfig
    transforms: list[TransformStep] = Field(default_factory=list)
    sink: SinkConfig

    @model_validator(mode="after")
    def source_and_sink_must_differ(self) -> PipelineSpec:
        """Prevent a pipeline from overwriting its input file."""
        if self.source.path == self.sink.path:
            raise ValueError("source and sink paths must differ")
        return self
