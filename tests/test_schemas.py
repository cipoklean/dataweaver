"""Tests for the Phase 1 pipeline schema contract."""

from __future__ import annotations

import json
from copy import deepcopy
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from dataweaver.schemas import PipelineSpec, SinkConfig, SourceConfig, TransformStep


def valid_pipeline_data() -> dict[str, Any]:
    """Return a fresh valid pipeline containing every transform type."""
    return {
        "name": "customer_orders",
        "source": {"type": "csv", "path": "input/orders.csv"},
        "transforms": [
            {
                "type": "filter",
                "column": "status",
                "operator": "eq",
                "value": "paid",
            },
            {"type": "drop_null", "columns": ["customer_id", "total"]},
            {
                "type": "math_operation",
                "column": "total",
                "operation": "multiply",
                "value": 1.2,
            },
            {
                "type": "rename_column",
                "column": "customer_id",
                "new_name": "customer_key",
            },
        ],
        "sink": {"type": "csv", "path": "output/orders.csv"},
    }


def test_complete_pipeline_json_with_all_transform_types_is_valid() -> None:
    spec = PipelineSpec.model_validate_json(json.dumps(valid_pipeline_data()))

    assert spec.name == "customer_orders"
    assert spec.source == SourceConfig(type="csv", path="input/orders.csv")
    assert [step.type for step in spec.transforms] == [
        "filter",
        "drop_null",
        "math_operation",
        "rename_column",
    ]
    assert spec.sink == SinkConfig(type="csv", path="output/orders.csv")


def test_pipeline_without_transforms_uses_empty_list() -> None:
    data = valid_pipeline_data()
    del data["transforms"]

    spec = PipelineSpec.model_validate(data)

    assert spec.transforms == []


def test_pipeline_json_round_trip_preserves_data() -> None:
    spec = PipelineSpec.model_validate(valid_pipeline_data())

    restored = PipelineSpec.model_validate_json(spec.model_dump_json())

    assert restored == spec
    assert restored.model_dump(mode="json", exclude_none=True) == valid_pipeline_data()


def test_non_empty_strings_are_trimmed() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "  trim_me  ",
            "source": {"type": "csv", "path": "  input.csv  "},
            "transforms": [
                {"type": "drop_null", "columns": ["  id  "]},
                {
                    "type": "rename_column",
                    "column": "  old  ",
                    "new_name": "  new  ",
                },
            ],
            "sink": {"type": "csv", "path": "  output.csv  "},
        }
    )

    assert spec.name == "trim_me"
    assert spec.source.path == "input.csv"
    assert spec.transforms[0].columns == ["id"]
    assert spec.transforms[1].column == "old"
    assert spec.transforms[1].new_name == "new"
    assert spec.sink.path == "output.csv"


@pytest.mark.parametrize("operator", ["eq", "ne", "gt", "gte", "lt", "lte"])
def test_all_filter_operators_are_valid(operator: str) -> None:
    step = TransformStep.model_validate(
        {"type": "filter", "column": "amount", "operator": operator, "value": 10}
    )

    assert step.operator == operator


@pytest.mark.parametrize("value", ["paid", 3, 3.5, True])
def test_filter_accepts_json_scalar_values(value: str | int | float | bool) -> None:
    step = TransformStep.model_validate(
        {"type": "filter", "column": "value", "operator": "eq", "value": value}
    )

    assert step.value == value
    assert type(step.value) is type(value)


@pytest.mark.parametrize("operation", ["add", "multiply"])
def test_all_math_operations_are_valid(operation: str) -> None:
    step = TransformStep.model_validate(
        {
            "type": "math_operation",
            "column": "amount",
            "operation": operation,
            "value": 2,
        }
    )

    assert step.operation == operation


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (SourceConfig, {"type": "json", "path": "input.json"}),
        (SinkConfig, {"type": "parquet", "path": "output.parquet"}),
        (
            TransformStep,
            {"type": "aggregate", "column": "amount", "operation": "sum"},
        ),
    ],
)
def test_unsupported_types_are_rejected(
    model: type[BaseModel], payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "filter", "operator": "eq", "value": 1},
        {"type": "filter", "column": "id", "value": 1},
        {"type": "filter", "column": "id", "operator": "eq"},
        {"type": "drop_null"},
        {
            "type": "math_operation",
            "operation": "add",
            "value": 1,
        },
        {"type": "math_operation", "column": "amount", "value": 1},
        {
            "type": "math_operation",
            "column": "amount",
            "operation": "add",
        },
        {"type": "rename_column", "new_name": "new"},
        {"type": "rename_column", "column": "old"},
    ],
)
def test_transform_specific_required_fields_are_enforced(
    payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        {
            "type": "filter",
            "column": "id",
            "operator": "eq",
            "value": 1,
            "new_name": "identifier",
        },
        {"type": "drop_null", "columns": ["id"], "column": "id"},
        {
            "type": "math_operation",
            "column": "amount",
            "operation": "add",
            "value": 1,
            "operator": "gt",
        },
        {
            "type": "rename_column",
            "column": "old",
            "new_name": "new",
            "value": 1,
        },
    ],
)
def test_fields_from_other_transform_types_are_rejected(
    payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(payload)


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (SourceConfig, {"type": "csv", "path": "input.csv", "encoding": "utf-8"}),
        (
            TransformStep,
            {
                "type": "filter",
                "column": "id",
                "operator": "eq",
                "value": 1,
                "unknown": "value",
            },
        ),
        (SinkConfig, {"type": "csv", "path": "output.csv", "index": False}),
        (
            PipelineSpec,
            {
                **valid_pipeline_data(),
                "description": "not part of the Phase 1 contract",
            },
        ),
    ],
)
def test_unknown_fields_are_rejected(
    model: type[BaseModel], payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(payload)


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (SourceConfig, {"type": "csv", "path": "  "}),
        (SinkConfig, {"type": "csv", "path": ""}),
        (
            TransformStep,
            {"type": "filter", "column": " ", "operator": "eq", "value": 1},
        ),
        (TransformStep, {"type": "drop_null", "columns": [""]}),
        (
            TransformStep,
            {"type": "rename_column", "column": "old", "new_name": "  "},
        ),
    ],
)
def test_empty_required_strings_are_rejected(
    model: type[BaseModel], payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(payload)


def test_empty_pipeline_name_is_rejected() -> None:
    data = valid_pipeline_data()
    data["name"] = " "

    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(data)


@pytest.mark.parametrize("operator", ["=", "contains", "EQ", 1])
def test_invalid_filter_operators_are_rejected(operator: Any) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {"type": "filter", "column": "id", "operator": operator, "value": 1}
        )


@pytest.mark.parametrize("operation", ["subtract", "divide", "ADD", 1])
def test_invalid_math_operations_are_rejected(operation: Any) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {
                "type": "math_operation",
                "column": "amount",
                "operation": operation,
                "value": 1,
            }
        )


@pytest.mark.parametrize("value", [None, [], {"nested": "value"}])
def test_non_scalar_filter_values_are_rejected(value: Any) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {"type": "filter", "column": "id", "operator": "eq", "value": value}
        )


@pytest.mark.parametrize(
    "value",
    ["2", True, False, float("nan"), float("inf"), float("-inf")],
)
def test_non_numeric_or_non_finite_math_values_are_rejected(value: Any) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {
                "type": "math_operation",
                "column": "amount",
                "operation": "multiply",
                "value": value,
            }
        )


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_filter_values_are_rejected(value: float) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {"type": "filter", "column": "amount", "operator": "gt", "value": value}
        )


@pytest.mark.parametrize(
    "columns",
    [[], ["id", "id"], ["id", " id "], "id", ("id",)],
)
def test_invalid_drop_null_columns_are_rejected(columns: Any) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate({"type": "drop_null", "columns": columns})


def test_rename_source_and_destination_must_differ_after_trimming() -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {"type": "rename_column", "column": "id", "new_name": " id "}
        )


def test_source_and_sink_paths_must_differ_after_trimming() -> None:
    data = valid_pipeline_data()
    data["source"]["path"] = " data.csv "
    data["sink"]["path"] = "data.csv"

    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(data)


@pytest.mark.parametrize(
    "mutation",
    [
        ("name", 123),
        ("source", "input.csv"),
        ("transforms", {}),
        ("transforms", tuple()),
        ("sink", ["output.csv"]),
    ],
)
def test_pipeline_rejects_wrong_field_and_container_types(
    mutation: tuple[str, Any]
) -> None:
    field, value = mutation
    data = valid_pipeline_data()
    data[field] = value

    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(data)


@pytest.mark.parametrize("missing_field", ["name", "source", "sink"])
def test_pipeline_required_fields_cannot_be_omitted(missing_field: str) -> None:
    data = deepcopy(valid_pipeline_data())
    del data[missing_field]

    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(data)


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (SourceConfig, {"type": "csv", "path": 123}),
        (SinkConfig, {"type": "csv", "path": True}),
        (
            TransformStep,
            {"type": "filter", "column": 1, "operator": "eq", "value": 1},
        ),
        (TransformStep, {"type": "drop_null", "columns": [1]}),
    ],
)
def test_string_fields_do_not_coerce_other_types(
    model: type[BaseModel], payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(payload)
