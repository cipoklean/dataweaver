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

    restored = PipelineSpec.model_validate_json(
        spec.model_dump_json(exclude_none=True)
    )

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
        (SourceConfig, {"type": "xml", "path": "input.xml"}),
        (SinkConfig, {"type": "avro", "path": "output.avro"}),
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



@pytest.mark.parametrize(
    ("config_type", "payload"),
    [
        (SourceConfig, {"type": "csv", "path": "input.csv"}),
        (SourceConfig, {"type": "excel", "path": "input.xlsx", "sheet_name": "Raw"}),
        (SourceConfig, {"type": "json", "path": "input.json", "orientation": "records"}),
        (SinkConfig, {"type": "parquet", "path": "output.parquet"}),
        (SinkConfig, {"type": "sqlite", "path": "output.sqlite", "table": "orders"}),
    ],
)
def test_every_io_configuration_is_valid(
    config_type: type[BaseModel], payload: dict[str, Any]
) -> None:
    config = config_type.model_validate(payload)

    assert config.model_dump(exclude_none=True) == payload


@pytest.mark.parametrize(
    ("config_type", "payload"),
    [
        (SourceConfig, {"type": "excel", "path": "input.xlsx"}),
        (SourceConfig, {"type": "excel", "path": "input.xls", "sheet_name": "Raw"}),
        (SourceConfig, {"type": "json", "path": "input.json"}),
        (SinkConfig, {"type": "sqlite", "path": "output.sqlite"}),
        (SinkConfig, {"type": "csv", "path": "output.csv", "table": "ignored"}),
        (SinkConfig, {"type": "parquet", "path": "output.parquet", "orientation": "records"}),
        (SourceConfig, {"type": "json", "path": "input.json", "orientation": "rows"}),
    ],
)
def test_io_required_and_irrelevant_fields_are_strictly_validated(
    config_type: type[BaseModel], payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        config_type.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        {
            "type": "group_by",
            "column": "region",
            "aggregations": [
                {"column": "revenue", "operation": operation, "alias": f"value_{operation}"}
            ],
        }
        for operation in ["sum", "count", "mean", "min", "max"]
    ]
    + [
        {"type": "string_operation", "column": "name", "operation": operation, "alias": "result"}
        for operation in ["lower", "upper", "strip"]
    ]
    + [
        {"type": "string_operation", "column": "name", "operation": "replace", "alias": "result", "old_value": "old", "new_value": "new"},
        {"type": "string_operation", "column": "name", "operation": "contains", "alias": "matched", "value": "vip"},
        {"type": "type_cast", "column": "amount", "target_type": "datetime"},
        {"type": "deduplicate", "columns": ["id"], "keep": "last"},
        {"type": "sort", "column": "created_at", "ascending": False},
        {"type": "add_column", "name": "source", "value": "import"},
    ],
)
def test_new_transform_payloads_validate_directly(payload: dict[str, Any]) -> None:
    step = TransformStep.model_validate(payload)

    assert step.type == payload["type"]


@pytest.mark.parametrize("target_type", ["int", "float", "str", "bool", "datetime"])
def test_every_type_cast_target_is_valid(target_type: str) -> None:
    step = TransformStep.model_validate(
        {"type": "type_cast", "column": "value", "target_type": target_type}
    )

    assert step.target_type == target_type


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "group_by", "columns": ["region"], "aggregations": [{"column": "revenue", "operation": "sum", "alias": "total"}]},
        {"type": "group_by", "column": "region", "aggregations": []},
        {"type": "string_operation", "column": "name", "operation": "replace", "alias": "result", "old_value": "old"},
        {"type": "string_operation", "column": "name", "operation": "contains", "alias": "result", "value": "x", "old_value": "irrelevant"},
        {"type": "type_cast", "column": "value", "target_type": "integer"},
        {"type": "deduplicate", "columns": ["id", "id"], "keep": "first"},
        {"type": "sort", "column": "id", "ascending": 1},
        {"type": "add_column", "name": "bad", "value": [1]},
    ],
)
def test_new_transform_shapes_reject_missing_invalid_or_irrelevant_fields(
    payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1}},
        {"type": "quality_check", "check": "assert_row_count", "params": {"max": 10}},
        {"type": "quality_check", "check": "assert_no_nulls", "params": {"columns": ["id"]}},
        {"type": "quality_check", "check": "assert_range", "params": {"column": "amount", "min": 0, "max": 100}},
        {"type": "quality_check", "check": "assert_unique", "params": {"columns": ["id", "version"]}},
    ],
)
def test_every_quality_check_shape_is_valid(payload: dict[str, Any]) -> None:
    step = TransformStep.model_validate(payload)

    assert step.check == payload["check"]


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "quality_check", "check": "assert_row_count", "params": {}},
        {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1, "columns": ["id"]}},
        {"type": "quality_check", "check": "assert_no_nulls", "params": {"columns": [], "min": 1}},
        {"type": "quality_check", "check": "assert_range", "params": {"min": 0}},
        {"type": "quality_check", "check": "assert_range", "params": {"column": "amount", "min": 10, "max": 1}},
        {"type": "quality_check", "check": "assert_unique", "params": {"columns": ["id", "id"]}},
        {"type": "quality_check", "check": "assert_unique", "params": {"column": "id"}},
    ],
)
def test_quality_checks_reject_irrelevant_or_invalid_params(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(payload)


def test_logical_resource_identity_uses_format_specific_resource() -> None:
    common = {"name": "identity", "transforms": []}

    with pytest.raises(ValidationError):
        PipelineSpec.model_validate({
            **common,
            "source": {"type": "json", "path": "data.json", "orientation": "records"},
            "sink": {"type": "json", "path": "data.json", "orientation": "split"},
        })
    with pytest.raises(ValidationError):
        PipelineSpec.model_validate({
            **common,
            "source": {"type": "excel", "path": "data.xlsx", "sheet_name": "Raw"},
            "sink": {"type": "excel", "path": "data.xlsx", "sheet_name": "Raw"},
        })

    sqlite_spec = PipelineSpec.model_validate({
        **common,
        "source": {"type": "sqlite", "path": "data.sqlite", "table": "raw"},
        "sink": {"type": "sqlite", "path": "data.sqlite", "table": "clean"},
    })
    excel_spec = PipelineSpec.model_validate({
        **common,
        "source": {"type": "excel", "path": "data.xlsx", "sheet_name": "Raw"},
        "sink": {"type": "excel", "path": "data.xlsx", "sheet_name": "Clean"},
    })

    assert sqlite_spec.source.table == "raw"
    assert excel_spec.sink.sheet_name == "Clean"



@pytest.mark.parametrize(
    "payload",
    [
        {"type": "csv", "path": "input.csv", "table": None},
        {"type": "parquet", "path": "input.parquet", "orientation": None},
        {"type": "excel", "path": "input.xlsx", "sheet_name": None},
    ],
)
def test_io_explicit_null_fields_do_not_bypass_exact_shapes(payload: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        SourceConfig.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "sort", "column": "id", "ascending": True, "alias": None},
        {"type": "add_column", "name": "source", "value": "x", "columns": None},
        {"type": "quality_check", "check": "assert_row_count", "params": {"min": 1, "columns": None}},
    ],
)
def test_explicit_null_irrelevant_transform_fields_are_rejected(
    payload: dict[str, Any]
) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(payload)


@pytest.mark.parametrize(
    "aggregations",
    [
        [
            {"column": "revenue", "operation": "sum", "alias": "total"},
            {"column": "cost", "operation": "sum", "alias": "total"},
        ],
        [{"column": "revenue", "operation": "sum", "alias": "region"}],
    ],
)
def test_group_by_rejects_aliases_that_collide(
    aggregations: list[dict[str, str]],
) -> None:
    with pytest.raises(ValidationError):
        TransformStep.model_validate(
            {"type": "group_by", "column": "region", "aggregations": aggregations}
        )


def test_logical_resource_identity_normalizes_path_aliases() -> None:
    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(
            {
                "name": "aliased_csv",
                "source": {"type": "csv", "path": "data.csv"},
                "transforms": [],
                "sink": {"type": "csv", "path": "./data.csv"},
            }
        )
    with pytest.raises(ValidationError):
        PipelineSpec.model_validate(
            {
                "name": "aliased_sqlite",
                "source": {"type": "sqlite", "path": "data.sqlite", "table": "items"},
                "transforms": [],
                "sink": {"type": "sqlite", "path": "./data.sqlite", "table": "items"},
            }
        )



def test_default_csv_model_dump_preserves_phase_one_shape() -> None:
    source = SourceConfig(type="csv", path="input.csv")
    sink = SinkConfig(type="csv", path="output.csv")

    assert source.model_dump() == {"type": "csv", "path": "input.csv"}
    assert sink.model_dump() == {"type": "csv", "path": "output.csv"}


def test_nested_pipeline_dump_omits_irrelevant_io_null_fields() -> None:
    spec = PipelineSpec.model_validate(valid_pipeline_data())

    dumped = spec.model_dump()

    assert dumped["source"] == {"type": "csv", "path": "input/orders.csv"}
    assert dumped["sink"] == {"type": "csv", "path": "output/orders.csv"}


def test_cross_format_same_physical_path_is_rejected() -> None:
    with pytest.raises(
        ValidationError, match="source and sink logical resources must differ"
    ):
        PipelineSpec.model_validate(
            {
                "name": "cross_format_collision",
                "source": {"type": "csv", "path": "shared.data"},
                "transforms": [],
                "sink": {
                    "type": "json",
                    "path": "./shared.data",
                    "orientation": "records",
                },
            }
        )


@pytest.mark.parametrize(
    ("io_type", "path", "resource_field"),
    [
        ("excel", "shared.xlsx", "sheet_name"),
        ("sqlite", "shared.sqlite", "table"),
    ],
)
def test_case_only_container_resources_are_rejected(
    io_type: str, path: str, resource_field: str
) -> None:
    with pytest.raises(
        ValidationError, match="source and sink logical resources must differ"
    ):
        PipelineSpec.model_validate(
            {
                "name": f"{io_type}_case_collision",
                "source": {
                    "type": io_type,
                    "path": path,
                    resource_field: "Raw",
                },
                "transforms": [],
                "sink": {
                    "type": io_type,
                    "path": f"./{path}",
                    resource_field: "raw",
                },
            }
        )



def test_original_spec_json_uses_inherited_pydantic_serialization() -> None:
    spec = PipelineSpec.model_validate(valid_pipeline_data())

    serialized = json.loads(spec.model_dump_json())

    assert serialized == spec.model_dump(mode="json")
    assert serialized["source"] == {
        "type": "csv",
        "path": "input/orders.csv",
    }
    assert serialized["sink"] == {
        "type": "csv",
        "path": "output/orders.csv",
    }
    filter_step = serialized["transforms"][0]
    assert filter_step["type"] == "filter"
    assert filter_step["column"] == "status"
    assert filter_step["operator"] == "eq"
    assert filter_step["value"] == "paid"
    assert filter_step["columns"] is None
    assert filter_step["operation"] is None
    assert filter_step["new_name"] is None
    assert filter_step["target_type"] is None
    assert filter_step["params"] is None
