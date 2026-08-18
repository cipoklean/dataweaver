"""Mocked tests for the Phase 3 provider-agnostic LLM parser."""

from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from dataweaver.config import LLMConfig, LLMConfigurationError
from dataweaver.engine import SpecParser, SpecParsingError
from dataweaver.engine.parser import AnthropicMessagesClient, OpenAIChatClient
from dataweaver.schemas import PipelineSpec


class SequenceClient:
    """LLM test double that returns or raises a configured sequence."""

    def __init__(self, responses: list[object]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def complete(self, *, messages: list[dict[str, str]], model: str) -> str:
        self.calls.append({"messages": deepcopy(messages), "model": model})
        if not self.responses:
            raise AssertionError("No fake response remains")
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response  # type: ignore[return-value]


@pytest.fixture(autouse=True)
def isolated_llm_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ensure parser tests never depend on developer credentials or provider settings."""
    for variable in (
        "DATAWEAVER_LLM_PROVIDER",
        "DATAWEAVER_LLM_MODEL",
        "DATAWEAVER_LLM_BASE_URL",
        "DATAWEAVER_API_KEY_ENV",
        "DATAWEAVER_LLM_API_KEY",
        "LLM_PROVIDER",
        "LLM_MODEL",
        "LLM_BASE_URL",
        "LLM_API_KEY_ENV",
        "LLM_API_KEY",
        "OPENAI_API_KEY",
        "OPENAI_BASE_URL",
        "ANTHROPIC_API_KEY",
    ):
        monkeypatch.delenv(variable, raising=False)


def valid_spec_data() -> dict[str, Any]:
    return {
        "name": "adult_customers",
        "source": {"type": "csv", "path": "customers.csv"},
        "transforms": [
            {
                "type": "filter",
                "column": "age",
                "operator": "gte",
                "value": 18,
            }
        ],
        "sink": {"type": "csv", "path": "adults.csv"},
    }


def valid_response(data: dict[str, Any] | None = None) -> str:
    return json.dumps(data if data is not None else valid_spec_data())


def test_valid_plain_english_is_parsed_into_pipeline_spec() -> None:
    client = SequenceClient([valid_response()])
    parser = SpecParser(client=client)

    spec = parser.parse(
        "Read customers.csv, keep rows where age is at least 18, and write adults.csv."
    )

    assert isinstance(spec, PipelineSpec)
    assert spec.name == "adult_customers"
    assert spec.source.path == "customers.csv"
    assert spec.transforms[0].operator == "gte"
    assert spec.sink.path == "adults.csv"
    assert len(client.calls) == 1
    assert client.calls[0]["model"] == "gpt-4o-mini"


def test_parser_handles_every_transform_type() -> None:
    data = {
        "name": "complete_pipeline",
        "source": {"type": "csv", "path": "input.csv"},
        "transforms": [
            {"type": "filter", "column": "status", "operator": "ne", "value": "cancelled"},
            {"type": "drop_null", "columns": ["id", "amount"]},
            {
                "type": "math_operation",
                "column": "amount",
                "operation": "add",
                "value": 5,
            },
            {"type": "rename_column", "column": "amount", "new_name": "total"},
        ],
        "sink": {"type": "csv", "path": "output.csv"},
    }

    spec = SpecParser(client=SequenceClient([valid_response(data)])).parse(
        "Filter, remove nulls, add five, then rename the amount column."
    )

    assert [step.type for step in spec.transforms] == [
        "filter",
        "drop_null",
        "math_operation",
        "rename_column",
    ]
    assert spec.transforms[1].columns == ["id", "amount"]
    assert spec.transforms[2].operation == "add"
    assert spec.transforms[3].new_name == "total"


def test_system_prompt_contains_role_schema_rules_and_five_examples() -> None:
    parser = SpecParser(client=SequenceClient([]))

    messages = parser._build_prompt("Read input.csv and write output.csv")

    assert [message["role"] for message in messages] == ["system", "user"]
    system = messages[0]["content"]
    expected_schema = json.dumps(
        PipelineSpec.model_json_schema(), indent=2, sort_keys=True
    )
    assert "You are an ETL specification translator." in system
    assert expected_schema in system
    assert "raw JSON only" in system
    assert "no Markdown code blocks" in system
    assert "filter, drop_null, math_operation, rename_column" in system
    assert "eq, ne, gt, gte, lt, lte" in system
    assert "add, multiply" in system
    assert "group_by, string_operation, type_cast, deduplicate, sort, add_column, quality_check" in system
    assert "sum, count, mean, min, max" in system
    assert "lower, upper, strip, replace, contains" in system
    assert "csv(path), excel(path, sheet_name), json(path, orientation), parquet(path), and sqlite(path, table)" in system
    assert "remove rows missing customer_id, add 1 to age, rename customer_id to id" in system
    assert "strip name into clean_name" in system
    assert "require total_revenue at least zero and 1 to 100 rows" in system
    assert system.count(" input:\n") == 5
    assert system.count(" output:\n") == 5
    assert "<etl_intent>" in messages[1]["content"]
    assert "Read input.csv and write output.csv" in messages[1]["content"]
    assert "</etl_intent>" in messages[1]["content"]


def test_invalid_json_triggers_retry_with_feedback_then_succeeds() -> None:
    invalid = '{"name": "broken"'
    client = SequenceClient([invalid, valid_response()])
    parser = SpecParser(client=client)
    intent = "Keep adult customers."

    spec = parser.parse(intent)

    assert spec.name == "adult_customers"
    assert len(client.calls) == 2
    retry_messages = client.calls[1]["messages"]
    assert [message["role"] for message in retry_messages] == [
        "system",
        "user",
        "assistant",
        "user",
    ]
    assert intent in retry_messages[1]["content"]
    assert retry_messages[2]["content"] == invalid
    assert "JSON decoding failed" in retry_messages[3]["content"]
    assert "line 1" in retry_messages[3]["content"]


def test_pydantic_errors_are_sent_to_llm_for_correction() -> None:
    invalid_data = valid_spec_data()
    invalid_data["transforms"][0]["operator"] = "greater_than"
    client = SequenceClient([valid_response(invalid_data), valid_response()])

    spec = SpecParser(client=client).parse("Keep customers age 18 or older.")

    assert spec.transforms[0].operator == "gte"
    feedback = client.calls[1]["messages"][-1]["content"]
    assert "Pydantic validation failed" in feedback
    assert '"operator"' in feedback
    assert "greater_than" in feedback
    assert "literal_error" in feedback


def test_each_retry_uses_original_intent_and_immediately_previous_failure() -> None:
    first_invalid = "not-json-one"
    second_invalid = "not-json-two"
    client = SequenceClient([first_invalid, second_invalid, valid_response()])
    intent = "Build the intended customer pipeline."

    spec = SpecParser(client=client).parse(intent)

    assert spec.name == "adult_customers"
    assert len(client.calls) == 3
    first_retry = client.calls[1]["messages"]
    second_retry = client.calls[2]["messages"]
    assert intent in first_retry[1]["content"]
    assert intent in second_retry[1]["content"]
    assert first_retry[2]["content"] == first_invalid
    assert second_retry[2]["content"] == second_invalid
    assert "JSON decoding failed" in first_retry[-1]["content"]
    assert "JSON decoding failed" in second_retry[-1]["content"]


def test_two_failed_retries_raise_spec_parsing_error_with_details() -> None:
    responses = ["bad-one", "bad-two", "bad-three"]
    client = SequenceClient(responses.copy())

    with pytest.raises(SpecParsingError) as captured:
        SpecParser(client=client).parse("Create a pipeline.")

    error = captured.value
    assert error.attempts == 3
    assert error.last_response == "bad-three"
    assert error.last_error is not None
    assert "JSON decoding failed" in error.last_error
    assert "attempts: 3" in str(error)
    assert len(client.calls) == 3


def test_zero_retries_fails_after_initial_invalid_response() -> None:
    client = SequenceClient(["invalid"])

    with pytest.raises(SpecParsingError) as captured:
        SpecParser(client=client, max_retries=0).parse("Create a pipeline.")

    assert captured.value.attempts == 1
    assert captured.value.last_response == "invalid"
    assert len(client.calls) == 1


@pytest.mark.parametrize("plain_text", ["", " ", "\n\t"])
def test_blank_plain_text_fails_without_llm_call(plain_text: str) -> None:
    client = SequenceClient([])

    with pytest.raises(SpecParsingError, match="must not be blank") as captured:
        SpecParser(client=client).parse(plain_text)

    assert captured.value.attempts == 0
    assert client.calls == []


def test_non_string_plain_text_is_rejected() -> None:
    client = SequenceClient([])

    with pytest.raises(TypeError, match="plain_text must be a string"):
        SpecParser(client=client).parse(123)  # type: ignore[arg-type]

    assert client.calls == []


@pytest.mark.parametrize("max_retries", [-1, -10])
def test_negative_max_retries_are_rejected(max_retries: int) -> None:
    with pytest.raises(ValueError, match="zero or greater"):
        SpecParser(client=SequenceClient([]), max_retries=max_retries)


@pytest.mark.parametrize("max_retries", [True, 1.5, "2"])
def test_non_integer_max_retries_are_rejected(max_retries: Any) -> None:
    with pytest.raises(TypeError, match="must be an integer"):
        SpecParser(client=SequenceClient([]), max_retries=max_retries)


@pytest.mark.parametrize(
    "response",
    [
        "```json\n{}\n```",
        '{"name":"one","name":"two"}',
        "",
        "   ",
    ],
)
def test_response_validation_is_strict(response: str) -> None:
    parser = SpecParser(client=SequenceClient([]))

    with pytest.raises((json.JSONDecodeError, ValueError)):
        parser._validate_response(response)


def test_default_environment_configuration() -> None:
    config = LLMConfig.from_env()

    assert config.provider == "openai"
    assert config.model == "gpt-4o-mini"
    assert config.api_key is None


def test_anthropic_environment_configuration_and_default_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATAWEAVER_LLM_PROVIDER", " AnThRoPiC ")
    monkeypatch.setenv("ANTHROPIC_API_KEY", " secret-key ")

    config = LLMConfig.from_env(require_api_key=True)

    assert config.provider == "anthropic"
    assert config.model == "claude-3-5-haiku-latest"
    assert config.api_key == "secret-key"
    assert "secret-key" not in repr(config)


def test_model_environment_and_explicit_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATAWEAVER_LLM_PROVIDER", "anthropic")
    monkeypatch.setenv("DATAWEAVER_LLM_MODEL", "environment-model")

    environment_config = LLMConfig.from_env()
    explicit_config = LLMConfig.from_env(provider="OPENAI", model="explicit-model")

    assert environment_config.model == "environment-model"
    assert explicit_config.provider == "openai"
    assert explicit_config.model == "explicit-model"


@pytest.mark.parametrize("provider", ["gemini", "", "local"])
def test_unsupported_provider_is_rejected(provider: str) -> None:
    with pytest.raises(LLMConfigurationError, match="Unsupported"):
        LLMConfig.from_env(provider=provider)


def test_blank_model_is_rejected() -> None:
    with pytest.raises(LLMConfigurationError, match="must not be blank"):
        LLMConfig.from_env(model="  ")


@pytest.mark.parametrize(
    ("provider", "key_name"),
    [("openai", "OPENAI_API_KEY"), ("anthropic", "ANTHROPIC_API_KEY")],
)
def test_real_clients_require_provider_api_key(provider: str, key_name: str) -> None:
    with pytest.raises(LLMConfigurationError, match=key_name):
        SpecParser(provider=provider)


def test_injected_client_needs_no_api_key_and_honors_model_override() -> None:
    client = SequenceClient([valid_response()])

    SpecParser(
        provider="anthropic",
        model="mock-anthropic-model",
        client=client,
    ).parse("Create a pipeline.")

    assert client.calls[0]["model"] == "mock-anthropic-model"


def test_openai_adapter_maps_request_and_extracts_text() -> None:
    create = Mock(
        return_value=SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content='{"ok": true}'))]
        )
    )
    sdk_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )
    messages = [
        {"role": "system", "content": "system"},
        {"role": "user", "content": "user"},
    ]

    result = OpenAIChatClient(sdk_client).complete(
        messages=messages,
        model="gpt-test",
    )

    assert result == '{"ok": true}'
    create.assert_called_once_with(
        model="gpt-test",
        messages=messages,
        temperature=0,
        response_format={"type": "json_object"},
    )


def test_openai_adapter_rejects_empty_content() -> None:
    create = Mock(
        return_value=SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=None))]
        )
    )
    sdk_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )

    with pytest.raises(ValueError, match="empty text"):
        OpenAIChatClient(sdk_client).complete(messages=[], model="gpt-test")


def test_anthropic_adapter_maps_request_and_joins_text_blocks() -> None:
    create = Mock(
        return_value=SimpleNamespace(
            content=[SimpleNamespace(text='{"ok":'), {"text": " true}"}]
        )
    )
    sdk_client = SimpleNamespace(messages=SimpleNamespace(create=create))
    messages = [
        {"role": "system", "content": "system rules"},
        {"role": "user", "content": "intent"},
        {"role": "assistant", "content": "bad response"},
        {"role": "user", "content": "feedback"},
    ]

    result = AnthropicMessagesClient(sdk_client).complete(
        messages=messages,
        model="claude-test",
    )

    assert result == '{"ok": true}'
    create.assert_called_once_with(
        model="claude-test",
        max_tokens=4096,
        temperature=0,
        system="system rules",
        messages=[
            {"role": "user", "content": "intent"},
            {"role": "assistant", "content": "bad response"},
            {"role": "user", "content": "feedback"},
        ],
    )


def test_anthropic_adapter_rejects_empty_content() -> None:
    create = Mock(return_value=SimpleNamespace(content=[]))
    sdk_client = SimpleNamespace(messages=SimpleNamespace(create=create))

    with pytest.raises(ValueError, match="empty text"):
        AnthropicMessagesClient(sdk_client).complete(messages=[], model="claude-test")


def test_initial_transport_error_is_wrapped_without_retry() -> None:
    client = SequenceClient([RuntimeError("service unavailable")])

    with pytest.raises(SpecParsingError) as captured:
        SpecParser(client=client).parse("Create a pipeline.")

    assert captured.value.attempts == 1
    assert captured.value.last_error == "RuntimeError: service unavailable"
    assert "LLM request failed" in str(captured.value)
    assert len(client.calls) == 1


def test_transport_error_during_retry_reports_retry_attempt() -> None:
    client = SequenceClient(["invalid", TimeoutError("timed out")])

    with pytest.raises(SpecParsingError) as captured:
        SpecParser(client=client).parse("Create a pipeline.")

    assert captured.value.attempts == 2
    assert captured.value.last_error == "TimeoutError: timed out"
    assert len(client.calls) == 2


def test_retry_method_cannot_run_without_active_parse() -> None:
    parser = SpecParser(client=SequenceClient([]))

    with pytest.raises(RuntimeError, match="during parse"):
        parser._retry_with_feedback("invalid", "error")



def test_parser_accepts_mocked_response_with_all_new_contracts() -> None:
    data = {
        "name": "phase_one",
        "source": {"type": "json", "path": "input.json", "orientation": "records"},
        "transforms": [
            {"type": "string_operation", "column": "name", "operation": "upper", "alias": "name_upper"},
            {"type": "type_cast", "column": "amount", "target_type": "float"},
            {"type": "deduplicate", "columns": ["id"], "keep": "last"},
            {"type": "sort", "column": "amount", "ascending": False},
            {"type": "add_column", "name": "loaded", "value": True},
            {"type": "quality_check", "check": "assert_no_nulls", "params": {"columns": ["id"]}},
            {"type": "group_by", "column": "region", "aggregations": [{"column": "amount", "operation": "sum", "alias": "total"}]},
        ],
        "sink": {"type": "sqlite", "path": "output.sqlite", "table": "totals"},
    }
    client = SequenceClient([valid_response(data)])

    spec = SpecParser(client=client).parse("Build the complete Phase 1 pipeline.")

    assert [step.type for step in spec.transforms] == [
        "string_operation",
        "type_cast",
        "deduplicate",
        "sort",
        "add_column",
        "quality_check",
        "group_by",
    ]
    assert spec.source.orientation == "records"
    assert spec.sink.table == "totals"
    assert len(client.calls) == 1



def test_every_few_shot_output_validates_as_pipeline_spec() -> None:
    parser = SpecParser(client=SequenceClient([]))
    system_prompt = parser._build_prompt("ignored intent")[0]["content"]
    decoder = json.JSONDecoder()
    validated: list[PipelineSpec] = []

    for index in range(1, 6):
        marker = f"Example {index} output:\n"
        output_start = system_prompt.index(marker) + len(marker)
        output, _ = decoder.raw_decode(system_prompt[output_start:])
        validated.append(PipelineSpec.model_validate(output))

    assert len(validated) == 5
    assert [spec.name for spec in validated] == [
        "adult_customers",
        "normalize_customers",
        "regional_sales",
        "load_events",
        "export_users",
    ]


@pytest.mark.parametrize(
    "transform",
    [
        {
            "type": "group_by",
            "column": "region",
            "aggregations": [
                {"column": "amount", "operation": "mean", "alias": "average"}
            ],
        },
        {
            "type": "string_operation",
            "column": "code",
            "operation": "upper",
            "alias": "normalized_code",
        },
        {"type": "type_cast", "column": "value", "target_type": "float"},
        {"type": "type_cast", "column": "value", "target_type": "str"},
        {"type": "type_cast", "column": "value", "target_type": "bool"},
        {"type": "type_cast", "column": "value", "target_type": "datetime"},
        {"type": "deduplicate", "columns": ["id"], "keep": "last"},
        {"type": "sort", "column": "value", "ascending": True},
        {
            "type": "quality_check",
            "check": "assert_range",
            "params": {"column": "value", "max": 100},
        },
    ],
    ids=[
        "mean",
        "upper",
        "cast-float",
        "cast-str",
        "cast-bool",
        "cast-datetime",
        "keep-last",
        "ascending-sort",
        "max-only-range",
    ],
)
def test_parser_accepts_mocked_extended_option_responses(
    transform: dict[str, Any],
) -> None:
    data = {
        "name": "extended_option",
        "source": {"type": "csv", "path": "input.csv"},
        "transforms": [transform],
        "sink": {"type": "csv", "path": "output.csv"},
    }
    client = SequenceClient([valid_response(data)])

    spec = SpecParser(client=client).parse("Use the requested extended option.")

    assert spec.transforms[0].model_dump(exclude_none=True) == transform
    assert len(client.calls) == 1



def test_parser_prompt_and_mocked_response_cover_phase_two_three_contracts() -> None:
    data = {
        "name": "joined_masked_plugin",
        "sources": [
            {"type": "csv", "path": "customers.csv"},
            {"type": "json", "path": "profiles.json", "orientation": "records"},
        ],
        "transforms": [
            {"type": "join", "source": "profiles.json", "on": "id", "how": "left"},
            {"type": "mask_pii", "columns": ["email"], "strategy": "hash"},
            {"type": "plugin", "name": "score_rows", "params": {"weights": [1, 2.5]}},
        ],
        "sink": {"type": "parquet", "path": "output.parquet"},
    }
    client = SequenceClient([valid_response(data)])
    parser = SpecParser(client=client)

    spec = parser.parse("Join profiles, mask email, and run the scoring plugin.")
    system = client.calls[0]["messages"][0]["content"]

    assert spec.sources is not None
    assert [step.type for step in spec.transforms] == ["join", "mask_pii", "plugin"]
    assert "exactly one source mode" in system
    assert "inner, left, right, or outer" in system
    assert "^[a-z][a-z0-9_]*$" in system
    assert "partial, full, or hash" in system


def test_parser_retries_malformed_join_against_primary_then_accepts_secondary() -> None:
    invalid = {
        "name": "invalid_join",
        "sources": [
            {"type": "csv", "path": "primary.csv"},
            {"type": "csv", "path": "secondary.csv"},
        ],
        "transforms": [
            {"type": "join", "source": "primary.csv", "on": "id", "how": "left"}
        ],
        "sink": {"type": "csv", "path": "output.csv"},
    }
    valid = deepcopy(invalid)
    valid["transforms"][0]["source"] = "secondary.csv"
    client = SequenceClient([valid_response(invalid), valid_response(valid)])

    spec = SpecParser(client=client).parse("Join the two configured sources.")

    assert spec.transforms[0].source == "secondary.csv"
    assert "primary source" in client.calls[1]["messages"][-1]["content"]
