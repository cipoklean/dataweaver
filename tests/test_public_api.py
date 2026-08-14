"""Tests for DataWeaver's package-level integration API."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import dataweaver
from dataweaver import (
    CodeGenerator,
    PipelineSpec,
    PipelineTestGenerator,
    SpecParser,
    SpecParsingError,
    generate_code,
    generate_pipeline,
    parse_spec,
)
from dataweaver.engine.parser import SpecParser as EngineSpecParser


class MockLLM:
    """Deterministic provider-neutral LLM client for public API tests."""

    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def complete(self, *, messages: list[dict[str, str]], model: str) -> str:
        self.calls.append({"messages": messages, "model": model})
        return json.dumps(
            {
                "name": "public_api_pipeline",
                "source": {"type": "csv", "path": "input.csv"},
                "transforms": [
                    {
                        "type": "filter",
                        "column": "age",
                        "operator": "gt",
                        "value": 18,
                    }
                ],
                "sink": {"type": "csv", "path": "adults.csv"},
            }
        )


@pytest.fixture(autouse=True)
def isolated_public_api_environment(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prevent local config or credentials from influencing public API tests."""
    monkeypatch.chdir(tmp_path)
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


def test_requested_symbols_are_publicly_importable() -> None:
    assert dataweaver.__all__ == [
        "parse_spec",
        "generate_code",
        "generate_pipeline",
        "SpecParser",
        "CodeGenerator",
        "PipelineTestGenerator",
        "PipelineSpec",
        "SpecParsingError",
    ]
    assert SpecParser is EngineSpecParser
    assert issubclass(SpecParsingError, ValueError)
    assert CodeGenerator.__name__ == "CodeGenerator"
    assert PipelineTestGenerator.__name__ == "PipelineTestGenerator"


def test_parse_spec_uses_the_existing_parser_with_a_mocked_llm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = MockLLM()
    monkeypatch.setattr(
        dataweaver,
        "SpecParser",
        lambda: EngineSpecParser(client=client),
    )

    spec = parse_spec("Read input.csv, keep age over 18, and save adults.csv")

    assert isinstance(spec, PipelineSpec)
    assert spec.name == "public_api_pipeline"
    assert spec.transforms[0].operator == "gt"
    assert len(client.calls) == 1


def test_generate_code_delegates_to_the_existing_generator() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "library_generation",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    code = generate_code(spec)

    assert "PIPELINE_NAME = 'library_generation'" in code
    assert "from dataweaver" not in code


def test_generate_pipeline_composes_parse_and_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = MockLLM()
    monkeypatch.setattr(
        dataweaver,
        "SpecParser",
        lambda: EngineSpecParser(client=client),
    )

    code = generate_pipeline(
        "Read input.csv, keep age over 18, and save adults.csv"
    )

    assert "PIPELINE_NAME = 'public_api_pipeline'" in code
    assert "dataframe.loc[dataframe['age'] > 18].copy()" in code
    assert len(client.calls) == 1
