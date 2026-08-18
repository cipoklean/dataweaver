"""Reusable build and preview orchestration for DataWeaver."""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol

import pandas as pd
from rich.table import Table
from rich.text import Text

from dataweaver.engine import CodeGenerator, SpecParser
from dataweaver.schemas import PipelineSpec
from dataweaver.security import AuditLogger
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_mock_data,
    generate_multi_source_mock_data,
    write_dataframe_fixture,
)
from dataweaver.utils.test_generator import (
    generate_multi_source_preview_mock_data,
    generate_preview_mock_data,
    read_dataframe_fixture,
)
from dataweaver.versioning import VersionRepository

_PREVIEW_RUNNER = r"""
import importlib.util
import json
from pathlib import Path
import sys

pipeline_path = Path(sys.argv[1])
module_spec = importlib.util.spec_from_file_location("_dataweaver_preview_pipeline", pipeline_path)
if module_spec is None or module_spec.loader is None:
    raise RuntimeError(f"Could not load generated pipeline: {pipeline_path}")
pipeline = importlib.util.module_from_spec(module_spec)
module_spec.loader.exec_module(pipeline)
sources = json.loads(sys.argv[2])
if sources["kind"] == "single":
    pipeline.SOURCE_PATH = sources["path"]
else:
    pipeline.SOURCE_PATH_OVERRIDES = sources["paths"]
pipeline.SINK_PATH = sys.argv[3]
raise SystemExit(pipeline.run_pipeline())
"""


class _AuditLogger(Protocol):
    def log(self, spec_name: str, status: str, rows_processed: int) -> object: ...


@dataclass(frozen=True, slots=True)
class BuildRequest:
    """Inputs for one normal, dry-run, test-artifact, or preview build."""

    spec_file: Path
    output: Path | None = None
    dry_run: bool = False
    with_tests: bool = False
    preview: bool = False


@dataclass(slots=True)
class BuildResult:
    """Structured outputs from one successful build."""

    spec: PipelineSpec
    code: str | None = None
    destination: Path | None = None
    mock_inputs: list[Path] | None = None
    mock_expected: Path | None = None
    generated_test: Path | None = None
    preview_inputs: list[tuple[str, pd.DataFrame]] | None = None
    preview_output: pd.DataFrame | None = None
    rows_processed: int = 0


def dataframe_preview_table(dataframe: pd.DataFrame, title: str) -> Table:
    """Render at most five rows without mutating the caller-owned DataFrame."""
    table = Table(title=title)
    for column in dataframe.columns:
        table.add_column(str(column))
    for row in dataframe.head(5).itertuples(index=False, name=None):
        table.add_row(*(Text(str(value)) for value in row))
    if len(dataframe.columns) == 0:
        table.add_column("(no columns)")
    return table


class BuildService:
    """Run builds through injectable parser, generator, storage, and execution seams."""

    def __init__(
        self,
        *,
        parser_factory: Callable[[], Any] = SpecParser,
        generator_factory: Callable[[], CodeGenerator] = CodeGenerator,
        test_generator_factory: Callable[[], PipelineTestGenerator] = PipelineTestGenerator,
        audit_logger: _AuditLogger | None = None,
        version_repository: VersionRepository | None = None,
        executor: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
        temporary_directory_factory: Callable[..., Any] = TemporaryDirectory,
        preview_timeout: float = 30.0,
        single_mock_generator: Callable[..., tuple[pd.DataFrame, pd.DataFrame]] = generate_mock_data,
        multi_mock_generator: Callable[..., Any] = generate_multi_source_mock_data,
        preview_single_mock_generator: Callable[..., pd.DataFrame] = generate_preview_mock_data,
        preview_multi_mock_generator: Callable[..., Any] = generate_multi_source_preview_mock_data,
        fixture_writer: Callable[..., Path] = write_dataframe_fixture,
        fixture_reader: Callable[..., pd.DataFrame] = read_dataframe_fixture,
    ) -> None:
        if (
            isinstance(preview_timeout, bool)
            or not isinstance(preview_timeout, (int, float))
            or preview_timeout <= 0
        ):
            raise ValueError("preview_timeout must be a positive number")
        self._parser_factory = parser_factory
        self._generator_factory = generator_factory
        self._test_generator_factory = test_generator_factory
        self._audit_logger = (
            AuditLogger() if audit_logger is None else audit_logger
        )
        self._versions = (
            VersionRepository()
            if version_repository is None
            else version_repository
        )
        if executor is subprocess.run:
            from dataweaver._subprocess import _run_killable_subprocess

            self._executor = _run_killable_subprocess
        else:
            self._executor = executor
        self._temporary_directory_factory = temporary_directory_factory
        self._preview_timeout = float(preview_timeout)
        self._single_mock_generator = single_mock_generator
        self._multi_mock_generator = multi_mock_generator
        self._preview_single_mock_generator = preview_single_mock_generator
        self._preview_multi_mock_generator = preview_multi_mock_generator
        self._fixture_writer = fixture_writer
        self._fixture_reader = fixture_reader

    def build(self, request: BuildRequest) -> BuildResult:
        """Execute one build and append exactly one success or failure audit event."""
        audit_context = {
            "spec_name": request.spec_file.stem
            or request.spec_file.name
            or "unknown-spec"
        }
        status = "failure"
        rows_processed = 0
        result: BuildResult | None = None
        primary_error: Exception | None = None
        try:
            result = self._build_once(request, audit_context)
            rows_processed = result.rows_processed
            status = "success"
        except Exception as error:
            primary_error = error
        try:
            self._audit_logger.log(
                audit_context["spec_name"], status, rows_processed
            )
        except Exception as audit_error:
            if primary_error is not None:
                raise RuntimeError(
                    f"{primary_error}; additionally, audit logging failed: "
                    f"{audit_error}"
                ) from primary_error
            raise RuntimeError(
                f"Build completed, but audit logging failed: {audit_error}"
            ) from audit_error
        if primary_error is not None:
            raise primary_error
        assert result is not None
        return result

    def _build_once(
        self,
        request: BuildRequest,
        audit_context: dict[str, str],
    ) -> BuildResult:
        if request.dry_run and request.with_tests:
            raise ValueError("--dry-run and --with-tests cannot be used together")
        if request.preview and request.dry_run:
            raise ValueError("--preview and --dry-run cannot be used together")
        if request.preview and request.with_tests:
            raise ValueError("--preview and --with-tests cannot be used together")
        if request.preview and request.output is not None:
            raise ValueError("--preview and --output cannot be used together")
        if request.with_tests and request.output is not None:
            path = Path(request.output.name.casefold())
            legacy_names = {
                f"mock_{kind}{extension}"
                for kind in ("input", "expected", "output")
                for extension in (".csv", ".xlsx", ".json", ".parquet", ".sqlite")
            }
            numbered_input = (
                path.suffix in {".csv", ".xlsx", ".json", ".parquet", ".sqlite"}
                and path.stem.startswith("mock_input_")
                and path.stem.removeprefix("mock_input_").isdigit()
            )
            if path.name in {*legacy_names, "test_pipeline.py"} or numbered_input:
                raise ValueError(
                    f"Output filename '{request.output.name}' is reserved for "
                    "generated test artifacts"
                )

        try:
            text = request.spec_file.read_text(encoding="utf-8")
        except FileNotFoundError as error:
            raise ValueError(
                f"Specification file not found: {request.spec_file}"
            ) from error
        except (OSError, UnicodeError) as error:
            raise ValueError(
                f"Could not read specification file '{request.spec_file}': {error}"
            ) from error

        spec = self._parser_factory().parse(text)
        audit_context["spec_name"] = spec.name
        generator = self._generator_factory()
        if request.preview:
            return self._preview(spec, generator)
        self._versions.record(request.spec_file, text, spec)
        if request.dry_run:
            return BuildResult(spec=spec, code=generator.generate_code(spec))

        destination = generator.generate_file(
            spec, request.output or Path("generated_pipeline.py")
        )
        result = BuildResult(spec=spec, destination=destination)
        if request.with_tests:
            self._generate_test_artifacts(result)
        return result

    def _generate_test_artifacts(self, result: BuildResult) -> None:
        assert result.destination is not None
        spec = result.spec
        directory = result.destination.parent
        names = artifact_names_for_spec(spec)
        result.mock_expected = directory / names["mock_expected"]
        result.generated_test = directory / names["test"]
        if spec.source is not None:
            input_df, expected_df = self._single_mock_generator(spec)
            result.mock_inputs = [directory / names["mock_input"]]
            self._fixture_writer(input_df, result.mock_inputs[0], spec.source)
            input_kwargs = {"mock_input_path": result.mock_inputs[0].name}
        else:
            mock_result = self._multi_mock_generator(spec)
            result.mock_inputs = [directory / name for name in names["mock_inputs"]]
            for source_result, path in zip(mock_result.sources, result.mock_inputs):
                self._fixture_writer(source_result.dataframe, path, source_result.config)
            expected_df = mock_result.expected
            input_kwargs = {"mock_input_paths": [path.name for path in result.mock_inputs]}
        self._fixture_writer(expected_df, result.mock_expected, spec.sink)
        self._test_generator_factory().generate_file(
            spec,
            result.generated_test,
            pipeline_path=result.destination.name,
            expected_path=result.mock_expected.name,
            actual_output_path=names["mock_output"],
            **input_kwargs,
        )

    def _preview(self, spec: PipelineSpec, generator: CodeGenerator) -> BuildResult:
        names = artifact_names_for_spec(spec)
        with self._temporary_directory_factory(prefix="dataweaver-preview-") as directory_text:
            directory = Path(directory_text)
            pipeline = generator.generate_file(spec, directory / "preview_pipeline.py")
            output = directory / names["mock_output"]
            preview_inputs: list[tuple[str, pd.DataFrame]] = []
            if spec.source is not None:
                input_df = self._preview_single_mock_generator(spec)
                input_path = directory / names["mock_input"]
                self._fixture_writer(input_df, input_path, spec.source)
                preview_inputs.append(
                    ("Input", self._fixture_reader(input_path, spec.source))
                )
                source_argument = {"kind": "single", "path": str(input_path)}
            else:
                preview_sources = self._preview_multi_mock_generator(spec)
                source_paths: dict[str, str] = {}
                for index, source_result in enumerate(preview_sources, start=1):
                    input_path = directory / source_result.artifact_name
                    self._fixture_writer(source_result.dataframe, input_path, source_result.config)
                    source_paths[source_result.config.path] = str(input_path)
                    preview_inputs.append(
                        (
                            f"Input {index}: {source_result.config.path}",
                            self._fixture_reader(input_path, source_result.config),
                        )
                    )
                source_argument = {"kind": "multi", "paths": source_paths}
            try:
                completed = self._executor(
                    [sys.executable, "-c", _PREVIEW_RUNNER, str(pipeline), json.dumps(source_argument), str(output)],
                    cwd=directory,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=self._preview_timeout,
                )
            except subprocess.TimeoutExpired as error:
                raise RuntimeError(
                    f"Preview execution timed out after {self._preview_timeout:g} seconds."
                ) from error
            if completed.returncode != 0:
                raise RuntimeError(
                    f"Preview execution failed with exit code {completed.returncode}."
                )
            if not output.is_file():
                raise RuntimeError("Preview execution succeeded but did not create its sink")
            actual = self._fixture_reader(output, spec.sink)
            return BuildResult(
                spec=spec,
                preview_inputs=preview_inputs,
                preview_output=actual,
                rows_processed=len(actual),
            )
