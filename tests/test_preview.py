"""Focused tests for artifact-free standalone pipeline preview."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pandas as pd
import pytest

from dataweaver.build_service import (
    BuildRequest,
    BuildService,
    dataframe_preview_table,
)
from dataweaver.schemas import PipelineSpec
from dataweaver.security import AuditLogger
from dataweaver.versioning import VersionRepository


class Parser:
    """Return one injected validated specification."""

    def __init__(self, spec: PipelineSpec) -> None:
        self.spec = spec

    def parse(self, text: str) -> PipelineSpec:
        """Return the configured specification for deterministic tests."""
        assert text
        return self.spec


def service(tmp_path: Path, spec: PipelineSpec, **kwargs: object) -> BuildService:
    """Return an isolated build service for preview tests."""
    return BuildService(
        parser_factory=lambda: Parser(spec),
        audit_logger=AuditLogger(
            tmp_path / "audit.log",
            user_resolver=lambda: "preview-tester",
        ),
        version_repository=VersionRepository(tmp_path / "versions"),
        **kwargs,
    )


def test_single_source_preview_executes_actual_sink_without_artifacts(tmp_path: Path) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Filter adults.", encoding="utf-8")
    spec = PipelineSpec.model_validate(
        {
            "name": "preview_single",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "filter", "column": "age", "operator": "gte", "value": 18}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    before = set(tmp_path.iterdir())

    result = service(tmp_path, spec).build(BuildRequest(spec_file, preview=True))

    assert result.preview_output is not None
    assert (result.preview_output["age"] >= 18).all()
    assert result.rows_processed == len(result.preview_output)
    assert not (tmp_path / "versions").exists()
    assert set(tmp_path.iterdir()) - before == {tmp_path / "audit.log", tmp_path / "audit.log.lock"}
    assert dataframe_preview_table(pd.DataFrame({"value": range(10)}), "Rows").row_count == 5


def test_multi_source_preview_executes_join_and_shows_each_input(tmp_path: Path) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Join sources.", encoding="utf-8")
    spec = PipelineSpec.model_validate(
        {
            "name": "preview_multi",
            "sources": [
                {"type": "csv", "path": "customers.csv"},
                {"type": "json", "path": "profiles.json", "orientation": "records"},
            ],
            "transforms": [
                {"type": "join", "source": "profiles.json", "on": "id", "how": "outer"}
            ],
            "sink": {"type": "csv", "path": "joined.csv"},
        }
    )

    result = service(tmp_path, spec).build(BuildRequest(spec_file, preview=True))

    assert result.preview_inputs is not None
    assert len(result.preview_inputs) == 2
    assert result.preview_output is not None
    assert "id" in result.preview_output.columns
    assert not (tmp_path / "versions").exists()


@pytest.mark.parametrize(
    ("request_options", "message"),
    [
        ({"output": Path("out.py")}, "--preview and --output"),
        ({"dry_run": True}, "--preview and --dry-run"),
        ({"with_tests": True}, "--preview and --with-tests"),
    ],
)
def test_preview_rejects_conflicting_modes_and_audits_once(
    tmp_path: Path,
    request_options: dict[str, object],
    message: str,
) -> None:
    spec_file = tmp_path / "unused.txt"
    spec = PipelineSpec.model_validate(
        {
            "name": "conflict",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    if "output" in request_options:
        request_options["output"] = tmp_path / "out.py"
    build_service = service(tmp_path, spec)

    with pytest.raises(ValueError, match=message):
        build_service.build(
            BuildRequest(spec_file, preview=True, **request_options)
        )

    entries = AuditLogger(tmp_path / "audit.log").history(10)
    assert len(entries) == 1
    assert entries[0].status == "failure"


def test_preview_reports_subprocess_failure_without_artifacts(tmp_path: Path) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Fail preview.", encoding="utf-8")
    spec = PipelineSpec.model_validate(
        {
            "name": "failed_preview",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    before = set(tmp_path.iterdir())

    def fail(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess([], 7, "", "runtime failed")

    with pytest.raises(RuntimeError, match="exit code 7"):
        service(tmp_path, spec, executor=fail).build(
            BuildRequest(spec_file, preview=True)
        )

    assert not (tmp_path / "versions").exists()
    assert set(tmp_path.iterdir()) - before == {
        tmp_path / "audit.log",
        tmp_path / "audit.log.lock",
    }



def test_preview_fixture_generation_stops_before_trusted_plugins() -> None:
    from dataweaver.plugins import TransformPlugin
    from dataweaver.utils import generate_mock_data
    from dataweaver.utils.test_generator import generate_preview_mock_data

    class CountingPlugin(TransformPlugin):
        invocations = 0

        @property
        def name(self) -> str:
            """Return the injected registry name."""
            return "counting"

        def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
            """Count executions and return a copied dataframe."""
            type(self).invocations += 1
            return dataframe.copy()

    spec = PipelineSpec.model_validate(
        {
            "name": "plugin_preview",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "add_column", "name": "id", "value": 1},
                {"type": "plugin", "name": "counting", "params": {}},
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    registry = {"counting": CountingPlugin()}

    preview_input = generate_preview_mock_data(spec, plugin_registry=registry)

    assert not preview_input.empty
    assert CountingPlugin.invocations == 0
    generate_mock_data(spec, plugin_registry=registry)
    assert CountingPlugin.invocations == 1



@pytest.mark.parametrize("timeout", [0, -1, True, "30"])
def test_preview_rejects_invalid_configured_timeout(
    tmp_path: Path,
    timeout: object,
) -> None:
    """Require a positive numeric preview execution deadline."""
    spec = PipelineSpec.model_validate(
        {
            "name": "invalid_timeout",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )

    with pytest.raises(ValueError, match="preview_timeout"):
        service(tmp_path, spec, preview_timeout=timeout)


def test_preview_timeout_is_generic_audited_and_cleans_up(tmp_path: Path) -> None:
    """Bound preview execution without exposing child output or leaving artifacts."""
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Timeout preview.", encoding="utf-8")
    spec = PipelineSpec.model_validate(
        {
            "name": "timed_preview",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    observed: dict[str, object] = {}
    sensitive = "123-45-6789 alice@example.com credential hunter2"

    def timeout_executor(command: list[str], **kwargs: object) -> None:
        observed.update(kwargs)
        raise subprocess.TimeoutExpired(
            command,
            kwargs["timeout"],
            output=sensitive,
            stderr=sensitive,
        )

    with pytest.raises(RuntimeError) as raised:
        service(
            tmp_path,
            spec,
            executor=timeout_executor,
            preview_timeout=0.25,
        ).build(BuildRequest(spec_file, preview=True))

    assert str(raised.value) == "Preview execution timed out after 0.25 seconds."
    assert sensitive not in str(raised.value)
    assert observed["timeout"] == 0.25
    assert not (tmp_path / "versions").exists()
    entries = AuditLogger(tmp_path / "audit.log").history(10)
    assert [(entry.status, entry.rows_processed) for entry in entries] == [
        ("failure", 0)
    ]
