"""Tests for the Phase 3 local Streamlit dashboard."""

from __future__ import annotations

import base64
import importlib
import json
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from typer.testing import CliRunner

from dataweaver import cli
from dataweaver.dashboard import components
from dataweaver.dashboard.components import VerificationResult
from dataweaver.schemas import PipelineSpec


def legacy_spec(*, source_path: str = "input.csv") -> PipelineSpec:
    """Return a small validated legacy specification."""
    return PipelineSpec.model_validate(
        {
            "name": "dashboard_pipeline",
            "source": {"type": "csv", "path": source_path},
            "transforms": [
                {"type": "filter", "column": "age", "operator": "gte", "value": 18}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )


def multi_source_spec() -> PipelineSpec:
    """Return a validated graph with two joins to one normalized source path."""
    return PipelineSpec.model_validate(
        {
            "name": "multi_dashboard",
            "sources": [
                {"type": "csv", "path": "orders.csv"},
                {"type": "csv", "path": "./customers.csv"},
                {"type": "json", "path": "regions.json", "orientation": "records"},
            ],
            "transforms": [
                {"type": "join", "source": "customers.csv", "on": "customer_id", "how": "left"},
                {"type": "sort", "column": "customer_id", "ascending": True},
                {"type": "join", "source": "./customers.csv", "on": "account_id", "how": "inner"},
                {"type": "join", "source": "regions.json", "on": "region_id", "how": "outer"},
            ],
            "sink": {"type": "parquet", "path": "joined.parquet"},
        }
    )


def test_helper_import_has_no_streamlit_or_server_side_effects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden_run(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("import attempted to launch a process")

    monkeypatch.setattr(subprocess, "run", forbidden_run)
    imported = importlib.import_module("dataweaver.dashboard.components")

    assert "streamlit" not in imported.__dict__
    assert callable(imported.pipeline_graph_dot)


def test_app_import_does_not_invoke_main_or_require_streamlit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delitem(sys.modules, "streamlit", raising=False)
    module = importlib.import_module("dataweaver.dashboard.app")

    assert callable(module.main)
    assert "streamlit" not in module.__dict__


def test_stylesheet_loads_from_package_resources() -> None:
    css = components.load_package_css()

    assert ".block-container" in css
    assert "stGraphVizChart" in css


def test_bounded_dataframe_is_detached_and_limits_rows_and_columns() -> None:
    original = pd.DataFrame({f"column_{index}": range(6) for index in range(5)})

    displayed = components.bounded_dataframe(original, max_rows=2, max_columns=3)
    displayed.iloc[0, 0] = 999

    assert displayed.shape == (2, 3)
    assert original.iloc[0, 0] == 0
    with pytest.raises(ValueError, match="max_rows"):
        components.bounded_dataframe(original, max_rows=0)


def test_version_and_audit_tables_are_bounded_and_metadata_only() -> None:
    versions = [
        SimpleNamespace(
            version_id=f"v{index}",
            timestamp=f"2025-01-0{index + 1}T00:00:00Z",
            source_path=f"/spec/{index}.txt",
            spec_text="private raw specification",
            parsed_spec={"private": True},
        )
        for index in range(3)
    ]
    audits = [
        {
            "spec_name": f"spec-{index}",
            "user": "tester",
            "timestamp": "2025-01-01T00:00:00Z",
            "status": "success",
            "rows_processed": index,
            "extra": "must not display",
        }
        for index in range(3)
    ]

    version_table = components.bounded_version_history(versions, limit=2)
    audit_table = components.bounded_audit_history(audits, limit=1)

    assert version_table.to_dict("records") == [
        {"version_id": "v0", "timestamp": "2025-01-01T00:00:00Z", "source_path": "/spec/0.txt"},
        {"version_id": "v1", "timestamp": "2025-01-02T00:00:00Z", "source_path": "/spec/1.txt"},
    ]
    assert "spec_text" not in version_table.columns
    assert "parsed_spec" not in version_table.columns
    assert audit_table.columns.tolist() == [
        "spec_name", "user", "timestamp", "status", "rows_processed"
    ]
    assert audit_table.shape == (1, 5)


def test_legacy_graph_is_deterministic_and_escapes_untrusted_labels() -> None:
    source_path = 'input"\\folder\nrecords.csv'
    spec = legacy_spec(source_path=source_path)

    first = components.pipeline_graph_dot(spec)
    second = components.pipeline_graph_dot(spec)
    escaped_path = components.escape_dot_label(source_path)

    assert first == second
    assert f'Primary source\\ncsv\\n{escaped_path}' in first
    assert source_path not in first
    assert "source_0 -> transform_0;" in first
    assert "transform_0 -> sink_0;" in first
    assert "1. filter" in first
    assert 'source_0 [label=' in first
    assert all(source_path not in line.partition("[")[0] for line in first.splitlines())


def test_multi_source_graph_orders_flow_and_edges_every_matching_join() -> None:
    dot = components.pipeline_graph_dot(multi_source_spec())

    assert dot.index("1. join (left)") < dot.index("2. sort") < dot.index("3. join (inner)")
    assert dot.index("3. join (inner)") < dot.index("4. join (outer)") < dot.index("Sink")
    assert dot.count("source_1 -> transform_0;") == 1
    assert dot.count("source_1 -> transform_2;") == 1
    assert dot.count("source_2 -> transform_3;") == 1
    assert "source_0 -> transform_0;" in dot
    assert "transform_3 -> sink_0;" in dot


def test_graph_plugin_and_mask_labels_do_not_expose_sensitive_fields() -> None:
    spec = PipelineSpec.model_validate(
        {
            "name": "privacy",
            "source": {"type": "csv", "path": "safe.csv"},
            "transforms": [
                {"type": "add_column", "name": "private_note", "value": "raw scalar"},
                {"type": "plugin", "name": "trusted_enricher", "params": {"api_key": "TOP-SECRET", "factor": 42}},
                {"type": "mask_pii", "columns": ["ssn", "email"], "strategy": "partial"},
            ],
            "sink": {"type": "csv", "path": "masked.csv"},
        }
    )

    dot = components.pipeline_graph_dot(spec)

    assert "trusted_enricher" in dot
    assert "mask PII (partial)" in dot
    for private_value in ("TOP-SECRET", "api_key", "factor", "42", "ssn", "email", "private_note", "raw scalar"):
        assert private_value not in dot


def test_sanitize_text_redacts_secrets_and_bounds_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SERVICE_TOKEN", "environment-secret")
    monkeypatch.setenv("SHORT_SECRET", "xy")
    raw = (
        "API_KEY=inline-secret with spaces and punctuation!\n"
        "Authorization: Bearer token-value\n"
        "short value xy\n"
        + ("x\n" * 100)
    )

    sanitized = components.sanitize_text(raw, max_chars=120, max_lines=5)

    assert "inline-secret" not in sanitized
    assert "with spaces" not in sanitized
    assert "token-value" not in sanitized
    assert "environment-secret" not in sanitized
    assert "xy" not in sanitized
    assert "[REDACTED]" in sanitized
    assert sanitized.endswith("... [truncated]")
    assert len(sanitized) <= 120


@dataclass
class TrackingTemporaryDirectory:
    """Temporary-directory context manager that exposes cleanup state to tests."""

    tracker: dict[str, Any]

    def __post_init__(self) -> None:
        self._temporary = TemporaryDirectory(prefix="dashboard-test-")

    def __enter__(self) -> str:
        path = self._temporary.__enter__()
        self.tracker["path"] = Path(path)
        return path

    def __exit__(self, *args: Any) -> Any:
        result = self._temporary.__exit__(*args)
        self.tracker["cleaned"] = not self.tracker["path"].exists()
        return result


def tracking_factory(tracker: dict[str, Any]) -> Any:
    """Return an injectable temporary-directory factory."""
    return lambda **kwargs: TrackingTemporaryDirectory(tracker)


def test_verification_success_uses_worker_command_and_cleans_up() -> None:
    tracker: dict[str, Any] = {}
    observed: dict[str, Any] = {}

    def runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        directory = Path(kwargs["cwd"])
        observed["command"] = command
        observed["kwargs"] = kwargs
        assert (directory / "verification-spec.json").is_file()
        assert not (directory / "generated_pipeline.py").exists()
        (directory / "verification-result.json").write_text(
            json.dumps(
                {
                    "status": "success",
                    "returncode": 0,
                    "pytest_counts": {"passed": 1},
                    "rows_processed": 4,
                }
            ),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(command, 0, "private stdout", "private stderr")

    result = components.run_generated_verification(
        legacy_spec(),
        runner=runner,
        temporary_directory_factory=tracking_factory(tracker),
        timeout=7,
    )

    assert result == VerificationResult("success", 0, "", "", 4, "1 passed")
    assert observed["command"] == [
        sys.executable,
        "-m",
        "dataweaver.dashboard.verification_worker",
        "verification-spec.json",
        "verification-result.json",
    ]
    assert observed["kwargs"]["timeout"] == 7.0
    assert observed["kwargs"]["env"]["DATAWEAVER_GENERATED_TEST_TIMEOUT"] == "5.6"
    assert observed["kwargs"]["capture_output"] is True
    assert observed["kwargs"]["text"] is True
    assert observed["kwargs"]["check"] is False
    assert tracker["cleaned"] is True


def test_verification_worker_writes_multi_source_fixtures_and_safe_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataweaver.dashboard.verification_worker import run_worker

    spec = PipelineSpec.model_validate(
        {
            "name": "join_verification",
            "sources": [
                {"type": "csv", "path": "left.csv"},
                {"type": "csv", "path": "right.csv"},
            ],
            "transforms": [
                {"type": "join", "source": "right.csv", "on": "id", "how": "inner"}
            ],
            "sink": {"type": "csv", "path": "result.csv"},
        }
    )
    spec_path = tmp_path / "spec.json"
    result_path = tmp_path / "result.json"
    spec_path.write_text(spec.model_dump_json(exclude_none=True), encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    run_worker(spec_path, result_path)

    payload = json.loads(result_path.read_text(encoding="utf-8"))
    assert (tmp_path / "mock_input_1.csv").is_file()
    assert (tmp_path / "mock_input_2.csv").is_file()
    assert payload["status"] == "success"
    assert payload["rows_processed"] > 0
    assert payload["pytest_counts"] == {"passed": 1}
    assert set(payload) == {
        "pytest_counts", "returncode", "rows_processed", "status"
    }


def test_verification_failure_exposes_only_allowlisted_counts_and_cleans_up() -> None:
    tracker: dict[str, Any] = {}
    sensitive = "SSN 123-45-6789 alice@example.com credential hunter2"

    def runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        directory = Path(kwargs["cwd"])
        (directory / "verification-result.json").write_text(
            json.dumps(
                {
                    "status": "failure",
                    "returncode": 3,
                    "pytest_counts": {"failed": 1, "warnings": 2},
                    "rows_processed": 0,
                }
            ),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(command, 0, sensitive, sensitive)

    result = components.run_generated_verification(
        legacy_spec(),
        runner=runner,
        temporary_directory_factory=tracking_factory(tracker),
    )

    assert result.status == "failure"
    assert result.returncode == 3
    assert result.stdout == result.stderr == ""
    assert result.summary == "1 failed, 2 warnings"
    assert result.rows_processed == 0
    assert sensitive not in repr(result)
    assert tracker["cleaned"] is True


def test_verification_timeout_drops_child_output_and_cleans_up() -> None:
    tracker: dict[str, Any] = {}
    sensitive = b"123-45-6789 alice@example.com credential hunter2"

    def runner(command: list[str], **kwargs: Any) -> None:
        raise subprocess.TimeoutExpired(
            command,
            kwargs["timeout"],
            output=sensitive,
            stderr=sensitive,
        )

    result = components.run_generated_verification(
        legacy_spec(),
        runner=runner,
        temporary_directory_factory=tracking_factory(tracker),
        timeout=0.25,
    )

    assert result.status == "timeout"
    assert result.returncode is None
    assert result.stdout == result.stderr == ""
    assert result.summary == "Verification exceeded its execution deadline."
    assert tracker["cleaned"] is True


def test_verification_runner_error_is_generic_and_cleans_up() -> None:
    tracker: dict[str, Any] = {}

    def runner(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError(
            "123-45-6789 alice@example.com arbitrary credential hunter2"
        )

    result = components.run_generated_verification(
        legacy_spec(),
        runner=runner,
        temporary_directory_factory=tracking_factory(tracker),
    )

    assert result == VerificationResult(
        "error", None, "", "", 0, "Verification could not run."
    )
    assert tracker["cleaned"] is True


def test_cli_launcher_uses_exact_foreground_streamlit_arguments(tmp_path: Path) -> None:
    app_path = tmp_path / "installed" / "app.py"
    observed: dict[str, Any] = {}

    def runner(command: list[str], **kwargs: Any) -> SimpleNamespace:
        observed["command"] = command
        observed["kwargs"] = kwargs
        return SimpleNamespace(returncode=0)

    cli.launch_dashboard(
        runner=runner,
        dependency_finder=lambda name: object(),
        app_path=app_path,
    )

    assert observed["command"] == [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(app_path),
        "--server.address",
        "localhost",
        "--server.port",
        "8501",
        "--server.headless",
        "true",
    ]
    assert observed["kwargs"] == {"check": False}


def test_cli_launcher_reports_missing_dependency_without_running() -> None:
    called = False

    def runner(*args: Any, **kwargs: Any) -> None:
        nonlocal called
        called = True

    with pytest.raises(RuntimeError, match="Streamlit is not installed"):
        cli.launch_dashboard(
            runner=runner,
            dependency_finder=lambda name: None,
        )

    assert called is False


def test_cli_launcher_reports_nonzero_exit() -> None:
    with pytest.raises(RuntimeError, match="status 9"):
        cli.launch_dashboard(
            runner=lambda *args, **kwargs: SimpleNamespace(returncode=9),
            dependency_finder=lambda name: object(),
        )


def test_dashboard_typer_command_surfaces_launch_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail() -> None:
        raise RuntimeError("dashboard unavailable")

    monkeypatch.setattr(cli, "launch_dashboard", fail)
    result = CliRunner().invoke(cli.app, ["dashboard"])

    assert result.exit_code == 1
    assert "Error: dashboard unavailable" in result.output


class FakeStreamlit:
    """Small event-recording Streamlit test double for app composition."""

    def __init__(
        self,
        text: str,
        *,
        generate: bool = True,
        button_responses: dict[str, bool] | None = None,
    ) -> None:
        self.session_state: dict[str, Any] = {}
        self.text = text
        self.generate = generate
        self.button_responses = button_responses or {}
        self.events: list[tuple[str, Any]] = []
        self.errors: list[str] = []
        self.warnings: list[str] = []
        self.successes: list[str] = []
        self.tables: list[pd.DataFrame] = []
        self.code_blocks: list[str] = []
        self.graphs: list[str] = []
        self.buttons: list[dict[str, Any]] = []
        self.metrics: list[dict[str, Any]] = []
        self.downloads: list[dict[str, Any]] = []
        self.expanders: list[tuple[str, bool]] = []
        self.spinners: list[str] = []

    def __enter__(self) -> FakeStreamlit:
        return self

    def __exit__(self, *args: Any) -> bool:
        return False

    def set_page_config(self, **kwargs: Any) -> None:
        self.events.append(("page_config", kwargs))

    def markdown(self, value: object, *args: Any, **kwargs: Any) -> None:
        self.events.append(("markdown", str(value)))

    def title(self, value: object, *args: Any, **kwargs: Any) -> None:
        self.events.append(("title", str(value)))

    def caption(self, value: object, *args: Any, **kwargs: Any) -> None:
        self.events.append(("caption", str(value)))

    def text_area(self, label: str, *args: Any, **kwargs: Any) -> str:
        self.events.append(("text_area", label))
        return self.text

    def button(self, label: str, *args: Any, **kwargs: Any) -> bool:
        record = {"label": label, **kwargs}
        self.buttons.append(record)
        self.events.append(("button", record))
        return self.button_responses.get(label, self.generate)

    def subheader(self, value: object, *args: Any, **kwargs: Any) -> None:
        self.events.append(("subheader", str(value)))

    def code(self, value: object, *args: Any, **kwargs: Any) -> None:
        rendered = str(value)
        self.code_blocks.append(rendered)
        self.events.append(("code", rendered))

    def graphviz_chart(self, value: object, *args: Any, **kwargs: Any) -> None:
        rendered = str(value)
        self.graphs.append(rendered)
        self.events.append(("graph", rendered))

    def error(self, message: str) -> None:
        self.errors.append(message)
        self.events.append(("error", message))

    def warning(self, message: str) -> None:
        self.warnings.append(message)
        self.events.append(("warning", message))

    def success(self, message: str) -> None:
        self.successes.append(message)
        self.events.append(("success", message))

    def info(self, message: str, *args: Any, **kwargs: Any) -> None:
        self.events.append(("info", message))

    def dataframe(self, dataframe: pd.DataFrame, **kwargs: Any) -> None:
        self.tables.append(dataframe)
        self.events.append(("dataframe", dataframe))

    def columns(self, spec: int | list[Any], **kwargs: Any) -> list[FakeStreamlit]:
        count = spec if isinstance(spec, int) else len(spec)
        self.events.append(("columns", count))
        return [self for _ in range(count)]

    def metric(
        self,
        label: str,
        value: object,
        delta: object | None = None,
        **kwargs: Any,
    ) -> None:
        record = {"label": label, "value": value, "delta": delta, **kwargs}
        self.metrics.append(record)
        self.events.append(("metric", record))

    def download_button(self, label: str, **kwargs: Any) -> bool:
        record = {"label": label, **kwargs}
        self.downloads.append(record)
        self.events.append(("download", record))
        return False

    def expander(self, label: str, *, expanded: bool = False) -> FakeStreamlit:
        self.expanders.append((label, expanded))
        self.events.append(("expander", label))
        return self

    def spinner(self, text: str) -> FakeStreamlit:
        self.spinners.append(text)
        self.events.append(("spinner", text))
        return self


class EmptyVersionStore:
    """Version-store double with no public history."""

    def history_for_spec(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    def record(self, *args: Any, **kwargs: Any) -> None:
        pass


class EmptyAuditLogger:
    """Audit double with no execution history."""

    def history(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    def log(self, *args: Any, **kwargs: Any) -> None:
        pass


def test_app_surfaces_bounded_sanitized_parser_error() -> None:
    from dataweaver.dashboard.app import main

    class FailingParser:
        def parse(self, text: str) -> PipelineSpec:
            raise RuntimeError("API_KEY=do-not-show")

    class ForbiddenGenerator:
        def generate_code(self, spec: PipelineSpec) -> str:
            raise AssertionError("generator must not run")

    st = FakeStreamlit("invalid")
    st.session_state.update(
        {
            "parsed_spec": legacy_spec(),
            "generated_code": "stale generated code",
            "verification_result": VerificationResult("success", 0, "passed", ""),
        }
    )
    main(
        st_module=st,
        parser_factory=FailingParser,
        generator_factory=ForbiddenGenerator,
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=EmptyAuditLogger,
    )

    assert any("Could not parse" in message for message in st.errors)
    assert all("do-not-show" not in message for message in st.errors)
    assert st.session_state["parsed_spec"] is None
    assert st.session_state["generated_code"] == ""
    assert st.session_state["verification_result"] is None


def test_app_surfaces_generator_and_history_failures_without_crashing() -> None:
    from dataweaver.dashboard.app import main

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class FailingGenerator:
        def generate_code(self, spec: PipelineSpec) -> str:
            raise RuntimeError("generation failed")

    class FailingVersions:
        def history_for_spec(self, *args: Any, **kwargs: Any) -> list[Any]:
            raise ValueError("version history damaged")

    class FailingAudits:
        def history(self, *args: Any, **kwargs: Any) -> list[Any]:
            raise ValueError("audit history damaged")

    st = FakeStreamlit("valid")
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=FailingGenerator,
        version_store_factory=FailingVersions,
        audit_logger_factory=FailingAudits,
    )

    combined = "\n".join(st.errors)
    assert "Could not generate pipeline code" in combined
    assert "Could not load version history" in combined
    assert "Could not load execution history" in combined
    assert st.session_state["generated_code"] == ""



def test_dashboard_diagnostics_deny_arbitrary_pii_and_credentials() -> None:
    """Never render untrusted exception or child-output text in the dashboard."""
    from dataweaver.dashboard.app import main

    sensitive = "SSN 123-45-6789 alice@example.com arbitrary credential hunter2"

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class Generator:
        def generate_code(self, spec: PipelineSpec) -> str:
            return "print('safe generated code')"

    class FailingVersions:
        def record(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError(sensitive)

        def history_for_spec(self, *args: Any, **kwargs: Any) -> list[Any]:
            raise RuntimeError(sensitive)

    class FailingAudits:
        def log(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError(sensitive)

        def history(self, *args: Any, **kwargs: Any) -> list[Any]:
            raise RuntimeError(sensitive)

    def fail_verification(spec: PipelineSpec) -> VerificationResult:
        raise RuntimeError(sensitive)

    st = FakeStreamlit("valid specification")
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        verification_runner=fail_verification,
        version_store_factory=FailingVersions,
        audit_logger_factory=FailingAudits,
    )

    rendered = "\n".join(
        [*st.errors, *st.warnings, *st.successes, *st.code_blocks, *st.graphs]
    )
    for private_value in (
        "123-45-6789",
        "alice@example.com",
        "hunter2",
        "arbitrary credential",
    ):
        assert private_value not in rendered
    assert "Verification runner failed." in rendered


def test_editing_specification_invalidates_generated_dashboard_state() -> None:
    """Clear code, DAG, and verification before rendering an edited snapshot."""
    from dataweaver.dashboard.app import main

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class Generator:
        def generate_code(self, spec: PipelineSpec) -> str:
            return "print('generated')"

    st = FakeStreamlit("first specification")
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        verification_runner=lambda spec: VerificationResult(
            "success", 0, "", "", 3, "1 passed"
        ),
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=EmptyAuditLogger,
    )
    rendered_code = len(st.code_blocks)
    rendered_graphs = len(st.graphs)

    st.text = "edited specification"
    st.generate = False
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=EmptyAuditLogger,
    )

    assert st.session_state["parsed_spec"] is None
    assert st.session_state["generated_code"] == ""
    assert st.session_state["verification_result"] is None
    assert st.session_state["generated_spec_text"] is None
    assert len(st.code_blocks) == rendered_code
    assert len(st.graphs) == rendered_graphs


def test_dashboard_audits_verified_output_row_count_as_success() -> None:
    """Propagate a successful verified sink count to the audit event."""
    from dataweaver.dashboard.app import main

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class Generator:
        def generate_code(self, spec: PipelineSpec) -> str:
            return "print('generated')"

    class CapturingAudit:
        calls: list[tuple[str, str, int]] = []

        def log(self, spec_name: str, status: str, rows: int) -> None:
            type(self).calls.append((spec_name, status, rows))

        def history(self, *args: Any, **kwargs: Any) -> list[Any]:
            return []

    CapturingAudit.calls = []
    st = FakeStreamlit("valid specification")
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        verification_runner=lambda spec: VerificationResult(
            "success", 0, "", "", 7, "1 passed"
        ),
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=CapturingAudit,
    )

    assert CapturingAudit.calls == [("dashboard_pipeline", "success", 7)]
    assert "Pipeline generated and verified successfully." in st.successes
    assert "Generated pytest verification passed." in st.successes



def test_hanging_plugin_setup_is_bounded_by_outer_verification_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run trusted-plugin oracle work only inside the timed worker process."""
    home = tmp_path / "home"
    plugin_directory = home / ".dataweaver" / "plugins"
    plugin_directory.mkdir(parents=True)
    marker = tmp_path / "plugin-started.txt"
    (plugin_directory / "hanging.py").write_text(
        "from pathlib import Path\n"
        "import time\n"
        "from dataweaver.plugins import TransformPlugin\n"
        "class HangingPlugin(TransformPlugin):\n"
        "    @property\n"
        "    def name(self):\n"
        "        return 'hanging_plugin'\n"
        "    def transform(self, dataframe):\n"
        f"        Path({str(marker)!r}).write_text('started', encoding='utf-8')\n"
        "        time.sleep(30)\n"
        "        return dataframe\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    spec = PipelineSpec.model_validate(
        {
            "name": "hanging_verification",
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [
                {"type": "plugin", "name": "hanging_plugin", "params": {}}
            ],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )
    tracker: dict[str, Any] = {}
    started = time.monotonic()

    result = components.run_generated_verification(
        spec,
        timeout=4,
        temporary_directory_factory=tracking_factory(tracker),
    )

    assert result.status == "timeout"
    assert time.monotonic() - started < 10
    assert tracker["cleaned"] is True



@pytest.mark.parametrize(
    "payload",
    [
        {"status": "success", "returncode": 7, "pytest_counts": {"passed": 1}, "rows_processed": 1},
        {"status": "success", "returncode": 0, "pytest_counts": {}, "rows_processed": 1},
        {"status": "success", "returncode": 0, "pytest_counts": {"passed": 1, "failed": 1}, "rows_processed": 1},
        {"status": "failure", "returncode": 0, "pytest_counts": {"failed": 1}, "rows_processed": 0},
        {"status": "failure", "returncode": 3, "pytest_counts": {"failed": 1}, "rows_processed": 2},
        {"status": "error", "returncode": 1, "pytest_counts": {}, "rows_processed": 0},
        {"status": "error", "returncode": None, "pytest_counts": {"errors": 1}, "rows_processed": 0},
        {"status": "error", "returncode": None, "pytest_counts": {}, "rows_processed": 1},
        {"status": "failure", "returncode": True, "pytest_counts": {"failed": 1}, "rows_processed": 0},
        {"status": "failure", "returncode": 3, "pytest_counts": {"failed": "1"}, "rows_processed": 0},
        {"status": "failure", "returncode": 3, "pytest_counts": {"failed": 1}, "rows_processed": False},
        {"status": "success", "returncode": 0, "pytest_counts": {"passed": 1}},
        {"status": "success", "returncode": 0, "pytest_counts": {"passed": 1}, "rows_processed": 1, "extra": "field"},
    ],
)
def test_malformed_worker_payload_is_rejected_without_normalization(
    payload: dict[str, object],
) -> None:
    """Reject contradictory and incorrectly typed worker protocol payloads."""
    tracker: dict[str, Any] = {}

    def runner(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        directory = Path(kwargs["cwd"])
        (directory / "verification-result.json").write_text(
            json.dumps(payload),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(command, 0, "private", "private")

    result = components.run_generated_verification(
        legacy_spec(),
        runner=runner,
        temporary_directory_factory=tracking_factory(tracker),
    )

    assert result == VerificationResult(
        "error", None, "", "", 0, "Verification could not run."
    )
    assert tracker["cleaned"] is True


@pytest.mark.parametrize(
    "arguments",
    [
        ("unknown", None, "", "", 0, ""),
        ("success", True, "", "", 0, ""),
        ("success", 1, "", "", 0, ""),
        ("failure", 0, "", "", 0, ""),
        ("failure", 2, "", "", 1, ""),
        ("timeout", 2, "", "", 0, ""),
        ("error", None, "", "", -1, ""),
        ("error", None, 1, "", 0, ""),
        ("error", None, "", object(), 0, ""),
        ("error", None, "", "", False, ""),
        ("error", None, "", "", 0, None),
    ],
)
def test_verification_result_rejects_invalid_construction(
    arguments: tuple[object, ...],
) -> None:
    """Enforce runtime types and status relationships on direct construction."""
    with pytest.raises((TypeError, ValueError)):
        VerificationResult(*arguments)  # type: ignore[arg-type]


def test_app_revalidates_custom_runner_result_before_audit_or_success_render() -> None:
    """Convert a tampered custom result to a generic audited failure."""
    from dataweaver.dashboard.app import main

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class Generator:
        def generate_code(self, spec: PipelineSpec) -> str:
            return "print('generated')"

    class CapturingAudit:
        calls: list[tuple[str, str, int]] = []

        def log(self, spec_name: str, status: str, rows: int) -> None:
            type(self).calls.append((spec_name, status, rows))

        def history(self, *args: Any, **kwargs: Any) -> list[Any]:
            return []

    malformed = VerificationResult("success", 0, "", "", 5, "1 passed")
    object.__setattr__(malformed, "returncode", 9)
    CapturingAudit.calls = []
    st = FakeStreamlit("valid specification")

    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        verification_runner=lambda spec: malformed,
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=CapturingAudit,
    )

    assert CapturingAudit.calls == [("dashboard_pipeline", "failure", 0)]
    assert st.successes == []
    assert "Verification runner failed." in st.code_blocks
    assert any("could not be prepared or run" in message for message in st.errors)



def test_clipboard_control_round_trips_code_without_raw_script_injection() -> None:
    """Encode generated code and expose accessible browser-copy behavior only."""
    code = 'print("safe")\n"; window.injected = true; //\nπ'

    rendered = components.clipboard_button_html(code)
    encoded = rendered.split('const encoded = "', 1)[1].split('"', 1)[0]

    assert base64.b64decode(encoded).decode("utf-8") == code
    assert code not in rendered
    assert "window.injected" not in rendered
    assert "navigator.clipboard.writeText(code)" in rendered
    assert 'document.execCommand("copy")' in rendered
    assert 'aria-live="polite"' in rendered
    assert "focus-visible" in rendered

    calls: list[tuple[str, dict[str, Any]]] = []
    result = components.render_clipboard_button(
        code,
        html_renderer=lambda source, **kwargs: calls.append((source, kwargs))
        or "rendered",
    )
    assert result == "rendered"
    assert calls == [(rendered, {"height": 54, "scrolling": False})]


def test_pipeline_graph_uses_theme_independent_high_contrast_palette() -> None:
    """Keep the DAG readable even when Streamlit runs with a dark theme."""
    dot = components.pipeline_graph_dot(legacy_spec())

    assert 'bgcolor="#F8FAFC"' in dot
    assert 'style="rounded,filled"' in dot
    assert 'fontcolor="#0F172A"' in dot
    assert 'edge [color="#475569"' in dot
    assert 'fillcolor="#DBEAFE"' in dot
    assert 'fillcolor="#FFFFFF"' in dot
    assert 'fillcolor="#DCFCE7"' in dot
    assert 'bgcolor="transparent"' not in dot


def test_dashboard_styles_include_scrollable_graph_and_mobile_layout() -> None:
    css = components.load_package_css()

    assert 'background: #f8fafc' in css
    assert "overflow-x: auto" in css
    assert "@media (max-width: 768px)" in css
    assert ".dw-workflow" in css
    assert "grid-template-columns: 1fr" in css


def test_judge_dashboard_prioritizes_value_graph_code_and_export() -> None:
    """Render the product proof before collapsed verification and histories."""
    from dataweaver.dashboard.app import main

    generated_code = 'print("generated pipeline")\n'

    class Parser:
        def parse(self, text: str) -> PipelineSpec:
            return legacy_spec()

    class Generator:
        def generate_code(self, spec: PipelineSpec) -> str:
            return generated_code

    copied_payloads: list[str] = []
    st = FakeStreamlit("Read customers.csv and save active adults.")
    main(
        st_module=st,
        parser_factory=Parser,
        generator_factory=Generator,
        verification_runner=lambda spec: VerificationResult(
            "success", 0, "", "", 9, "1 passed"
        ),
        version_store_factory=EmptyVersionStore,
        audit_logger_factory=EmptyAuditLogger,
        clipboard_renderer=copied_payloads.append,
    )

    hero_index = next(
        index
        for index, (kind, value) in enumerate(st.events)
        if kind == "markdown" and '<section class="dw-hero"' in value
    )
    input_index = next(
        index for index, (kind, _) in enumerate(st.events) if kind == "text_area"
    )
    assert hero_index < input_index
    hero_markup = st.events[hero_index][1]
    assert "Turn plain English into tested Python ETL" in hero_markup
    assert "1 · Describe" in hero_markup
    assert "2 · Generate" in hero_markup
    assert "3 · Verify &amp; export" in hero_markup

    assert st.buttons == [
        {
            "label": "Generate Pipeline",
            "type": "primary",
            "use_container_width": True,
        }
    ]
    assert st.spinners == ["Building and verifying your pipeline…"]
    assert [(metric["label"], metric["value"]) for metric in st.metrics] == [
        ("Input sources", 1),
        ("Transform steps", 1),
        ("Output format", "CSV"),
        ("Verification", "Passed"),
    ]
    assert st.metrics[-1]["delta"] == "9 output rows checked"

    assert copied_payloads == [generated_code]
    assert len(st.downloads) == 1
    assert st.downloads[0] == {
        "label": "Download generated_pipeline.py",
        "data": generated_code,
        "file_name": "generated_pipeline.py",
        "mime": "text/x-python",
        "use_container_width": True,
    }

    subheaders = [value for kind, value in st.events if kind == "subheader"]
    assert subheaders == [
        "Describe your pipeline",
        "Pipeline Overview",
        "Pipeline DAG",
        "Generated Python",
        "Verification",
    ]
    generated_code_index = next(
        index
        for index, event in enumerate(st.events)
        if event == ("code", generated_code)
    )
    verification_index = st.events.index(("subheader", "Verification"))
    history_index = st.events.index(("expander", "Version & execution history"))
    assert generated_code_index < verification_index < history_index
    assert st.expanders == [
        ("Verification details", False),
        ("Version & execution history", False),
    ]
