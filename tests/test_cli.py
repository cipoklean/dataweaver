"""Tests for the Phase 4 Typer command-line interface."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
from typer.testing import CliRunner

from dataweaver import cli
from dataweaver.engine import SpecParsingError
from dataweaver.schemas import PipelineSpec

runner = CliRunner()


def pipeline_spec() -> PipelineSpec:
    """Return a validated pipeline for isolated CLI tests."""
    return PipelineSpec.model_validate(
        {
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
    )


def install_successful_parser(
    monkeypatch: pytest.MonkeyPatch,
    spec: PipelineSpec,
) -> None:
    """Replace the external LLM boundary with a deterministic parser double."""
    class SuccessfulParser:
        def parse(self, text: str) -> PipelineSpec:
            assert text == "Keep customers who are at least 18 years old."
            return spec

    monkeypatch.setattr(cli, "SpecParser", SuccessfulParser)


def test_valid_spec_file_generates_python_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.",
        encoding="utf-8",
    )
    output = tmp_path / "generated" / "pipeline.py"
    install_successful_parser(monkeypatch, pipeline_spec())

    result = runner.invoke(
        cli.app,
        ["build", str(spec_file), "--output", str(output)],
    )

    assert result.exit_code == 0, result.output
    assert output.exists()
    generated_code = output.read_text(encoding="utf-8")
    assert "PIPELINE_NAME = 'adult_customers'" in generated_code
    assert "dataframe.loc[dataframe['age'] >= 18].copy()" in generated_code
    assert "Success:" in result.output
    assert "Pipeline Summary" in result.output
    assert "customers.csv" in result.output
    assert "filter" in result.output
    assert "adults.csv" in result.output


def test_dry_run_prints_code_without_creating_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.",
        encoding="utf-8",
    )
    output = tmp_path / "must-not-exist.py"
    install_successful_parser(monkeypatch, pipeline_spec())

    result = runner.invoke(
        cli.app,
        [
            "build",
            str(spec_file),
            "--output",
            str(output),
            "--dry-run",
        ],
    )

    assert result.exit_code == 0, result.output
    assert not output.exists()
    assert "PIPELINE_NAME" in result.output
    assert "adult_customers" in result.output
    assert "dry run completed; no file was written" in result.output
    assert "Pipeline Summary" in result.output
    version_files = list((tmp_path / "local-versions").glob("*.json"))
    assert len(version_files) == 1


def test_parsing_error_exits_nonzero_and_prints_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec_file = tmp_path / "invalid.txt"
    spec_file.write_text("This is not a usable ETL specification.", encoding="utf-8")
    output = tmp_path / "pipeline.py"

    class FailingParser:
        def parse(self, text: str) -> PipelineSpec:
            raise SpecParsingError(
                "LLM did not return a valid pipeline specification",
                attempts=3,
                last_error="Invalid pipeline shape",
            )

    monkeypatch.setattr(cli, "SpecParser", FailingParser)

    result = runner.invoke(
        cli.app,
        ["build", str(spec_file), "--output", str(output)],
    )

    assert result.exit_code != 0
    assert "Error:" in result.output
    assert "LLM did not return a valid pipeline specification" in result.output
    assert not output.exists()


def test_missing_spec_file_returns_clear_error(tmp_path: Path) -> None:
    missing = tmp_path / "missing-spec.txt"

    result = runner.invoke(cli.app, ["build", str(missing)])

    assert result.exit_code != 0
    assert "Error:" in result.output
    assert "Specification file not found" in result.output
    assert missing.name in result.output



def test_with_tests_generates_pipeline_fixtures_and_pytest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.",
        encoding="utf-8",
    )
    output = tmp_path / "generated" / "pipeline.py"
    install_successful_parser(monkeypatch, pipeline_spec())

    result = runner.invoke(
        cli.app,
        [
            "build",
            str(spec_file),
            "--output",
            str(output),
            "--with-tests",
        ],
    )

    artifact_directory = output.parent
    mock_input = artifact_directory / "mock_input.csv"
    mock_expected = artifact_directory / "mock_expected.csv"
    generated_test = artifact_directory / "test_pipeline.py"
    assert result.exit_code == 0, result.output
    assert output.is_file()
    assert mock_input.is_file()
    assert mock_expected.is_file()
    assert generated_test.is_file()
    ast.parse(generated_test.read_text(encoding="utf-8"))
    assert "age" in mock_input.read_text(encoding="utf-8")
    assert "age" in mock_expected.read_text(encoding="utf-8")
    assert "Generated Test Suite" in result.output
    assert "pytest test_pipeline.py" in result.output


def test_dry_run_and_with_tests_are_mutually_exclusive(tmp_path: Path) -> None:
    output = tmp_path / "pipeline.py"

    result = runner.invoke(
        cli.app,
        [
            "build",
            str(tmp_path / "unused.txt"),
            "--output",
            str(output),
            "--dry-run",
            "--with-tests",
        ],
    )

    assert result.exit_code != 0
    assert "Error:" in result.output
    assert "--dry-run and --with-tests cannot be used together" in result.output
    assert not output.exists()



@pytest.mark.parametrize(
    "reserved_name",
    [
        "mock_input.csv",
        "mock_expected.csv",
        "mock_output.csv",
        "test_pipeline.py",
        "MOCK_INPUT.CSV",
        "mock_input_1.csv",
        "MOCK_INPUT_27.PARQUET",
    ],
)
def test_with_tests_rejects_reserved_pipeline_filenames(
    tmp_path: Path,
    reserved_name: str,
) -> None:
    output = tmp_path / reserved_name

    result = runner.invoke(
        cli.app,
        [
            "build",
            str(tmp_path / "unused.txt"),
            "--output",
            str(output),
            "--with-tests",
        ],
    )

    assert result.exit_code != 0
    assert "Error:" in result.output
    assert "reserved for generated test" in result.output
    assert "artifacts" in result.output
    assert not output.exists()



@pytest.mark.parametrize(
    ("io_type", "extra", "extension"),
    [
        ("excel", {"sheet_name": "Data"}, ".xlsx"),
        ("json", {"orientation": "records"}, ".json"),
        ("parquet", {}, ".parquet"),
        ("sqlite", {"table": "records"}, ".sqlite"),
    ],
)
def test_with_tests_uses_extension_matched_artifacts_for_non_csv_io(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    io_type: str,
    extra: dict[str, str],
    extension: str,
) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Build a format-specific pipeline.", encoding="utf-8")
    output = tmp_path / "generated" / "pipeline.py"
    spec = PipelineSpec.model_validate(
        {
            "name": f"cli_{io_type}",
            "source": {"type": io_type, "path": f"input{extension}", **extra},
            "transforms": [{"type": "add_column", "name": "loaded", "value": True}],
            "sink": {"type": io_type, "path": f"output{extension}", **extra},
        }
    )

    class FormatParser:
        def parse(self, text: str) -> PipelineSpec:
            assert text == "Build a format-specific pipeline."
            return spec

    monkeypatch.setattr(cli, "SpecParser", FormatParser)

    result = runner.invoke(
        cli.app,
        ["build", str(spec_file), "--output", str(output), "--with-tests"],
    )

    assert result.exit_code == 0, result.output
    assert (output.parent / f"mock_input{extension}").is_file()
    assert (output.parent / f"mock_expected{extension}").is_file()
    generated_test = output.parent / "test_pipeline.py"
    assert generated_test.is_file()
    contents = generated_test.read_text(encoding="utf-8")
    assert f"mock_input{extension}" in contents
    assert f"mock_expected{extension}" in contents



def test_with_tests_generates_all_multi_source_artifacts_and_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text("Join customers and profiles.", encoding="utf-8")
    output = tmp_path / "generated" / "pipeline.py"
    spec = PipelineSpec.model_validate(
        {
            "name": "multi_cli",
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

    class MultiParser:
        def parse(self, text: str) -> PipelineSpec:
            assert text == "Join customers and profiles."
            return spec

    monkeypatch.setattr(cli, "SpecParser", MultiParser)

    result = runner.invoke(
        cli.app,
        ["build", str(spec_file), "--output", str(output), "--with-tests"],
    )

    assert result.exit_code == 0, result.output
    assert (output.parent / "mock_input_1.csv").is_file()
    assert (output.parent / "mock_input_2.json").is_file()
    assert (output.parent / "mock_expected.csv").is_file()
    generated_test = output.parent / "test_pipeline.py"
    assert generated_test.is_file()
    contents = generated_test.read_text(encoding="utf-8")
    assert "mock_input_1.csv" in contents
    assert "mock_input_2.json" in contents
    assert "customers.csv" in result.output
    assert "profiles.json" in result.output
    assert "Mock input 1" in result.output
    assert "Mock input 2" in result.output



@pytest.fixture(autouse=True)
def isolated_local_build_stores(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> dict[str, Path]:
    """Keep CLI audit and version writes inside each test directory."""
    from dataweaver.security import AuditLogger as RealAuditLogger
    from dataweaver.versioning import VersionRepository as RealVersionRepository

    audit_path = tmp_path / "local-audit.log"
    version_root = tmp_path / "local-versions"
    monkeypatch.setattr(
        cli,
        "AuditLogger",
        lambda: RealAuditLogger(audit_path, user_resolver=lambda: "cli-tester"),
    )
    monkeypatch.setattr(
        cli,
        "VersionRepository",
        lambda: RealVersionRepository(version_root),
    )
    return {"audit": audit_path, "versions": version_root}


def test_build_attempts_are_audited_exactly_once_with_safe_fields(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    isolated_local_build_stores: dict[str, Path],
) -> None:
    from dataweaver.security import AuditLogger as RealAuditLogger

    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.", encoding="utf-8"
    )
    install_successful_parser(monkeypatch, pipeline_spec())

    success = runner.invoke(
        cli.app,
        ["build", str(spec_file), "--output", str(tmp_path / "pipeline.py")],
    )
    failure = runner.invoke(cli.app, ["build", str(tmp_path / "missing.txt")])

    assert success.exit_code == 0, success.output
    assert failure.exit_code != 0
    entries = RealAuditLogger(isolated_local_build_stores["audit"]).history(10)
    assert len(entries) == 2
    assert [entry.status for entry in entries] == ["failure", "success"]
    assert set(entries[0].to_dict()) == {
        "spec_name",
        "user",
        "timestamp",
        "status",
        "rows_processed",
    }
    audit_text = isolated_local_build_stores["audit"].read_text(encoding="utf-8")
    assert "Keep customers" not in audit_text
    assert "PIPELINE_NAME" not in audit_text


def test_audit_command_honors_last_and_escapes_values(
    isolated_local_build_stores: dict[str, Path],
) -> None:
    from dataweaver.security import AuditLogger as RealAuditLogger

    logger = RealAuditLogger(
        isolated_local_build_stores["audit"],
        user_resolver=lambda: "[red]tester[/red]",
    )
    logger.log("first", "success", 1)
    logger.log("[bold]second[/bold]", "failure", 0)

    result = runner.invoke(cli.app, ["audit", "--last", "1"])

    assert result.exit_code == 0, result.output
    assert "second" in result.output
    assert "first" not in result.output
    assert "[bold]" in result.output



def test_preview_cli_renders_input_output_without_saved_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Render isolated preview tables while leaving no build artifacts."""
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.", encoding="utf-8"
    )
    install_successful_parser(monkeypatch, pipeline_spec())

    result = runner.invoke(cli.app, ["build", str(spec_file), "--preview"])

    assert result.exit_code == 0, result.output
    assert "Input" in result.output
    assert "Output" in result.output
    assert "preview completed; no artifacts were saved" in result.output
    assert not (tmp_path / "generated_pipeline.py").exists()


def test_preview_command_renders_input_output_without_saved_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expose preview as a first-class CLI command as well as a build mode."""
    spec_file = tmp_path / "pipeline.txt"
    spec_file.write_text(
        "Keep customers who are at least 18 years old.", encoding="utf-8"
    )
    install_successful_parser(monkeypatch, pipeline_spec())

    result = runner.invoke(cli.app, ["preview", str(spec_file)])

    assert result.exit_code == 0, result.output
    assert "Input" in result.output
    assert "Output" in result.output
    assert "preview completed; no artifacts were saved" in result.output
    assert not (tmp_path / "generated_pipeline.py").exists()


def test_history_diff_and_rollback_cli_forms(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Expose version history, deterministic diff, and atomic rollback forms."""
    from dataweaver.versioning import VersionRepository as RealVersionRepository

    versions = RealVersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    first = versions.record(source, "old text\n", pipeline_spec())
    renamed_spec = pipeline_spec().model_copy(update={"name": "new-name"})
    second = versions.record(source, "new text\n", renamed_spec)
    source.write_text("current text\n", encoding="utf-8")
    monkeypatch.setattr(cli, "_version_repository", lambda: versions)

    history_result = runner.invoke(cli.app, ["history", str(source)])
    diff_result = runner.invoke(
        cli.app, ["diff", first.version_id, second.version_id]
    )
    rollback_result = runner.invoke(cli.app, ["rollback", first.version_id])

    assert history_result.exit_code == 0, history_result.output
    assert first.version_id in history_result.output
    assert second.version_id in history_result.output
    assert diff_result.exit_code == 0, diff_result.output
    assert "-old text" in diff_result.output
    assert "+new text" in diff_result.output
    assert rollback_result.exit_code == 0, rollback_result.output
    assert source.read_bytes() == b"old text\n"
