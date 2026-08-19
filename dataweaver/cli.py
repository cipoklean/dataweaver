"""Command-line interface for building DataWeaver ETL pipelines."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import sys
from typing import Any

import typer
from typer.core import TyperGroup
from rich import print as rich_print
from rich.console import Console
from rich.markup import escape
from rich.syntax import Syntax
from rich.table import Table
from rich.text import Text

from dataweaver.build_service import (
    BuildRequest,
    BuildResult,
    BuildService,
    dataframe_preview_table,
)
from dataweaver.engine import CodeGenerator, SpecParser
from dataweaver.scheduler import ScheduleRepository, ScheduleRunner
from dataweaver.schemas import PipelineSpec
from dataweaver.security import AuditLogger
from dataweaver.versioning import VersionRepository

class _HybridScheduleGroup(TyperGroup):
    """Route bare specification arguments to the hidden create command."""

    def parse_args(self, context: object, args: list[str]) -> list[str]:
        """Preserve subcommands while rewriting the external create syntax."""
        if (
            args
            and args[0] not in self.commands
            and args[0] not in {"--help", "-h"}
        ):
            args = ["create", *args]
        return super().parse_args(context, args)


app = typer.Typer(
    help="Generate deterministic ETL pipelines from plain-English specifications.",
    no_args_is_help=True,
)
schedule_app = typer.Typer(
    cls=_HybridScheduleGroup,
    help=(
        "Create with 'dataweaver schedule SPEC --cron EXPR', or list, remove, "
        "and run persistent local schedules."
    ),
    invoke_without_command=True,
    no_args_is_help=False,
)
app.add_typer(schedule_app, name="schedule")
console = Console()


def _pipeline_summary(spec: PipelineSpec) -> Table:
    """Build a compact Sources -> Transforms -> Sink summary table."""
    table = Table(title="Pipeline Summary")
    table.add_column("Pipeline", style="bold cyan")
    table.add_column("Source" if spec.source is not None else "Sources", style="green")
    table.add_column("Transforms", style="yellow")
    table.add_column("Sink", style="magenta")

    transforms = " -> ".join(step.type for step in spec.transforms) or "(none)"
    sources = "\n".join(
        f"{source.type}: {source.path}" for source in spec.configured_sources()
    )
    table.add_row(
        Text(spec.name),
        Text(sources),
        Text(transforms),
        Text(f"{spec.sink.type}: {spec.sink.path}"),
    )
    return table


def _test_artifacts_table(result: BuildResult) -> Table:
    """Build a summary table for generated verification artifacts."""
    assert result.destination is not None
    assert result.mock_inputs is not None
    assert result.mock_expected is not None
    assert result.generated_test is not None
    table = Table(title="Generated Test Suite")
    table.add_column("Artifact", style="bold cyan")
    table.add_column("Path", style="green")
    table.add_row("Pipeline", Text(str(result.destination)))
    for index, mock_input in enumerate(result.mock_inputs, start=1):
        label = "Mock input" if len(result.mock_inputs) == 1 else f"Mock input {index}"
        table.add_row(label, Text(str(mock_input)))
    table.add_row("Expected output", Text(str(result.mock_expected)))
    table.add_row("Pytest", Text(str(result.generated_test)))
    return table


def _exit_with_error(message: str) -> None:
    """Print a safe Rich error message and terminate the command."""
    rich_print(f"[red]Error: {escape(message)}[/red]")
    raise typer.Exit(code=1)


def _print_preview_result(result: BuildResult) -> None:
    """Print bounded deterministic preview inputs and output."""
    assert result.preview_inputs is not None
    assert result.preview_output is not None
    for title, dataframe in result.preview_inputs:
        console.print(dataframe_preview_table(dataframe, title))
    console.print(dataframe_preview_table(result.preview_output, "Output"))
    rich_print(
        "[bold green]Success:[/bold green] preview completed; no artifacts were saved."
    )


def _build_service() -> BuildService:
    """Create the production service while preserving module-level patch seams."""
    return BuildService(
        parser_factory=SpecParser,
        generator_factory=CodeGenerator,
        audit_logger=AuditLogger(),
        version_repository=VersionRepository(),
    )


def _schedule_repository() -> ScheduleRepository:
    """Create the default injectable schedule repository."""
    return ScheduleRepository()


def _version_repository() -> VersionRepository:
    """Create the default injectable version repository."""
    return VersionRepository()


def _audit_logger() -> AuditLogger:
    """Create the default injectable audit logger."""
    return AuditLogger()


def launch_dashboard(
    *,
    runner: Any = subprocess.run,
    dependency_finder: Any = importlib.util.find_spec,
    app_path: Path | None = None,
) -> None:
    """Launch the installed Streamlit dashboard in the foreground."""
    if dependency_finder("streamlit") is None:
        raise RuntimeError(
            "Streamlit is not installed; install the pinned DataWeaver runtime "
            "dependencies before launching the dashboard"
        )
    installed_app_path = (
        Path(__file__).resolve().parent / "dashboard" / "app.py"
        if app_path is None
        else Path(app_path)
    )
    command = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(installed_app_path),
        "--server.address",
        "localhost",
        "--server.port",
        "8501",
        "--server.headless",
        "true",
    ]
    completed = runner(command, check=False)
    if completed.returncode != 0:
        raise RuntimeError(
            "Streamlit dashboard exited with status "
            f"{completed.returncode}"
        )


def _scheduled_build(spec_file: Path, output: Path | None) -> BuildResult:
    """Execute a scheduled job through the same audited normal build service."""
    return _build_service().build(BuildRequest(spec_file=spec_file, output=output))


@app.callback()
def main() -> None:
    """Generate deterministic ETL pipelines from text specifications."""


@app.command()
def dashboard() -> None:
    """Launch the local Streamlit dashboard on localhost port 8501."""
    try:
        launch_dashboard()
    except Exception as exc:
        _exit_with_error(str(exc))


@app.command()
def build(
    spec_file: Path = typer.Argument(
        ...,
        help="Path to the plain-English spec file",
    ),
    output: Path | None = typer.Option(
        None,
        "--output",
        "-o",
        help="Output Python file path (default: generated_pipeline.py)",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Print generated Python code instead of saving it",
    ),
    with_tests: bool = typer.Option(
        False,
        "--with-tests",
        help="Generate deterministic mock data and a pytest verification file",
    ),
    preview: bool = typer.Option(
        False,
        "--preview",
        help="Execute generated code against temporary deterministic mock data",
    ),
) -> None:
    """Build a Python ETL pipeline from a plain-English specification file."""
    try:
        result = _build_service().build(
            BuildRequest(
                spec_file=spec_file,
                output=output,
                dry_run=dry_run,
                with_tests=with_tests,
                preview=preview,
            )
        )
    except Exception as exc:
        _exit_with_error(str(exc))

    if dry_run:
        assert result.code is not None
        console.print(Syntax(result.code, "python", line_numbers=True))
        rich_print(
            "[bold green]Success:[/bold green] dry run completed; no file was written."
        )
    elif preview:
        _print_preview_result(result)
    else:
        assert result.destination is not None
        rich_print(
            "[bold green]Success:[/bold green] generated pipeline at "
            f"[cyan]{escape(str(result.destination))}[/cyan]"
        )

    console.print(_pipeline_summary(result.spec))
    if with_tests:
        console.print(_test_artifacts_table(result))
        assert result.destination is not None
        assert result.generated_test is not None
        run_directory = result.destination.parent.resolve()
        rich_print(
            f"[bold]Run from {escape(str(run_directory))}:[/bold] "
            f"pytest {escape(result.generated_test.name)}"
        )


@app.command()
def preview(
    spec_file: Path = typer.Argument(
        ...,
        help="Path to the plain-English spec file",
    ),
) -> None:
    """Preview a generated pipeline against temporary deterministic fixtures."""
    try:
        result = _build_service().build(
            BuildRequest(spec_file=spec_file, preview=True)
        )
    except Exception as exc:
        _exit_with_error(str(exc))
    _print_preview_result(result)
    console.print(_pipeline_summary(result.spec))


@app.command()
def history(
    spec_file: Path = typer.Argument(..., help="Specification file whose history to show"),
) -> None:
    """Show saved versions for one specification path."""
    try:
        records = _version_repository().history_for_spec(spec_file, newest_first=True)
    except Exception as exc:
        _exit_with_error(str(exc))
    table = Table(title="Specification History")
    table.add_column("Version", style="bold cyan")
    table.add_column("Timestamp", style="green")
    table.add_column("Source", style="magenta")
    for record in records:
        table.add_row(Text(record.version_id), Text(record.timestamp), Text(record.source_path))
    console.print(table)


@app.command()
def diff(
    first: str = typer.Argument(..., help="First version ID or unique prefix"),
    second: str = typer.Argument(..., help="Second version ID or unique prefix"),
) -> None:
    """Show deterministic text and parsed-structure differences."""
    try:
        difference = _version_repository().diff(first, second)
    except Exception as exc:
        _exit_with_error(str(exc))
    console.print(Syntax(difference, "diff"))


@app.command()
def rollback(
    version: str = typer.Argument(..., help="Version ID or unique prefix to restore"),
) -> None:
    """Atomically restore a specification and save a rollback history event."""
    try:
        record = _version_repository().rollback(version)
    except Exception as exc:
        _exit_with_error(str(exc))
    rich_print(
        "[bold green]Success:[/bold green] restored specification from version "
        f"[cyan]{escape(version)}[/cyan]; recorded [cyan]{escape(record.version_id)}[/cyan]"
    )


@app.command()
def audit(
    last: int = typer.Option(10, "--last", min=1, help="Number of newest entries to show"),
) -> None:
    """Show bounded newest-first build audit history."""
    try:
        entries = _audit_logger().history(last)
    except Exception as exc:
        _exit_with_error(str(exc))
    table = Table(title="Build Audit")
    table.add_column("Spec", style="bold cyan")
    table.add_column("User", style="green")
    table.add_column("Timestamp")
    table.add_column("Status")
    table.add_column("Rows", justify="right")
    for entry in entries:
        table.add_row(
            Text(entry.spec_name),
            Text(entry.user),
            Text(entry.timestamp),
            Text(entry.status),
            Text(str(entry.rows_processed)),
        )
    console.print(table)


@schedule_app.callback(invoke_without_command=True)
def schedule() -> None:
    """Manage persistent local schedules."""


@schedule_app.command("create", hidden=True)
def schedule_create(
    spec_file: Path = typer.Argument(
        ...,
        help="Specification file to schedule",
    ),
    cron: str = typer.Option(
        ...,
        "--cron",
        help="Standard five-field cron expression",
    ),
    output: Path | None = typer.Option(
        None,
        "--output",
        "-o",
        help="Optional output path for scheduled builds",
    ),
) -> None:
    """Create a persistent schedule through the external bare-spec syntax."""
    try:
        record = _schedule_repository().add(spec_file, cron, output)
    except Exception as exc:
        _exit_with_error(str(exc))
    rich_print(
        "[bold green]Success:[/bold green] created schedule "
        f"[cyan]{escape(record.id)}[/cyan]"
    )


@schedule_app.command("list")
def schedule_list() -> None:
    """List persistent schedules in deterministic creation order."""
    try:
        records = _schedule_repository().list()
    except Exception as exc:
        _exit_with_error(str(exc))
    table = Table(title="Scheduled Builds")
    table.add_column("ID", style="bold cyan")
    table.add_column("Cron", style="green")
    table.add_column("Specification")
    table.add_column("Output")
    table.add_column("Created (UTC)")
    for record in records:
        table.add_row(
            Text(record.id),
            Text(record.cron),
            Text(record.spec_path),
            Text(record.output_path or "(default)"),
            Text(record.created_at),
        )
    console.print(table)


@schedule_app.command("remove")
def schedule_remove(
    schedule_id: str = typer.Argument(..., help="Schedule ID to remove"),
) -> None:
    """Remove one persistent schedule by ID."""
    try:
        record = _schedule_repository().remove(schedule_id)
    except Exception as exc:
        _exit_with_error(str(exc))
    rich_print(
        "[bold green]Success:[/bold green] removed schedule "
        f"[cyan]{escape(record.id)}[/cyan]"
    )


@schedule_app.command("run")
def schedule_run() -> None:
    """Run the blocking scheduler for all persisted local jobs."""
    try:
        ScheduleRunner(_schedule_repository(), _scheduled_build).run()
    except (KeyboardInterrupt, SystemExit):
        return
    except Exception as exc:
        _exit_with_error(str(exc))


if __name__ == "__main__":
    app()
