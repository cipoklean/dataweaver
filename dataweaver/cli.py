"""Command-line interface for building DataWeaver ETL pipelines."""

from __future__ import annotations

from pathlib import Path

import typer
from rich import print as rich_print
from rich.console import Console
from rich.markup import escape
from rich.syntax import Syntax
from rich.table import Table

from dataweaver.engine import CodeGenerator, SpecParser
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_mock_data,
    write_dataframe_fixture,
)

app = typer.Typer(
    help="Generate deterministic ETL pipelines from plain-English specifications.",
    no_args_is_help=True,
)
console = Console()
_TEST_ARTIFACT_NAMES = frozenset(
    {
        "test_pipeline.py",
        *(f"mock_{kind}{extension}" for kind in ("input", "expected", "output") for extension in (".csv", ".xlsx", ".json", ".parquet", ".sqlite")),
    }
)


def _pipeline_summary(spec: PipelineSpec) -> Table:
    """Build a compact Source -> Transforms -> Sink summary table."""
    table = Table(title="Pipeline Summary")
    table.add_column("Pipeline", style="bold cyan")
    table.add_column("Source", style="green")
    table.add_column("Transforms", style="yellow")
    table.add_column("Sink", style="magenta")

    transforms = " -> ".join(step.type for step in spec.transforms) or "(none)"
    table.add_row(
        spec.name,
        f"{spec.source.type}: {spec.source.path}",
        transforms,
        f"{spec.sink.type}: {spec.sink.path}",
    )
    return table


def _test_artifacts_table(
    pipeline: Path,
    mock_input: Path,
    mock_expected: Path,
    generated_test: Path,
) -> Table:
    """Build a summary table for generated verification artifacts."""
    table = Table(title="Generated Test Suite")
    table.add_column("Artifact", style="bold cyan")
    table.add_column("Path", style="green")
    table.add_row("Pipeline", str(pipeline))
    table.add_row("Mock input", str(mock_input))
    table.add_row("Expected output", str(mock_expected))
    table.add_row("Pytest", str(generated_test))
    return table


def _exit_with_error(message: str) -> None:
    """Print a safe Rich error message and terminate the command."""
    rich_print(f"[red]Error: {escape(message)}[/red]")
    raise typer.Exit(code=1)


@app.callback()
def main() -> None:
    """Generate deterministic ETL pipelines from text specifications."""


@app.command()
def build(
    spec_file: Path = typer.Argument(
        ...,
        help="Path to the plain-English spec file",
    ),
    output: Path = typer.Option(
        "generated_pipeline.py",
        "--output",
        "-o",
        help="Output Python file path",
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
) -> None:
    """Build a Python ETL pipeline from a plain-English specification file."""
    if dry_run and with_tests:
        _exit_with_error("--dry-run and --with-tests cannot be used together")
    if with_tests and output.name.casefold() in _TEST_ARTIFACT_NAMES:
        _exit_with_error(
            f"Output filename '{output.name}' is reserved for generated test artifacts"
        )

    try:
        text = spec_file.read_text(encoding="utf-8")
    except FileNotFoundError:
        _exit_with_error(f"Specification file not found: {spec_file}")
    except (OSError, UnicodeError) as exc:
        _exit_with_error(f"Could not read specification file '{spec_file}': {exc}")

    try:
        with console.status("[bold cyan]Parsing specification...[/bold cyan]"):
            spec = SpecParser().parse(text)

        generator = CodeGenerator()
        with console.status("[bold cyan]Generating code...[/bold cyan]"):
            if dry_run:
                code = generator.generate_code(spec)
            else:
                destination = generator.generate_file(spec, output)

        if with_tests:
            with console.status("[bold cyan]Generating tests...[/bold cyan]"):
                input_df, expected_df = generate_mock_data(spec)
                artifact_directory = destination.parent
                artifact_names = artifact_names_for_spec(spec)
                mock_input = artifact_directory / artifact_names["mock_input"]
                mock_expected = artifact_directory / artifact_names["mock_expected"]
                generated_test = artifact_directory / artifact_names["test"]
                write_dataframe_fixture(input_df, mock_input, spec.source)
                write_dataframe_fixture(expected_df, mock_expected, spec.sink)
                PipelineTestGenerator().generate_file(
                    spec,
                    generated_test,
                    pipeline_path=destination.name,
                    mock_input_path=mock_input.name,
                    expected_path=mock_expected.name,
                    actual_output_path=artifact_names["mock_output"],
                )
    except Exception as exc:
        _exit_with_error(str(exc))

    if dry_run:
        console.print(Syntax(code, "python", line_numbers=True))
        rich_print(
            "[bold green]Success:[/bold green] dry run completed; no file was written."
        )
    else:
        rich_print(
            "[bold green]Success:[/bold green] generated pipeline at "
            f"[cyan]{escape(str(destination))}[/cyan]"
        )

    console.print(_pipeline_summary(spec))
    if with_tests:
        console.print(
            _test_artifacts_table(
                destination,
                mock_input,
                mock_expected,
                generated_test,
            )
        )
        run_directory = artifact_directory.resolve()
        rich_print(
            f"[bold]Run from {escape(str(run_directory))}:[/bold] "
            f"pytest {escape(generated_test.name)}"
        )


if __name__ == "__main__":
    app()
