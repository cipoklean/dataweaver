# Phase 4: CLI & Integration

## Goal

Provide a cross-platform command-line interface that converts a plain-English ETL specification file into a generated Python pipeline by composing the existing `SpecParser` and `CodeGenerator` public APIs.

## Command

```text
dataweaver build SPEC_FILE [--output PATH] [--dry-run]
```

### Arguments

- `SPEC_FILE` (required): Path to a UTF-8 text file containing the plain-English ETL specification.

### Options

- `--output PATH`: Destination for generated Python code. Defaults to `generated_pipeline.py`.
- `--dry-run`: Render the generated Python source with Rich syntax highlighting instead of writing a file. The output path is ignored in this mode.
- `--help`: Display Typer-generated command help.

## Processing Flow

1. Read `SPEC_FILE` as UTF-8 text.
2. Show a Rich `Parsing specification...` status spinner while constructing `SpecParser` and calling `parse(text)`.
3. Show a Rich `Generating code...` status spinner while generating output:
   - Normal mode calls `CodeGenerator.generate_file(spec, output)`.
   - Dry-run mode calls `CodeGenerator.generate_code(spec)` and prints it with `rich.syntax.Syntax` using Python highlighting.
4. Print a success message.
5. Print a Rich summary table containing the pipeline name and its `Source -> Transforms -> Sink` flow. Transforms are shown in declared execution order; a pipeline without transforms is identified as having no transforms.

## Error Handling

The command catches expected user-facing failures at its boundary, prints `Error: <message>` in red with Rich, and exits with a non-zero status:

- Missing input file: report that the specification file was not found.
- Invalid or unreadable input path: report the operating-system or decoding error.
- Missing/invalid LLM configuration or API key: preserve the helpful message raised when `SpecParser()` initializes.
- LLM or schema parsing failure: report the `SpecParsingError` message.
- Code generation or output-write failure: report the underlying validation or filesystem message.

Errors are not allowed to produce a success table or a generated output file through the CLI. Typer handles command-line usage errors such as omitted arguments.

## Cross-Platform Behavior

All paths use `pathlib.Path`; no path separator is hard-coded. Files are read and written as UTF-8. Code generation remains responsible for creating output parent directories and normalizing generated source newlines.

## Packaging

Expose the Typer application as an installed console command:

```toml
[project.scripts]
dataweaver = "dataweaver.cli:app"
```

Typer and Rich are runtime dependencies because the installed entry point imports both.

## Test Strategy

Use `typer.testing.CliRunner` with temporary directories and monkeypatched parser test doubles so tests never call an external LLM or require credentials.

Required cases:

1. A valid text specification writes the requested Python output file and prints the success summary.
2. `--dry-run` prints highlighted generated Python and does not create the output file.
3. A parser failure exits non-zero and prints an `Error:` message.
4. A missing specification file exits non-zero with a clear not-found error.

After targeted CLI tests pass, run the entire Phase 1-4 pytest suite to detect regressions.