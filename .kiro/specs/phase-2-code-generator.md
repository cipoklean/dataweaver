# DataWeaver Phase 2 Specification: Deterministic Code Generator

## Scope

Implement Phase 2 only. Convert an already validated `PipelineSpec` into a deterministic, standalone Python/Pandas script. Do not modify Phase 1 schemas and do not implement LLM parsing, CLI commands, or test-file generation.

## Template Structure

`dataweaver/templates/etl_pipeline.py.jinja` renders a complete Python script with:

1. A generated-file docstring and imports for `logging`, `os`, `sys`, and `pandas`.
2. Logging configured to emit readable messages to standard output.
3. Literal constants for pipeline name, source path, and sink path, encoded through a Python-literal Jinja filter so untrusted schema strings cannot alter generated syntax.
4. A reusable column-presence check that raises a descriptive `KeyError`.
5. A `run_pipeline() -> int` entry point that:
   - Verifies and reads the source CSV.
   - Logs the initial row count.
   - Applies transforms in list order.
   - Validates required columns before each operation.
   - Logs rows before and after every transform.
   - Creates the output parent directory when needed.
   - Writes CSV without a Pandas index.
   - Logs the final row count and output path.
6. Explicit handling for missing files, empty CSV files, missing columns, permissions, and expected data/OS failures, plus logged fallback handling for unexpected failures.
7. A standard `if __name__ == "__main__"` block that exits with the return code.

### Transform Rendering

- `filter`: use `.loc[...]` plus `.copy()` and map `eq`, `ne`, `gt`, `gte`, `lt`, and `lte` to their Python comparison operators.
- `drop_null`: use `dropna(subset=[...])` with all validated columns.
- `math_operation`: assign an `add` or `multiply` expression to the selected column.
- `rename_column`: reject an existing destination column, then call `rename(columns={...})`.

All transform comments and statements include a stable one-based step number. Rendering the same specification twice must return byte-identical text.

## Generator API Design

`dataweaver/engine/generator.py` exposes `CodeGenerator`:

- Constructor: optionally accepts a template directory; otherwise resolves the packaged `dataweaver/templates` directory relative to the module.
- Jinja configuration: `Environment` with `FileSystemLoader`, `StrictUndefined`, deterministic whitespace settings, no HTML autoescaping, and a Python-literal filter.
- `generate_code(spec: PipelineSpec) -> str`:
  - Rejects objects that are not validated `PipelineSpec` instances.
  - Renders and returns the complete script.
- `generate_file(spec: PipelineSpec, output_path: str | Path) -> Path`:
  - Generates the script once.
  - Creates missing parent directories.
  - Writes UTF-8 text with normalized LF newlines.
  - Returns the resulting `Path`.

`dataweaver/engine/__init__.py` exports `CodeGenerator`. The Jinja template is included as package data.

## Dependencies

Add exact runtime pins for Jinja2 and Pandas while preserving the existing exact Pydantic and pytest pins.

## Test Cases

`tests/test_generator.py` covers:

1. A simple CSV/filter pipeline renders expected standalone code.
2. Every generated script parses with `ast.parse()`.
3. Identical specifications produce identical output.
4. All four transform types and every filter/math branch render correctly and in order.
5. Required imports, logging, row summaries, entry point, and error handlers are present.
6. `generate_file` creates parent directories, writes exact generated content, and returns a `Path`.
7. Invalid generator input is rejected.
8. Special characters in paths, names, columns, and values remain safe Python literals.
9. A generated script executes in a subprocess against temporary CSV data and produces the expected rows, columns, and values.
10. Generated scripts return a non-zero status with useful output for a missing source and a missing required column.
11. The generated script contains no import from `dataweaver`.
12. The complete Phase 1 and Phase 2 test suite passes.

## Acceptance Criteria

- No Phase 1 schema file is changed.
- Jinja uses `Environment` and `FileSystemLoader`.
- Generated code is deterministic, standalone, syntactically valid, and executable with Python when Pandas is installed.
- All tests pass.
- No Phase 3 implementation is added.
