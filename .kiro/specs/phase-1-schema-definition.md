# DataWeaver Phase 1 Specification: Schema Definition

## Scope

Implement Phase 1 only. Define and test the validated data contract that later parser and generator phases will consume. Do not implement templates, generation, LLM parsing, CLI integration, or generated-pipeline tests in this phase.

## Requirements

1. The project targets Python 3.10 or newer and uses Pydantic v2.
2. `dataweaver/schemas/pipeline.py` must expose:
   - `SourceConfig`
   - `TransformStep`
   - `SinkConfig`
   - `PipelineSpec`
3. Every model must reject unknown fields and unintended type coercion.
4. Required names, paths, and column names must remain non-empty after surrounding whitespace is removed.
5. `SourceConfig` describes a CSV source with:
   - `type`: exactly `"csv"`
   - `path`: non-empty input path
6. `SinkConfig` describes a CSV sink with:
   - `type`: exactly `"csv"`
   - `path`: non-empty output path
7. `TransformStep` supports exactly these shapes:
   - Filter: `type="filter"`, `column`, `operator`, and scalar `value`. Operators are `eq`, `ne`, `gt`, `gte`, `lt`, and `lte`.
   - Drop nulls: `type="drop_null"` and a non-empty, duplicate-free `columns` list.
   - Math operation: `type="math_operation"`, `column`, `operation` (`add` or `multiply`), and a finite numeric `value` that is not a boolean.
   - Rename column: `type="rename_column"`, `column`, and `new_name`; source and destination names must differ.
8. Fields belonging to another transform type must be rejected rather than ignored.
9. `PipelineSpec` contains a non-empty `name`, one `source`, zero or more ordered `transforms`, and one `sink`.
10. The input and output paths must differ to avoid overwriting the source.

## Test Requirements

Pytest coverage must include:

- A complete valid pipeline using all transform types.
- A valid pipeline without transforms.
- JSON round-trip behavior.
- Every allowed filter operator and math operation.
- Rejection of missing required fields, unknown model fields, unsupported config/transform types, empty strings, invalid operator/operation values, wrong value types, non-finite math values, empty or duplicate drop-null columns, irrelevant transform fields, equal rename names, equal source/sink paths, and wrong nested/container types.

## Kiro Hook

Kiro CLI does not document an editor-level file-save trigger. The workspace agent therefore uses the documented `postToolUse` trigger with matcher `write` to run pytest from `.venv` (with a `python3` fallback) after each file write performed through Kiro. Manual editor saves outside Kiro are not observable by this hook.

## Acceptance Criteria

- The workspace agent configuration passes `kiro-cli agent validate`.
- All Phase 1 tests pass under `python -m pytest`.
- The package imports successfully on Python 3.10+.
- No Phase 2 or later implementation is present.
