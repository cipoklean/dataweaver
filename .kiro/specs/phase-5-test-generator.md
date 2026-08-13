# Phase 5: Automated Test Generator

## Goal

Generate deterministic mock CSV fixtures and a standalone pytest module beside each generated ETL script so users can immediately verify pipeline behavior without reading or overwriting their real source and sink files.

## Public API

Create `dataweaver.utils.test_generator` with:

```python
def generate_mock_data(spec: PipelineSpec) -> tuple[pd.DataFrame, pd.DataFrame]: ...
```

The module also provides a deterministic `PipelineTestGenerator` that renders `dataweaver/templates/test_pipeline.py.jinja` and writes the generated pytest file.

## Mock Column Inference

`SourceConfig` contains a CSV path but no column declarations. Source columns are therefore inferred from transform references in execution order:

- `filter` and `math_operation` require `column`.
- `drop_null` requires every entry in `columns`.
- `rename_column` requires its source column and changes the active name for later steps.
- A reference to a column that was already renamed away is rejected as an invalid lineage.
- A rename whose destination is already active is rejected because the generated runtime rejects that collision.
- A pipeline with no referenced columns receives a deterministic synthetic `id` column so its CSV is readable.

Column ordering follows first source-reference order.

## Edge-Case Data

Mock input is deterministic and contains at least six rows. Values are selected from transform requirements:

- Filters receive values that pass and fail their operator where the scalar domain permits it.
- Columns used by math operations contain numeric values.
- Columns named by `drop_null` contain a null edge row.
- Unconstrained columns contain deterministic numeric values.

Incompatible requirements, such as arithmetic and string filtering on the same lineage, fail with a descriptive `ValueError` instead of generating a knowingly broken fixture.

## Expected Data

The expected dataframe is calculated from the input's in-memory CSV serialization and reload, matching the generated runtime's `pd.read_csv` boundary (including pandas null-sentinel and dtype inference behavior), and then applying the same ordered pandas operations:

- filter: `loc[comparison].copy()`
- drop-null: `dropna(subset=...)`
- math: vectorized add or multiply assignment
- rename: collision check followed by `rename`

The final expected index is reset because generated CSV output omits dataframe indices. The function does not mutate the returned input dataframe.

## Generated Pytest Template

`dataweaver/templates/test_pipeline.py.jinja` renders a valid deterministic pytest module containing `test_pipeline_execution`.

Artifacts are expected in one directory:

- generated pipeline: caller-selected output filename
- input fixture: `mock_input.csv`
- expected fixture: `mock_expected.csv`
- generated test: `test_pipeline.py`
- temporary actual output: `mock_output.csv`

All rendered artifact paths are plain relative filenames resolved from the pytest process current working directory. The CLI tells users to run pytest from the artifact directory.

To prevent access to the specification's real source/sink paths, the pytest module starts a Python subprocess that imports the generated script by relative path, overrides its `SOURCE_PATH` and `SINK_PATH` module constants with `mock_input.csv` and `mock_output.csv`, and calls `run_pipeline()`. It then:

1. Requires a zero subprocess exit code.
2. Reads `mock_output.csv` and `mock_expected.csv` with pandas.
3. Calls `pandas.testing.assert_frame_equal`.
4. Deletes `mock_output.csv` after a successful comparison.

This tests the generated script in a separate process while preserving Phase 2 runtime behavior and isolating user data.

## CLI Contract

Extend the command to:

```text
dataweaver build SPEC_FILE [--output PATH] [--dry-run] [--with-tests]
```

Normal `--with-tests` flow:

1. Parse the text specification.
2. Generate the requested ETL script.
3. Generate mock input and expected dataframes.
4. Save `mock_input.csv` and `mock_expected.csv` beside the ETL script.
5. Render `test_pipeline.py` beside the ETL script.
6. Print all generated artifact paths and a command such as `pytest test_pipeline.py`.

`--dry-run` and `--with-tests` are mutually exclusive because a runnable generated test suite requires files on disk. The combination exits non-zero with a clear red error before parsing or writing.

Any mock-data, template, or filesystem failure is handled by the existing CLI error boundary and exits non-zero.

## Packaging

The existing `dataweaver = ["templates/*.jinja"]` package-data rule includes the new root-level Jinja template. `dataweaver/utils/__init__.py` exports the public mock-data function and test generator.

## Documentation

Because the repository has no README, create `README.md` with a concise project introduction, standard build usage, and a **Generating and Running Automated Tests** section. The section documents `--with-tests`, generated files, the requirement to run pytest from the artifact directory, and fixture isolation.

## Test Strategy

Add `tests/test_test_generator.py` covering:

1. A complex spec produces inferred columns and filter/null/math/rename edge behavior with the exact expected dataframe.
2. The rendered pytest module parses with `ast.parse` and uses relative artifact names.
3. A generated pipeline, fixtures, and generated pytest execute end-to-end successfully under pytest and remove the temporary actual output.

Extend CLI tests to cover `--with-tests` artifact creation and the mutually exclusive dry-run combination. Then run the complete Phase 1–5 test suite and an installed-template/package smoke check.