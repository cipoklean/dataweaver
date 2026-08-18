# Upgrade Phase 2: Multi-Source Pipelines

## Objective
Extend DataWeaver from a single-source linear pipeline into a backward-compatible multi-source pipeline model that can load named file/database inputs and join them into the active dataframe. Existing specifications using `source` must continue to validate and generate identical behavior.

## Requirements
- Add optional `sources: list[SourceConfig]` alongside the existing optional `source` field.
- Require exactly one source mode: either `source` or a non-empty `sources` list.
- Preserve all existing CSV, Excel, JSON, Parquet, and SQLite source options.
- Require unambiguous source identities and reject duplicate logical sources.
- Add `join` transform fields: `source`, `on`, and `how`.
- Support join modes `inner`, `left`, `right`, and `outer` only.
- Resolve `join.source` against a loaded secondary source using its configured path.
- Use the first entry in `sources` as the initial active dataframe; joins may reference other entries.
- Reject joins that reference an undeclared source or the active source.
- Generate readable standalone pandas code using `pandas.merge`.
- Preserve transform order and all existing source-overwrite safeguards.
- Extend parser rules and examples for multiple sources and joins.
- Extend deterministic mock generation so every source receives suitable data and joins exercise matched and unmatched keys.
- Preserve the existing single-source package API, CLI, generated tests, and artifacts.

## Architecture Decisions
- Keep `SourceConfig` as the existing concrete strict model to avoid breaking public imports.
- Model `source` and `sources` as mutually exclusive optional fields with a `PipelineSpec` model validator.
- Treat `sources[0]` as the primary dataframe and load remaining sources into a path-keyed mapping.
- Use normalized configured source paths as join identifiers while preserving the user-facing path string in specs.
- Generate a reusable source-reader helper and load all sources once per execution.
- Render joins as `dataframe.merge(secondary_sources[path], on=..., how=...)` after validating that the join key exists in both frames.
- Keep the generated script standalone; it must not import DataWeaver.
- Extend mock artifact handling with deterministic per-source filenames while retaining `mock_input.<ext>` for legacy single-source specs.

## Test Cases
- Existing single-source specs validate, render, and execute unchanged.
- A two-CSV inner join returns only matching customer IDs.
- Left, right, and outer joins preserve the expected unmatched rows.
- Multi-format joins load each source through its configured reader.
- Empty `sources`, duplicate source identities, both `source` and `sources`, and neither field are rejected.
- Invalid join modes and undeclared join sources are rejected.
- Missing join columns produce actionable runtime errors.
- Parser mocked responses accept valid multi-source joins and reject malformed joins.
- Generated mock data includes matching and non-matching keys and generated pytest passes end to end.
- Source/sink logical-resource collision checks consider every configured source.
