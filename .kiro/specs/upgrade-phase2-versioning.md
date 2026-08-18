# Upgrade Phase 2: Pipeline Versioning and Preview

## Objective
Provide local, auditable version history for plain-English specs and a no-write preview mode that generates and executes a pipeline against deterministic mock data before users save artifacts.

## Requirements
### Versioning
- Create `dataweaver/versioning.py`.
- Store versions under `.dataweaver/versions/` by default.
- Each version stores a version ID, UTC timestamp, source spec path, original spec text, and parsed `PipelineSpec` JSON.
- Record a version after successful parsing during normal builds without duplicating an unchanged latest version.
- Add `dataweaver history SPEC`.
- Add `dataweaver diff V1 V2`.
- Add `dataweaver rollback V1`.
- Display deterministic unified differences for spec text and parsed structures.
- Restore the original spec text atomically during rollback and preserve the rollback as a new history event.
- Reject unknown/ambiguous version IDs and malformed version files.

### Preview
- Add `--preview` to `dataweaver build`.
- Generate code, create deterministic mock inputs, execute the generated pipeline, and show the first five input/output rows in Rich tables.
- Do not leave pipeline, fixture, test, output, or version-history files behind.
- Do not combine preview with output-writing modes that conflict with it.
- Report execution failures clearly.

## Architecture Decisions
- Use one JSON file per immutable version, with filename `<timestamp>-<id>.json`.
- Generate IDs from a content digest plus collision-safe suffix; do not rely only on timestamps.
- Keep storage paths injectable for tests and dashboard reuse.
- Use canonical `model_dump(mode="json", exclude_none=True)` for stored parsed specs.
- Implement diff with Python `difflib.unified_diff` over normalized text/pretty JSON.
- Implement rollback with an atomic temporary-file replacement.
- Implement preview in a temporary directory and reuse existing `generate_mock_data`, format-aware fixture writers, generated pipeline code, and sink readers.
- Render DataFrames through reusable Rich table helpers without mutating data.

## Test Cases
- First successful build records all required version fields.
- An unchanged build does not create a duplicate version.
- Changed text or parsed structure creates a new version.
- History filters by normalized spec path and sorts newest/oldest deterministically.
- Diff reports changed plain text and parsed JSON.
- Unknown and ambiguous IDs fail safely.
- Rollback restores exact UTF-8 text and creates an auditable new entry.
- Malformed version files are rejected with clear errors.
- Preview displays at most five input and output rows.
- Preview executes transformations correctly for legacy and multi-source specs.
- Preview leaves no generated files or version records in the workspace.
- Preview failure exits non-zero and does not save artifacts.
