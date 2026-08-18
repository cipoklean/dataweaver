"""Focused tests for immutable local specification versioning."""

from __future__ import annotations

import json
import multiprocessing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from dataweaver.schemas import PipelineSpec
from dataweaver.versioning import VersionRepository


def _record_version(
    root: Path,
    source: Path,
    text: str,
    name: str,
    shared_id: bool,
) -> None:
    """Record one version from a spawned worker process."""
    versions = VersionRepository(
        root,
        clock=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
        id_factory=(lambda: "shared-version") if shared_id else None,
    )
    versions.record(source, text, pipeline_spec(name))


def pipeline_spec(name: str = "versioned") -> PipelineSpec:
    """Return a small validated pipeline specification."""
    return PipelineSpec.model_validate(
        {
            "name": name,
            "source": {"type": "csv", "path": "input.csv"},
            "transforms": [],
            "sink": {"type": "csv", "path": "output.csv"},
        }
    )


def test_record_deduplicates_latest_and_filters_normalized_path(tmp_path: Path) -> None:
    times = iter(
        [
            datetime(2025, 1, 1, tzinfo=timezone.utc),
            datetime(2025, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=1),
        ]
    )
    versions = VersionRepository(tmp_path / "versions", clock=lambda: next(times))
    source = tmp_path / "spec.txt"

    first = versions.record(source, "first text\n", pipeline_spec())
    duplicate = versions.record(source.parent / "." / source.name, "first text\n", pipeline_spec())
    second = versions.record(source, "second text\n", pipeline_spec("changed"))

    assert duplicate == first
    assert first.version_id != second.version_id
    assert [record.version_id for record in versions.history_for_spec(source)] == [
        second.version_id,
        first.version_id,
    ]
    payload = json.loads(next((tmp_path / "versions").glob("*.json")).read_text(encoding="utf-8"))
    assert set(payload) == {"version_id", "timestamp", "source_path", "spec_text", "parsed_spec"}
    assert payload["source_path"] == str(source.resolve())


def test_diff_contains_text_and_canonical_parsed_changes(tmp_path: Path) -> None:
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    first = versions.record(source, "old line\n", pipeline_spec("old"))
    second = versions.record(source, "new line\n", pipeline_spec("new"))

    difference = versions.diff(first.version_id, second.version_id)

    assert "Specification text" in difference
    assert "-old line" in difference
    assert "+new line" in difference
    assert "Parsed structure" in difference
    assert '"name": "old"' in difference
    assert '"name": "new"' in difference


def test_resolve_rejects_unknown_and_malformed_files(tmp_path: Path) -> None:
    versions = VersionRepository(tmp_path / "versions")
    with pytest.raises(ValueError, match="Unknown version"):
        versions.resolve("missing")

    versions.root.mkdir(parents=True)
    malformed = versions.root / "bad.json"
    malformed.write_text('{"version_id": "incomplete"}', encoding="utf-8")
    with pytest.raises(ValueError, match="Malformed version file"):
        versions.history_for_spec(tmp_path / "spec.txt")


def test_rollback_restores_exact_utf8_and_records_new_event(tmp_path: Path) -> None:
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    original = "Café pipeline\r\n"
    first = versions.record(source, original, pipeline_spec())
    versions.record(source, "changed\n", pipeline_spec("changed"))
    source.write_text("currently different", encoding="utf-8")

    rollback = versions.rollback(first.version_id)

    assert source.read_bytes() == original.encode("utf-8")
    assert rollback.version_id.startswith(first.version_id + "-")
    assert len(versions.history_for_spec(source)) == 3



def test_fixed_clock_preserves_creation_order_and_latest_deduplication(
    tmp_path: Path,
) -> None:
    fixed = datetime(2025, 1, 1, tzinfo=timezone.utc)
    versions = VersionRepository(tmp_path / "versions", clock=lambda: fixed)
    source = tmp_path / "spec.txt"

    first = versions.record(source, "a\n", pipeline_spec("a"))
    second = versions.record(source, "b\n", pipeline_spec("b"))
    duplicate = versions.record(source, "b\n", pipeline_spec("b"))

    assert duplicate == second
    assert second.timestamp > first.timestamp
    assert [record.version_id for record in versions.history_for_spec(source)] == [
        second.version_id,
        first.version_id,
    ]


def test_rollback_recovers_prior_text_when_history_write_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    selected = versions.record(source, "restore me\n", pipeline_spec())
    source.write_bytes(b"keep me exactly\r\n")

    def fail_record(*args: object, **kwargs: object) -> None:
        raise OSError("version store unavailable")

    monkeypatch.setattr(versions, "_record_unlocked", fail_record)

    with pytest.raises(RuntimeError, match="prior contents were restored"):
        versions.rollback(selected.version_id)

    assert source.read_bytes() == b"keep me exactly\r\n"



def test_changed_text_or_parsed_structure_each_create_a_version(
    tmp_path: Path,
) -> None:
    """Record independent source-text and parsed-structure changes."""
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"

    first = versions.record(source, "same text\n", pipeline_spec("first"))
    parsed_change = versions.record(source, "same text\n", pipeline_spec("second"))
    text_change = versions.record(source, "different text\n", pipeline_spec("second"))

    assert len({first.version_id, parsed_change.version_id, text_change.version_id}) == 3
    assert [record.version_id for record in versions.history_for_spec(
        source, newest_first=False
    )] == [first.version_id, parsed_change.version_id, text_change.version_id]


def test_resolve_rejects_ambiguous_prefix(tmp_path: Path) -> None:
    """Reject prefixes that identify more than one immutable version."""
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    template = versions.record(source, "text\n", pipeline_spec()).to_dict()
    template["version_id"] = "shared-first"
    first_path = versions.root / "manual-first.json"
    first_path.write_text(json.dumps(template), encoding="utf-8")
    template["version_id"] = "shared-second"
    second_path = versions.root / "manual-second.json"
    second_path.write_text(json.dumps(template), encoding="utf-8")

    with pytest.raises(ValueError, match="Ambiguous version ID"):
        versions.resolve("shared-")



def test_injected_id_factory_is_used_and_collisions_get_suffixes(
    tmp_path: Path,
) -> None:
    """Use deterministic injected IDs while preserving uniqueness."""
    versions = VersionRepository(
        tmp_path / "versions",
        id_factory=lambda: "fixed-version",
    )
    source = tmp_path / "spec.txt"

    first = versions.record(source, "first\n", pipeline_spec("first"))
    second = versions.record(source, "second\n", pipeline_spec("second"))

    assert first.version_id == "fixed-version"
    assert second.version_id == "fixed-version-2"



def test_diff_detects_final_newline_only_change(tmp_path: Path) -> None:
    """Represent an exact final-newline change in the unified text diff."""
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    first = versions.record(source, "same\n", pipeline_spec())
    second = versions.record(source, "same", pipeline_spec())

    difference = versions.diff(first.version_id, second.version_id)

    assert "No newline at end of file" in difference


def test_noncanonical_parsed_json_is_rejected(tmp_path: Path) -> None:
    """Reject valid-looking records that are not canonical PipelineSpec JSON."""
    versions = VersionRepository(tmp_path / "versions")
    source = tmp_path / "spec.txt"
    versions.record(source, "text\n", pipeline_spec())
    path = next(versions.root.glob("*.json"))
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["parsed_spec"]["sources"] = None
    path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ValueError, match="canonical PipelineSpec JSON"):
        versions.history_for_spec(source)



def test_record_serializes_complete_transactions_across_processes(
    tmp_path: Path,
) -> None:
    """Deduplicate equal records and suffix colliding IDs across processes."""
    context = multiprocessing.get_context("spawn")
    root = tmp_path / "versions"
    source = tmp_path / "spec.txt"

    duplicate_processes = [
        context.Process(
            target=_record_version,
            args=(root, source, "same text\n", "same", False),
        )
        for _ in range(4)
    ]
    for process in duplicate_processes:
        process.start()
    for process in duplicate_processes:
        process.join(timeout=60)
        assert process.exitcode == 0

    versions = VersionRepository(root)
    assert len(versions.history_for_spec(source)) == 1

    collision_processes = [
        context.Process(
            target=_record_version,
            args=(root, source, f"text {index}\n", f"name-{index}", True),
        )
        for index in range(4)
    ]
    for process in collision_processes:
        process.start()
    for process in collision_processes:
        process.join(timeout=60)
        assert process.exitcode == 0

    history = versions.history_for_spec(source)
    assert len(history) == 5
    assert len({record.version_id for record in history}) == 5
    assert {record.version_id for record in history if record.version_id.startswith("shared-version")} == {
        "shared-version",
        "shared-version-2",
        "shared-version-3",
        "shared-version-4",
    }
