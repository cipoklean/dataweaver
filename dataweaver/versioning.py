"""Immutable local version history for DataWeaver specifications."""

from __future__ import annotations

import difflib
import hashlib
import json
import os
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dataweaver.local_lock import local_file_lock
from dataweaver.schemas import PipelineSpec

_FIELDS = {"version_id", "timestamp", "source_path", "spec_text", "parsed_spec"}


def _utc_text(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("clock must return a timezone-aware datetime")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not value:
        raise ValueError("timestamp must be a non-empty UTC timestamp")
    candidate = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as error:
        raise ValueError("timestamp must be a valid UTC timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise ValueError("timestamp must be a UTC timestamp")
    return parsed


def _validate_timestamp(value: object) -> str:
    _parse_timestamp(value)
    assert isinstance(value, str)
    return value


def _atomic_replace(path: Path, content: bytes) -> None:
    """Atomically replace one file with durable bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent,
            prefix=f".{path.name}-",
            suffix=".tmp",
            delete=False,
        ) as handle:
            temporary = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _normalized_path(path: str | Path) -> str:
    return os.path.normcase(str(Path(path).expanduser().resolve()))


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _text_diff_lines(value: str) -> list[str]:
    """Split text for diffs while retaining final-newline information."""
    lines = value.splitlines()
    if value and not value.endswith(("\n", "\r")):
        lines.append("\\ No newline at end of file")
    return lines


@dataclass(frozen=True, slots=True)
class VersionRecord:
    """One validated immutable specification version."""

    version_id: str
    timestamp: str
    source_path: str
    spec_text: str
    parsed_spec: dict[str, Any]

    def __post_init__(self) -> None:
        if not isinstance(self.version_id, str) or not self.version_id.strip():
            raise ValueError("version_id must be a non-empty string")
        _validate_timestamp(self.timestamp)
        if not isinstance(self.source_path, str) or not Path(self.source_path).is_absolute():
            raise ValueError("source_path must be an absolute path")
        if not isinstance(self.spec_text, str):
            raise ValueError("spec_text must be a string")
        if not isinstance(self.parsed_spec, dict):
            raise ValueError("parsed_spec must be an object")
        validated = PipelineSpec.model_validate(self.parsed_spec)
        canonical = validated.model_dump(mode="json", exclude_none=True)
        if self.parsed_spec != canonical:
            raise ValueError("parsed_spec must be canonical PipelineSpec JSON")

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serializable record."""
        return {
            "version_id": self.version_id,
            "timestamp": self.timestamp,
            "source_path": self.source_path,
            "spec_text": self.spec_text,
            "parsed_spec": self.parsed_spec,
        }

    @classmethod
    def from_dict(cls, payload: object) -> VersionRecord:
        """Validate and construct a record from stored JSON."""
        if not isinstance(payload, dict) or set(payload) != _FIELDS:
            raise ValueError("version record must contain exactly the required fields")
        return cls(
            version_id=payload["version_id"],
            timestamp=payload["timestamp"],
            source_path=payload["source_path"],
            spec_text=payload["spec_text"],
            parsed_spec=payload["parsed_spec"],
        )


class VersionRepository:
    """Store and query immutable specification versions."""

    def __init__(
        self,
        root: str | Path = ".dataweaver/versions",
        *,
        clock: Callable[[], datetime] | None = None,
        id_factory: Callable[[], str] | None = None,
    ) -> None:
        self.root = Path(root).expanduser().resolve()
        self._lock_path = self.root.with_name(f"{self.root.name}.lock")
        self._clock = (
            (lambda: datetime.now(timezone.utc)) if clock is None else clock
        )
        self._id_factory = id_factory

    def _load(self) -> list[tuple[Path, VersionRecord]]:
        if not self.root.exists():
            return []
        if not self.root.is_dir():
            raise ValueError(f"version storage is not a directory: {self.root}")
        loaded: list[tuple[Path, VersionRecord]] = []
        for path in sorted(self.root.glob("*.json")):
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
                loaded.append((path, VersionRecord.from_dict(payload)))
            except (OSError, UnicodeError, json.JSONDecodeError, ValueError, TypeError) as error:
                raise ValueError(f"Malformed version file '{path}': {error}") from error
        return loaded

    def record(
        self,
        source_path: str | Path,
        spec_text: str,
        spec: PipelineSpec,
        *,
        force: bool = False,
    ) -> VersionRecord:
        """Record a parsed specification in one process-safe transaction."""
        with local_file_lock(self._lock_path):
            return self._record_unlocked(source_path, spec_text, spec, force=force)

    def _record_unlocked(
        self,
        source_path: str | Path,
        spec_text: str,
        spec: PipelineSpec,
        *,
        force: bool = False,
    ) -> VersionRecord:
        """Record a version while the repository mutation lock is held."""
        if not isinstance(spec_text, str):
            raise TypeError("spec_text must be a string")
        if not isinstance(spec, PipelineSpec):
            raise TypeError("spec must be a validated PipelineSpec instance")
        resolved_source = str(Path(source_path).expanduser().resolve())
        parsed = spec.model_dump(mode="json", exclude_none=True)
        loaded = self._load()
        history = [
            record
            for _, record in loaded
            if _normalized_path(record.source_path) == _normalized_path(resolved_source)
        ]
        history.sort(
            key=lambda item: (_parse_timestamp(item.timestamp), item.version_id),
            reverse=True,
        )
        if (
            not force
            and history
            and history[0].spec_text == spec_text
            and history[0].parsed_spec == parsed
        ):
            return history[0]

        digest_input = spec_text.encode("utf-8") + b"\0" + _canonical_json(parsed).encode("utf-8")
        if self._id_factory is None:
            base_id = hashlib.sha256(digest_input).hexdigest()[:12]
        else:
            base_id = self._id_factory()
            if not isinstance(base_id, str) or not base_id.strip():
                raise ValueError("id_factory must return a non-empty string")
        existing_ids = {record.version_id for _, record in loaded}
        version_id = base_id
        suffix = 2
        while version_id in existing_ids:
            version_id = f"{base_id}-{suffix}"
            suffix += 1

        clock_timestamp = _parse_timestamp(_utc_text(self._clock()))
        if loaded:
            latest_timestamp = max(
                _parse_timestamp(existing.timestamp) for _, existing in loaded
            )
            if clock_timestamp <= latest_timestamp:
                clock_timestamp = latest_timestamp + datetime.resolution
        timestamp = _utc_text(clock_timestamp)
        record = VersionRecord(version_id, timestamp, resolved_source, spec_text, parsed)
        filename_timestamp = timestamp.replace("-", "").replace(":", "").replace("+", "_")
        destination = self.root / f"{filename_timestamp}-{version_id}.json"
        encoded = (json.dumps(record.to_dict(), ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
        _atomic_replace(destination, encoded)
        return record

    def history_for_spec(
        self,
        source_path: str | Path,
        *,
        newest_first: bool = True,
    ) -> list[VersionRecord]:
        """Return versions for one normalized source path in deterministic order."""
        normalized = _normalized_path(source_path)
        records = [record for _, record in self._load() if _normalized_path(record.source_path) == normalized]
        records.sort(
            key=lambda item: (_parse_timestamp(item.timestamp), item.version_id),
            reverse=newest_first,
        )
        return records

    def resolve(self, version_id: str) -> VersionRecord:
        """Resolve an exact or unique version ID prefix."""
        if not isinstance(version_id, str) or not version_id.strip():
            raise ValueError("version ID must be a non-empty string")
        records = [record for _, record in self._load()]
        exact = [record for record in records if record.version_id == version_id]
        matches = exact or [record for record in records if record.version_id.startswith(version_id)]
        if not matches:
            raise ValueError(f"Unknown version ID: {version_id}")
        if len(matches) > 1:
            raise ValueError(f"Ambiguous version ID: {version_id}")
        return matches[0]

    def diff(self, first_id: str, second_id: str) -> str:
        """Return deterministic unified differences for text and parsed structure."""
        first = self.resolve(first_id)
        second = self.resolve(second_id)
        text_diff = difflib.unified_diff(
            _text_diff_lines(first.spec_text),
            _text_diff_lines(second.spec_text),
            fromfile=f"{first.version_id}/spec.txt",
            tofile=f"{second.version_id}/spec.txt",
            lineterm="",
        )
        first_json = json.dumps(first.parsed_spec, ensure_ascii=False, sort_keys=True, indent=2).splitlines()
        second_json = json.dumps(second.parsed_spec, ensure_ascii=False, sort_keys=True, indent=2).splitlines()
        json_diff = difflib.unified_diff(
            first_json,
            second_json,
            fromfile=f"{first.version_id}/parsed.json",
            tofile=f"{second.version_id}/parsed.json",
            lineterm="",
        )
        sections = ["Specification text", *text_diff, "", "Parsed structure", *json_diff]
        return "\n".join(sections).rstrip() + "\n"

    def rollback(self, version_id: str) -> VersionRecord:
        """Atomically restore and record a version in one process-safe transaction."""
        with local_file_lock(self._lock_path):
            return self._rollback_unlocked(version_id)

    def _rollback_unlocked(self, version_id: str) -> VersionRecord:
        """Restore and record a version while the repository lock is held."""
        selected = self.resolve(version_id)
        destination = Path(selected.source_path)
        existed = destination.exists()
        previous = destination.read_bytes() if existed else None
        _atomic_replace(destination, selected.spec_text.encode("utf-8"))
        try:
            spec = PipelineSpec.model_validate(selected.parsed_spec)
            return self._record_unlocked(
                destination, selected.spec_text, spec, force=True
            )
        except Exception as error:
            try:
                if previous is None:
                    destination.unlink(missing_ok=True)
                else:
                    _atomic_replace(destination, previous)
            except Exception as recovery_error:
                raise RuntimeError(
                    f"Could not record rollback history for '{destination}', and "
                    f"could not recover its prior contents: {recovery_error}"
                ) from error
            raise RuntimeError(
                f"Could not record rollback history for '{destination}'; "
                "its prior contents were restored"
            ) from error


# Concise store name for service integrations.
VersionStore = VersionRepository
