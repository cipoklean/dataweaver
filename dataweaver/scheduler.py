"""Persistent local cron scheduling for DataWeaver builds."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from dataweaver.local_lock import local_file_lock

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

_FIELDS = {"id", "spec_path", "cron", "created_at", "output_path"}


def _utc_text(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("clock must return a timezone-aware datetime")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def validate_cron(expression: str) -> str:
    """Validate and normalize a standard five-field cron expression."""
    if not isinstance(expression, str) or len(expression.split()) != 5:
        raise ValueError("cron expression must contain exactly five fields")
    normalized = " ".join(expression.split())
    try:
        CronTrigger.from_crontab(normalized)
    except ValueError as error:
        raise ValueError(f"Invalid cron expression '{expression}': {error}") from error
    return normalized


@dataclass(frozen=True, slots=True)
class ScheduleRecord:
    """One validated persisted schedule."""

    id: str
    spec_path: str
    cron: str
    created_at: str
    output_path: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.id, str) or not self.id.strip():
            raise ValueError("schedule id must be a non-empty string")
        if not isinstance(self.spec_path, str) or not Path(self.spec_path).is_absolute():
            raise ValueError("spec_path must be an absolute path")
        validate_cron(self.cron)
        if not isinstance(self.created_at, str):
            raise ValueError("created_at must be a UTC timestamp")
        candidate = self.created_at[:-1] + "+00:00" if self.created_at.endswith("Z") else self.created_at
        try:
            parsed = datetime.fromisoformat(candidate)
        except ValueError as error:
            raise ValueError("created_at must be a valid UTC timestamp") from error
        if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
            raise ValueError("created_at must be a UTC timestamp")
        if self.output_path is not None and (
            not isinstance(self.output_path, str) or not Path(self.output_path).is_absolute()
        ):
            raise ValueError("output_path must be an absolute path when provided")

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serializable record."""
        return {
            "id": self.id,
            "spec_path": self.spec_path,
            "cron": self.cron,
            "created_at": self.created_at,
            "output_path": self.output_path,
        }

    @classmethod
    def from_dict(cls, payload: object) -> ScheduleRecord:
        """Validate and construct a persisted schedule."""
        if not isinstance(payload, dict) or set(payload) != _FIELDS:
            raise ValueError("schedule record must contain exactly the required fields")
        return cls(
            id=payload["id"],
            spec_path=payload["spec_path"],
            cron=payload["cron"],
            created_at=payload["created_at"],
            output_path=payload["output_path"],
        )


class ScheduleStore:
    """Persist schedules in one atomically replaced JSON document."""

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        id_factory: Callable[[], str] | None = None,
    ) -> None:
        self.path = Path(
            "~/.dataweaver/schedules.json" if path is None else path
        ).expanduser().resolve()
        self._lock_path = Path(f"{self.path}.lock")
        self._clock = (
            (lambda: datetime.now(timezone.utc)) if clock is None else clock
        )
        self._id_factory = (
            (lambda: uuid.uuid4().hex[:12]) if id_factory is None else id_factory
        )

    def list(self) -> list[ScheduleRecord]:
        """Return validated schedules in deterministic creation order."""
        return self._list_unlocked()

    def _list_unlocked(self) -> list[ScheduleRecord]:
        """Load schedules without acquiring the mutation lock."""
        if not self.path.exists():
            return []
        try:
            payload = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise ValueError(f"Could not read schedule storage '{self.path}': {error}") from error
        if not isinstance(payload, list):
            raise ValueError(f"Schedule storage '{self.path}' must contain a JSON list")
        try:
            records = [ScheduleRecord.from_dict(item) for item in payload]
        except (ValueError, TypeError) as error:
            raise ValueError(f"Malformed schedule storage '{self.path}': {error}") from error
        if len({record.id for record in records}) != len(records):
            raise ValueError(f"Malformed schedule storage '{self.path}': duplicate schedule IDs")
        return records

    def _write_unlocked(self, records: list[ScheduleRecord]) -> None:
        """Atomically replace schedule storage while the mutation lock is held."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        encoded = (json.dumps([record.to_dict() for record in records], ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
        temporary: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.path.parent, prefix=f".{self.path.name}-", suffix=".tmp", delete=False) as handle:
                temporary = Path(handle.name)
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def add(
        self,
        spec_path: str | Path,
        cron: str,
        output_path: str | Path | None = None,
    ) -> ScheduleRecord:
        """Create and persist a schedule in one process-safe transaction."""
        with local_file_lock(self._lock_path):
            records = self._list_unlocked()
            schedule_id = self._id_factory()
            if not isinstance(schedule_id, str) or not schedule_id.strip():
                raise ValueError("id_factory must return a non-empty string")
            if any(record.id == schedule_id for record in records):
                raise ValueError(f"id_factory returned duplicate schedule ID: {schedule_id}")
            record = ScheduleRecord(
                id=schedule_id,
                spec_path=str(Path(spec_path).expanduser().resolve()),
                cron=validate_cron(cron),
                created_at=_utc_text(self._clock()),
                output_path=None if output_path is None else str(Path(output_path).expanduser().resolve()),
            )
            records.append(record)
            self._write_unlocked(records)
            return record

    def remove(self, schedule_id: str) -> ScheduleRecord:
        """Remove one schedule in one process-safe transaction."""
        with local_file_lock(self._lock_path):
            records = self._list_unlocked()
            selected = next((record for record in records if record.id == schedule_id), None)
            if selected is None:
                raise ValueError(f"Unknown schedule ID: {schedule_id}")
            self._write_unlocked(
                [record for record in records if record.id != schedule_id]
            )
            return selected


# Backward-compatible name used by existing integrations and tests.
ScheduleRepository = ScheduleStore


class ScheduleRunner:
    """Execute persisted schedules through an injected normal build callback."""

    def __init__(
        self,
        repository: ScheduleRepository,
        build_callback: Callable[[Path, Path | None], object],
        *,
        scheduler_factory: Callable[[], object] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.repository = repository
        self._build_callback = build_callback
        self._scheduler_factory = (
            BlockingScheduler if scheduler_factory is None else scheduler_factory
        )
        self._logger = logging.getLogger(__name__) if logger is None else logger

    def execute(self, record: ScheduleRecord) -> None:
        """Run one scheduled build while retaining the schedule on failure."""
        try:
            self._build_callback(
                Path(record.spec_path),
                None if record.output_path is None else Path(record.output_path),
            )
        except Exception:
            self._logger.exception("Scheduled DataWeaver build failed for %s", record.id)
        else:
            self._logger.info("Scheduled DataWeaver build succeeded for %s", record.id)

    def run(self) -> None:
        """Register all persisted jobs and start the blocking local scheduler."""
        scheduler = self._scheduler_factory()
        records = self.repository.list()
        for record in records:
            scheduler.add_job(
                self.execute,
                trigger=CronTrigger.from_crontab(record.cron),
                args=[record],
                id=record.id,
                replace_existing=True,
            )
        scheduler.start()
