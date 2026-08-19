"""Strict append-only local JSONL audit logging."""

from __future__ import annotations

import getpass
import json
import os
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

AuditStatus = Literal["success", "failure"]
_AUDIT_FIELDS = ("spec_name", "user", "timestamp", "status", "rows_processed")
_STATUSES = frozenset({"success", "failure"})
_PRIVATE_FILE_MODE = 0o600
_PROCESS_LOCK = threading.Lock()


def _restrict_file_permissions(path: Path) -> None:
    """Restrict one local audit or lock file to the current user."""
    try:
        os.chmod(path, _PRIVATE_FILE_MODE)
    except OSError as error:
        raise OSError(f"Could not secure local audit file '{path}'") from error


def _non_empty_string(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _utc_timestamp(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("timestamp must be a non-empty UTC timestamp")
    candidate = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as error:
        raise ValueError("timestamp must be a valid UTC timestamp") from error
    if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed):
        raise ValueError("timestamp must be a UTC timestamp")
    return value


def _format_clock_value(value: object) -> str:
    if not isinstance(value, datetime):
        raise ValueError("clock must return a datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("clock must return a timezone-aware datetime")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True, slots=True)
class AuditLog(Mapping[str, object]):
    """One validated, safe audit event."""

    spec_name: str
    user: str
    timestamp: str
    status: AuditStatus
    rows_processed: int

    def __post_init__(self) -> None:
        _non_empty_string(self.spec_name, "spec_name")
        _non_empty_string(self.user, "user")
        _utc_timestamp(self.timestamp)
        if not isinstance(self.status, str) or self.status not in _STATUSES:
            raise ValueError("status must be success or failure")
        if (
            isinstance(self.rows_processed, bool)
            or not isinstance(self.rows_processed, int)
            or self.rows_processed < 0
        ):
            raise ValueError("rows_processed must be a nonnegative integer")

    def __getitem__(self, key: str) -> object:
        if key not in _AUDIT_FIELDS:
            raise KeyError(key)
        return getattr(self, key)

    def __iter__(self) -> Iterator[str]:
        return iter(_AUDIT_FIELDS)

    def __len__(self) -> int:
        return len(_AUDIT_FIELDS)

    def to_dict(self) -> dict[str, object]:
        """Return a JSON-serializable event dictionary."""
        return {field: getattr(self, field) for field in _AUDIT_FIELDS}

    @classmethod
    def from_dict(cls, payload: object) -> AuditLog:
        """Validate and construct an event from a strict dictionary."""
        if not isinstance(payload, dict) or set(payload) != set(_AUDIT_FIELDS):
            raise ValueError("audit entry must contain exactly the required fields")
        return cls(
            spec_name=payload["spec_name"],
            user=payload["user"],
            timestamp=payload["timestamp"],
            status=payload["status"],
            rows_processed=payload["rows_processed"],
        )


@contextmanager
def _file_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with _PROCESS_LOCK, path.open("a+b") as lock_file:
        _restrict_file_permissions(path)
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        lock_file.seek(0)

        if os.name == "nt":
            import msvcrt

            while True:
                try:
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    time.sleep(0.05)
            try:
                yield
            finally:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


class AuditLogger:
    """Append and read validated local audit events without truncating history."""

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        user_resolver: Callable[[], str] | None = None,
    ) -> None:
        self.path = Path(
            "~/.dataweaver/audit.log" if path is None else path
        ).expanduser()
        self._lock_path = Path(f"{self.path}.lock")
        self._clock = (
            (lambda: datetime.now(timezone.utc)) if clock is None else clock
        )
        self._user_resolver = getpass.getuser if user_resolver is None else user_resolver

    def log(
        self,
        spec_name: str,
        status: AuditStatus,
        rows_processed: int,
    ) -> AuditLog:
        """Append one validated event and return it."""
        event = AuditLog(
            spec_name=spec_name,
            user=self._user_resolver(),
            timestamp=_format_clock_value(self._clock()),
            status=status,
            rows_processed=rows_processed,
        )
        encoded = (
            json.dumps(event.to_dict(), ensure_ascii=False, separators=(",", ":"))
            + "\n"
        ).encode("utf-8")

        self.path.parent.mkdir(parents=True, exist_ok=True)
        with _file_lock(self._lock_path):
            with self.path.open("ab") as audit_file:
                _restrict_file_permissions(self.path)
                audit_file.write(encoded)
                audit_file.flush()
                os.fsync(audit_file.fileno())
        return event

    def history(self, limit: int = 10) -> list[AuditLog]:
        """Return at most ``limit`` validated events, newest first."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
        if not self.path.exists():
            return []

        with _file_lock(self._lock_path):
            _restrict_file_permissions(self.path)
            try:
                lines = self.path.read_text(encoding="utf-8").splitlines()
            except UnicodeDecodeError as error:
                raise ValueError("audit log is not valid UTF-8") from error

        events: list[AuditLog] = []
        for line_number, line in reversed(list(enumerate(lines, start=1))):
            try:
                payload = json.loads(line)
                events.append(AuditLog.from_dict(payload))
            except (json.JSONDecodeError, ValueError, TypeError) as error:
                raise ValueError(f"invalid audit entry on line {line_number}") from error
            if len(events) == limit:
                break
        return events
