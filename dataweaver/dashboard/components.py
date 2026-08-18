"""Pure, reusable helpers for the local DataWeaver dashboard."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal

import pandas as pd

from dataweaver.schemas import PipelineSpec

_DEFAULT_OUTPUT_LIMIT = 4_000
_DEFAULT_LINE_LIMIT = 80
_SECRET_ASSIGNMENT = re.compile(
    r"(?im)\b(api[_ -]?key|access[_ -]?token|auth(?:orization)?|password|secret)"
    r"(\s*[:=]\s*)[^\r\n]*"
)
_BEARER_TOKEN = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+")
_ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


@dataclass(frozen=True, slots=True)
class VerificationResult:
    """Bounded, semantically valid outcome from one verification run."""

    status: Literal["success", "failure", "timeout", "error"]
    returncode: int | None
    stdout: str
    stderr: str
    rows_processed: int = 0
    summary: str = ""

    def __post_init__(self) -> None:
        """Reject invalid field types and contradictory status combinations."""
        if self.status not in {"success", "failure", "timeout", "error"}:
            raise ValueError("status must be success, failure, timeout, or error")
        if self.returncode is not None and (
            isinstance(self.returncode, bool) or not isinstance(self.returncode, int)
        ):
            raise ValueError("returncode must be an integer or None")
        for name in ("stdout", "stderr", "summary"):
            if not isinstance(getattr(self, name), str):
                raise TypeError(f"{name} must be a string")
        if (
            isinstance(self.rows_processed, bool)
            or not isinstance(self.rows_processed, int)
            or self.rows_processed < 0
        ):
            raise ValueError("rows_processed must be a nonnegative integer")
        if self.status == "success" and self.returncode != 0:
            raise ValueError("successful verification requires returncode 0")
        if self.status == "failure" and (
            self.returncode is None or self.returncode == 0
        ):
            raise ValueError("failed verification requires a nonzero returncode")
        if self.status in {"timeout", "error"} and self.returncode is not None:
            raise ValueError("timeout and error verification require returncode None")
        if self.status != "success" and self.rows_processed != 0:
            raise ValueError("non-successful verification cannot process rows")

    @property
    def succeeded(self) -> bool:
        """Return whether generated pytest verification completed successfully."""
        return self.status == "success"


def load_package_css() -> str:
    """Load the dashboard stylesheet from installed package resources."""
    return (
        resources.files("dataweaver.dashboard")
        .joinpath("styles.css")
        .read_text(encoding="utf-8")
    )


def sanitize_text(
    value: object,
    *,
    max_chars: int = _DEFAULT_OUTPUT_LIMIT,
    max_lines: int = _DEFAULT_LINE_LIMIT,
) -> str:
    """Redact common secrets and return bounded, printable diagnostic text."""
    if isinstance(max_chars, bool) or not isinstance(max_chars, int) or max_chars <= 0:
        raise ValueError("max_chars must be a positive integer")
    if isinstance(max_lines, bool) or not isinstance(max_lines, int) or max_lines <= 0:
        raise ValueError("max_lines must be a positive integer")

    text = _ANSI_ESCAPE.sub("", str(value or ""))
    text = _BEARER_TOKEN.sub("Bearer [REDACTED]", text)
    text = _SECRET_ASSIGNMENT.sub(r"\1\2[REDACTED]", text)
    for name, secret in os.environ.items():
        if (
            secret
            and any(marker in name.casefold() for marker in ("key", "token", "secret", "password"))
        ):
            text = text.replace(secret, "[REDACTED]")
    text = "".join(character if character in "\n\t" or character.isprintable() else "?" for character in text)
    lines = text.splitlines()
    truncated = len(lines) > max_lines
    bounded = "\n".join(lines[:max_lines])
    if len(bounded) > max_chars:
        bounded = bounded[:max_chars]
        truncated = True
    if truncated:
        suffix = "\n... [truncated]"
        bounded = bounded[: max(0, max_chars - len(suffix))] + suffix
    return bounded


def bounded_dataframe(
    dataframe: pd.DataFrame,
    *,
    max_rows: int = 10,
    max_columns: int = 20,
) -> pd.DataFrame:
    """Return a detached row- and column-bounded DataFrame for safe display."""
    _positive_integer(max_rows, "max_rows")
    _positive_integer(max_columns, "max_columns")
    return dataframe.iloc[:max_rows, :max_columns].copy(deep=True)


def bounded_version_history(
    records: Iterable[Any],
    *,
    limit: int = 10,
) -> pd.DataFrame:
    """Format bounded public version metadata without specification contents."""
    _positive_integer(limit, "limit")
    rows = [
        {
            "version_id": str(record.version_id),
            "timestamp": str(record.timestamp),
            "source_path": str(record.source_path),
        }
        for record in list(records)[:limit]
    ]
    return pd.DataFrame(rows, columns=["version_id", "timestamp", "source_path"])


def bounded_audit_history(
    entries: Iterable[Any],
    *,
    limit: int = 10,
) -> pd.DataFrame:
    """Format bounded audit entries using only the five approved audit fields."""
    _positive_integer(limit, "limit")
    fields = ["spec_name", "user", "timestamp", "status", "rows_processed"]
    rows = [
        {field: _record_value(entry, field) for field in fields}
        for entry in list(entries)[:limit]
    ]
    return pd.DataFrame(rows, columns=fields)


def escape_dot_label(value: object) -> str:
    """Escape untrusted text for a quoted Graphviz DOT label."""
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\r\n", "\\n")
        .replace("\r", "\\n")
        .replace("\n", "\\n")
    )


def pipeline_graph_dot(spec: PipelineSpec) -> str:
    """Build deterministic DOT for primary flow and normalized secondary joins."""
    if not isinstance(spec, PipelineSpec):
        raise TypeError("spec must be a validated PipelineSpec instance")

    sources = spec.configured_sources()
    lines = [
        "digraph dataweaver {",
        '  rankdir="LR";',
        '  graph [bgcolor="transparent"];',
        '  node [shape="box", style="rounded"];',
    ]
    for index, source in enumerate(sources):
        role = "Primary source" if index == 0 else f"Source {index + 1}"
        label = escape_dot_label(f"{role}\n{source.type}\n{source.path}")
        lines.append(f'  source_{index} [label="{label}"];')
    for index, step in enumerate(spec.transforms):
        label = escape_dot_label(_transform_label(index + 1, step))
        lines.append(f'  transform_{index} [label="{label}"];')
    sink_label = escape_dot_label(f"Sink\n{spec.sink.type}\n{spec.sink.path}")
    lines.append(f'  sink_0 [label="{sink_label}"];')

    previous = "source_0"
    for index in range(len(spec.transforms)):
        current = f"transform_{index}"
        lines.append(f"  {previous} -> {current};")
        previous = current
    lines.append(f"  {previous} -> sink_0;")

    for source_index, source in enumerate(sources[1:], start=1):
        identity = source.physical_path_identity()
        for transform_index, step in enumerate(spec.transforms):
            if (
                step.type == "join"
                and step.source is not None
                and _path_identity(step.source) == identity
            ):
                lines.append(f"  source_{source_index} -> transform_{transform_index};")
    lines.append("}")
    return "\n".join(lines) + "\n"


def run_generated_verification(
    spec: PipelineSpec,
    *,
    timeout: float = 30.0,
    runner: Callable[..., Any] = subprocess.run,
    temporary_directory_factory: Callable[..., Any] = TemporaryDirectory,
) -> VerificationResult:
    """Run all verification setup and pytest work inside one timed child process."""
    if not isinstance(spec, PipelineSpec):
        raise TypeError("spec must be a validated PipelineSpec instance")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
        raise ValueError("timeout must be a positive number")

    if runner is subprocess.run:
        from dataweaver._subprocess import _run_killable_subprocess

        selected_runner = _run_killable_subprocess
    else:
        selected_runner = runner

    try:
        with temporary_directory_factory(prefix="dataweaver-dashboard-") as directory_text:
            directory = Path(directory_text)
            spec_path = directory / "verification-spec.json"
            result_path = directory / "verification-result.json"
            spec_path.write_text(
                spec.model_dump_json(exclude_none=True), encoding="utf-8"
            )
            verification_environment = os.environ.copy()
            verification_environment["DATAWEAVER_GENERATED_TEST_TIMEOUT"] = (
                f"{float(timeout) * 0.8:.6g}"
            )
            command = [
                sys.executable,
                "-m",
                "dataweaver.dashboard.verification_worker",
                spec_path.name,
                result_path.name,
            ]
            completed = selected_runner(
                command,
                cwd=directory,
                capture_output=True,
                text=True,
                check=False,
                timeout=float(timeout),
                env=verification_environment,
            )
            if completed.returncode != 0 or not result_path.is_file():
                return VerificationResult(
                    status="error",
                    returncode=None,
                    stdout="",
                    stderr="",
                    summary="Verification worker failed.",
                )
            return _load_worker_result(result_path)
    except subprocess.TimeoutExpired:
        return VerificationResult(
            status="timeout",
            returncode=None,
            stdout="",
            stderr="",
            summary="Verification exceeded its execution deadline.",
        )
    except Exception:
        return VerificationResult(
            status="error",
            returncode=None,
            stdout="",
            stderr="",
            summary="Verification could not run.",
        )


def _load_worker_result(path: Path) -> VerificationResult:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("verification worker result must be an object")
    expected_fields = {
        "status",
        "returncode",
        "pytest_counts",
        "rows_processed",
    }
    if set(payload) != expected_fields:
        raise ValueError("verification worker returned invalid fields")

    status = payload["status"]
    if status not in {"success", "failure", "error"}:
        raise ValueError("verification worker returned an invalid status")
    returncode = payload["returncode"]
    if returncode is not None and (
        isinstance(returncode, bool) or not isinstance(returncode, int)
    ):
        raise ValueError("verification worker returned an invalid status code")
    rows_processed = payload["rows_processed"]
    if (
        isinstance(rows_processed, bool)
        or not isinstance(rows_processed, int)
        or rows_processed < 0
    ):
        raise ValueError("verification worker returned an invalid row count")
    counts = _validate_pytest_counts(payload["pytest_counts"])

    if status == "success":
        if returncode != 0:
            raise ValueError("successful worker result requires returncode 0")
        if counts.get("passed", 0) <= 0:
            raise ValueError("successful worker result requires a passed test")
        if any(counts.get(label, 0) for label in ("failed", "error", "errors")):
            raise ValueError("successful worker result cannot contain test failures")
    elif status == "failure":
        if returncode is None or returncode == 0:
            raise ValueError("failed worker result requires a nonzero returncode")
        if rows_processed != 0:
            raise ValueError("failed worker result cannot process rows")
    else:
        if returncode is not None or counts or rows_processed != 0:
            raise ValueError("error worker result contains contradictory fields")

    summary = _format_pytest_counts(counts)
    if not summary:
        summary = {
            "success": "Generated tests passed.",
            "failure": "Generated tests failed.",
            "error": "Verification setup failed.",
        }[status]
    return VerificationResult(
        status=status,
        returncode=returncode,
        stdout="",
        stderr="",
        rows_processed=rows_processed,
        summary=summary,
    )


def _allowlisted_pytest_counts(stdout: str, stderr: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for count, label in re.findall(
        r"\b(\d+) (passed|failed|errors?|skipped|warnings?|xfailed|xpassed|deselected)\b",
        f"{stdout}\n{stderr}",
    ):
        counts[label] = int(count)
    return counts


def _validate_pytest_counts(value: object) -> dict[str, int]:
    allowed = {
        "passed",
        "failed",
        "error",
        "errors",
        "skipped",
        "warning",
        "warnings",
        "xfailed",
        "xpassed",
        "deselected",
    }
    if not isinstance(value, dict):
        raise ValueError("verification worker returned invalid pytest counts")
    counts: dict[str, int] = {}
    for label, count in value.items():
        if (
            label not in allowed
            or isinstance(count, bool)
            or not isinstance(count, int)
            or count < 0
        ):
            raise ValueError("verification worker returned invalid pytest counts")
        counts[label] = count
    return counts


def _format_pytest_counts(counts: dict[str, int]) -> str:
    order = (
        "passed",
        "failed",
        "error",
        "errors",
        "skipped",
        "warning",
        "warnings",
        "xfailed",
        "xpassed",
        "deselected",
    )
    return ", ".join(f"{counts[label]} {label}" for label in order if label in counts)


def _positive_integer(value: object, name: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")


def _record_value(record: Any, field: str) -> object:
    if isinstance(record, dict):
        return record[field]
    return getattr(record, field)


def _path_identity(path: str) -> str:
    return os.path.normcase(os.path.realpath(os.path.abspath(path)))


def _transform_label(index: int, step: Any) -> str:
    if step.type == "join":
        return f"{index}. join ({step.how})"
    if step.type == "plugin":
        return f"{index}. plugin: {step.name}"
    if step.type == "mask_pii":
        return f"{index}. mask PII ({step.strategy})"
    if step.type == "quality_check":
        return f"{index}. quality check ({step.check})"
    return f"{index}. {step.type.replace('_', ' ')}"


def _decode_timeout_output(value: str | bytes | None) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value or ""


__all__ = [
    "VerificationResult",
    "bounded_audit_history",
    "bounded_dataframe",
    "bounded_version_history",
    "escape_dot_label",
    "load_package_css",
    "pipeline_graph_dot",
    "run_generated_verification",
    "sanitize_text",
]
