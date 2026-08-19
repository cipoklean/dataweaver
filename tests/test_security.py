"""Focused tests for DataWeaver's package-level security APIs."""

from __future__ import annotations

import hashlib
import json
import multiprocessing
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from dataweaver.security import AuditLog, AuditLogger, DataMasker, PIIDetector


def _append_audit_events(path: Path, worker: int, count: int) -> None:
    logger = AuditLogger(
        path,
        clock=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
        user_resolver=lambda: f"worker-{worker}",
    )
    for index in range(count):
        logger.log(f"spec-{worker}-{index}", "success", index)


def test_detector_finds_all_types_in_separate_and_shared_columns() -> None:
    dataframe = pd.DataFrame(
        {
            "email": ["alice@example.com"],
            "phone": ["+1 (212) 555-0198"],
            "ssn": ["123-45-6789"],
            "card": ["4111 1111 1111 1111"],
            "shared": ["bob@example.org"],
        }
    )
    dataframe.loc[1, "shared"] = "212-555-0100"

    assert PIIDetector().detect(dataframe) == {
        "email": ["email"],
        "phone": ["phone"],
        "ssn": ["ssn"],
        "card": ["credit_card"],
        "shared": ["email", "phone"],
    }


def test_detector_ignores_nulls_and_non_strings_and_bounds_samples() -> None:
    dataframe = pd.DataFrame(
        {
            "within_limit": [None, "alice@example.com", "later@example.com"],
            "beyond_limit": [42, "hidden@example.com", None],
            "not_strings": [None, 123, 4111111111111111],
        }
    )

    detected = PIIDetector(max_samples_per_column=1).detect(dataframe)

    assert detected == {"within_limit": ["email"]}


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "1"])
def test_detector_rejects_invalid_sample_limits(limit: object) -> None:
    with pytest.raises(ValueError, match="positive integer"):
        PIIDetector(limit)  # type: ignore[arg-type]


def test_partial_masking_is_type_aware_and_has_a_safe_fallback() -> None:
    dataframe = pd.DataFrame(
        {
            "value": [
                "alice@example.com",
                "+1 (212) 555-0198",
                "123-45-6789",
                "4111 1111 1111 1111",
                "ordinary text",
            ]
        }
    )

    masked = DataMasker.mask_column(dataframe, "value", "partial")

    assert masked["value"].tolist() == [
        "a***@example.com",
        "***-***-0198",
        "***-**-6789",
        "****-****-****-1111",
        "***",
    ]
    assert "212" not in masked.loc[1, "value"]


def test_full_and_hash_masking_are_deterministic() -> None:
    dataframe = pd.DataFrame({"secret": ["alpha", "alpha", 42]})

    fully_masked = DataMasker.mask_column(dataframe, "secret", "full")
    hashed = DataMasker.mask_column(dataframe, "secret", "hash")

    assert fully_masked["secret"].tolist() == ["***", "***", "***"]
    assert hashed.loc[0, "secret"] == hashlib.sha256(b"alpha").hexdigest()
    assert hashed.loc[0, "secret"] == hashed.loc[1, "secret"]
    assert hashed.loc[2, "secret"] == hashlib.sha256(b"42").hexdigest()
    assert "alpha" not in hashed.loc[0, "secret"]


def test_mask_column_preserves_nulls_and_input_dataframe() -> None:
    dataframe = pd.DataFrame(
        {"secret": pd.Series([None, pd.NA, float("nan"), "alice@example.com"], dtype=object),
         "other": [1, 2, 3, 4]}
    )
    original = dataframe.copy(deep=True)

    masked = DataMasker.mask_column(dataframe, "secret", "partial")

    pd.testing.assert_frame_equal(dataframe, original)
    assert masked is not dataframe
    assert masked["secret"].iloc[0] is None
    assert masked["secret"].iloc[1] is pd.NA
    assert pd.isna(masked["secret"].iloc[2])
    assert masked.loc[3, "secret"] == "a***@example.com"


@pytest.mark.parametrize("strategy", ["", "redact", None, 1])
def test_mask_column_rejects_unsupported_strategies(strategy: object) -> None:
    with pytest.raises(ValueError, match="partial, full, or hash"):
        DataMasker.mask_column(
            pd.DataFrame({"value": ["secret"]}),
            "value",
            strategy,  # type: ignore[arg-type]
        )


def test_audit_appends_safe_records_without_truncation(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "audit.log"
    times = iter(
        [
            datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
            datetime(2025, 1, 1, 13, tzinfo=timezone.utc),
        ]
    )
    logger = AuditLogger(path, clock=lambda: next(times), user_resolver=lambda: "tester")

    first = logger.log("first-spec", "success", 12)
    first_bytes = path.read_bytes()
    second = logger.log("second-spec", "failure", 0)

    assert path.read_bytes().startswith(first_bytes)
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == first.to_dict()
    assert json.loads(lines[1]) == second.to_dict()
    assert set(json.loads(lines[0])) == {
        "spec_name",
        "user",
        "timestamp",
        "status",
        "rows_processed",
    }
    assert first.timestamp == "2025-01-01T12:00:00Z"
    assert first.user == "tester"


def test_audit_history_is_bounded_newest_first_and_missing_is_empty(
    tmp_path: Path,
) -> None:
    path = tmp_path / "audit.log"
    missing = AuditLogger(path, user_resolver=lambda: "tester")
    assert missing.history(3) == []

    logger = AuditLogger(
        path,
        clock=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
        user_resolver=lambda: "tester",
    )
    for index in range(4):
        logger.log(f"spec-{index}", "success", index)

    history = logger.history(2)

    assert [entry.spec_name for entry in history] == ["spec-3", "spec-2"]
    assert all(isinstance(entry, AuditLog) for entry in history)
    assert history[0]["rows_processed"] == 3


@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "1"])
def test_audit_history_rejects_invalid_limits(tmp_path: Path, limit: object) -> None:
    logger = AuditLogger(tmp_path / "audit.log")
    with pytest.raises(ValueError, match="positive integer"):
        logger.history(limit)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"spec_name": ""}, "spec_name"),
        ({"user": " "}, "user"),
        ({"timestamp": "2025-01-01T00:00:00"}, "UTC"),
        ({"status": "pending"}, "status"),
        ({"rows_processed": -1}, "rows_processed"),
        ({"rows_processed": True}, "rows_processed"),
    ],
)
def test_audit_log_strictly_validates_required_fields(
    overrides: dict[str, object],
    message: str,
) -> None:
    payload: dict[str, object] = {
        "spec_name": "spec",
        "user": "tester",
        "timestamp": "2025-01-01T00:00:00Z",
        "status": "success",
        "rows_processed": 0,
    }
    payload.update(overrides)

    with pytest.raises(ValueError, match=message):
        AuditLog.from_dict(payload)


def test_audit_history_rejects_malformed_or_extra_fields(tmp_path: Path) -> None:
    path = tmp_path / "audit.log"
    valid = {
        "spec_name": "spec",
        "user": "tester",
        "timestamp": "2025-01-01T00:00:00Z",
        "status": "success",
        "rows_processed": 1,
    }
    path.write_text(
        json.dumps(valid) + "\n" + json.dumps({**valid, "secret": "not-allowed"}) + "\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="line 2"):
        AuditLogger(path).history(10)


def test_audit_lock_serializes_concurrent_processes(tmp_path: Path) -> None:
    path = tmp_path / "audit.log"
    context = multiprocessing.get_context("spawn")
    processes = [
        context.Process(target=_append_audit_events, args=(path, worker, 5))
        for worker in range(3)
    ]

    for process in processes:
        process.start()
    for process in processes:
        process.join(timeout=60)
        assert process.exitcode == 0

    entries = AuditLogger(path).history(15)
    assert len(entries) == 15
    assert len({entry.spec_name for entry in entries}) == 15



def test_audit_rejects_naive_clock_without_writing(tmp_path: Path) -> None:
    path = tmp_path / "audit.log"
    logger = AuditLogger(
        path,
        clock=lambda: datetime(2025, 1, 1),
        user_resolver=lambda: "tester",
    )

    with pytest.raises(ValueError, match="timezone-aware"):
        logger.log("spec", "success", 0)

    assert not path.exists()



def test_build_service_preserves_falsy_injected_stores_and_audits_once(
    tmp_path: Path,
) -> None:
    """Use injected stores regardless of truthiness and emit one audit event."""
    from dataweaver.build_service import BuildRequest, BuildService

    class FalsyAudit:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str, int]] = []

        def __bool__(self) -> bool:
            return False

        def log(self, spec_name: str, status: str, rows: int) -> None:
            self.calls.append((spec_name, status, rows))

    class FalsyVersions:
        def __init__(self) -> None:
            self.calls: list[tuple[Path, str, PipelineSpec]] = []

        def __bool__(self) -> bool:
            return False

        def record(self, path: Path, text: str, spec: PipelineSpec) -> None:
            self.calls.append((path, text, spec))

    class FixedParser:
        def parse(self, text: str) -> PipelineSpec:
            return PipelineSpec.model_validate(
                {
                    "name": "falsy-stores",
                    "source": {"type": "csv", "path": "input.csv"},
                    "transforms": [],
                    "sink": {"type": "csv", "path": "output.csv"},
                }
            )

    from dataweaver.schemas import PipelineSpec

    audit = FalsyAudit()
    versions = FalsyVersions()
    spec_file = tmp_path / "spec.txt"
    spec_file.write_text("Build it.", encoding="utf-8")
    service = BuildService(
        parser_factory=FixedParser,
        audit_logger=audit,
        version_repository=versions,  # type: ignore[arg-type]
    )

    service.build(BuildRequest(spec_file, output=tmp_path / "pipeline.py"))

    assert audit.calls == [("falsy-stores", "success", 0)]
    assert len(versions.calls) == 1


def test_build_service_attempts_audit_only_once_when_logging_fails(
    tmp_path: Path,
) -> None:
    """Do not retry a failed audit append and risk duplicate events."""
    from dataweaver.build_service import BuildRequest, BuildService

    class FailingAudit:
        def __init__(self) -> None:
            self.calls = 0

        def log(self, spec_name: str, status: str, rows: int) -> None:
            self.calls += 1
            raise OSError("audit unavailable")

    audit = FailingAudit()
    service = BuildService(audit_logger=audit)

    with pytest.raises(RuntimeError, match="additionally, audit logging failed"):
        service.build(
            BuildRequest(
                tmp_path / "unused.txt",
                dry_run=True,
                with_tests=True,
            )
        )

    assert audit.calls == 1



def test_masking_pathological_values_fails_closed_without_crashing() -> None:
    """Use a full mask when an untrusted scalar cannot be represented safely."""

    class Unprintable:
        def __str__(self) -> str:
            raise RuntimeError("secret conversion failed")

    dataframe = pd.DataFrame({"value": [Unprintable()]})

    for strategy in ("partial", "hash"):
        masked = DataMasker.mask_column(dataframe, "value", strategy)
        assert masked.loc[0, "value"] == "***"


def test_audit_log_and_lock_files_are_created_with_private_permissions(
    tmp_path: Path,
) -> None:
    """Protect local audit metadata from other users where the platform supports it."""
    path = tmp_path / "audit.log"
    AuditLogger(path, user_resolver=lambda: "tester").log("spec", "success", 0)

    assert path.is_file()
    assert Path(f"{path}.lock").is_file()
    if os.name != "nt":
        import stat

        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(Path(f"{path}.lock").stat().st_mode) == 0o600
