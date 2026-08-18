"""Focused tests for persistent local DataWeaver scheduling."""

from __future__ import annotations

import json
import logging
import multiprocessing
from datetime import datetime, timezone
from pathlib import Path

import pytest
from typer.testing import CliRunner

from dataweaver import cli
from dataweaver.scheduler import ScheduleRepository, ScheduleRunner, validate_cron


def _add_schedule(path: Path, worker: int, start: object) -> None:
    """Add one uniquely identified schedule from a spawned process."""
    start.wait()
    ScheduleRepository(
        path,
        clock=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
        id_factory=lambda: f"worker-{worker}",
    ).add(f"pipeline-{worker}.txt", "0 0 * * *")


def _remove_schedule(path: Path, schedule_id: str, start: object) -> None:
    """Remove one schedule from a spawned process."""
    start.wait()
    ScheduleRepository(path).remove(schedule_id)


def repository(path: Path) -> ScheduleRepository:
    """Return a deterministic schedule repository for tests."""
    ids = iter(["z-schedule", "a-schedule"])
    return ScheduleRepository(
        path,
        clock=lambda: datetime(2025, 1, 2, 3, 4, tzinfo=timezone.utc),
        id_factory=lambda: next(ids),
    )


def test_repository_add_list_remove_and_safe_persistence(tmp_path: Path) -> None:
    store = tmp_path / "nested" / "schedules.json"
    schedules = repository(store)

    first = schedules.add("pipeline.txt", "0 6 * * 1-5", "generated.py")
    second = schedules.add("other.txt", "*/15 * * * *")

    assert [record.id for record in schedules.list()] == ["z-schedule", "a-schedule"]
    assert Path(first.spec_path).is_absolute()
    assert Path(first.output_path or "").is_absolute()
    assert second.output_path is None
    payload = json.loads(store.read_text(encoding="utf-8"))
    assert set(payload[0]) == {"id", "spec_path", "cron", "created_at", "output_path"}
    assert "api_key" not in store.read_text(encoding="utf-8").casefold()
    assert schedules.remove(first.id) == first
    assert [record.id for record in schedules.list()] == [second.id]
    with pytest.raises(ValueError, match="Unknown schedule ID"):
        schedules.remove("missing")


@pytest.mark.parametrize("expression", ["* * * *", "61 * * * *", "nonsense * * * *"])
def test_invalid_cron_is_actionable(expression: str) -> None:
    with pytest.raises(ValueError, match="cron"):
        validate_cron(expression)


def test_missing_store_is_empty_and_corrupt_store_is_not_rewritten(tmp_path: Path) -> None:
    store = tmp_path / "schedules.json"
    schedules = repository(store)
    assert schedules.list() == []
    store.write_text("not-json", encoding="utf-8")
    original = store.read_bytes()

    with pytest.raises(ValueError, match="schedule storage"):
        schedules.add("pipeline.txt", "0 0 * * *")

    assert store.read_bytes() == original


def test_runner_registers_jobs_and_retains_failures(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    schedules = repository(tmp_path / "schedules.json")
    record = schedules.add("pipeline.txt", "0 0 * * *")
    calls: list[tuple[Path, Path | None]] = []

    class FakeScheduler:
        def __init__(self) -> None:
            self.jobs: list[dict[str, object]] = []
            self.started = False

        def add_job(self, function: object, **kwargs: object) -> None:
            self.jobs.append({"function": function, **kwargs})

        def start(self) -> None:
            self.started = True

    fake = FakeScheduler()
    runner = ScheduleRunner(
        schedules,
        lambda spec, output: calls.append((spec, output)),
        scheduler_factory=lambda: fake,
    )
    runner.run()
    assert fake.started
    assert fake.jobs[0]["id"] == record.id
    runner.execute(record)
    assert calls == [(Path(record.spec_path), None)]

    failing = ScheduleRunner(
        schedules,
        lambda spec, output: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    with caplog.at_level(logging.ERROR):
        failing.execute(record)
    assert "failed" in caplog.text.casefold()
    assert schedules.list() == [record]


def test_cli_supports_exact_hybrid_schedule_forms(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    schedules = repository(tmp_path / "schedules.json")
    monkeypatch.setattr(cli, "_schedule_repository", lambda: schedules)
    runner = CliRunner()
    spec_file = tmp_path / "pipeline.txt"

    created = runner.invoke(
        cli.app,
        ["schedule", str(spec_file), "--cron", "0 6 * * 1-5"],
    )
    assert created.exit_code == 0, created.output
    assert "z-schedule" in created.output

    listed = runner.invoke(cli.app, ["schedule", "list"])
    assert listed.exit_code == 0, listed.output
    assert "z-schedule" in listed.output
    assert schedules.list()[0].spec_path == str(spec_file.resolve())

    removed = runner.invoke(cli.app, ["schedule", "remove", "z-schedule"])
    assert removed.exit_code == 0, removed.output
    assert schedules.list() == []



def test_repository_rejects_malformed_records_and_duplicate_ids(
    tmp_path: Path,
) -> None:
    """Reject invalid persisted records without changing their bytes."""
    store = tmp_path / "schedules.json"
    schedules = repository(store)
    malformed_payloads = [
        [{"id": "missing-fields"}],
        [
            {
                "id": "duplicate",
                "spec_path": str((tmp_path / "one.txt").resolve()),
                "cron": "0 0 * * *",
                "created_at": "2025-01-02T03:04:00Z",
                "output_path": None,
            },
            {
                "id": "duplicate",
                "spec_path": str((tmp_path / "two.txt").resolve()),
                "cron": "0 1 * * *",
                "created_at": "2025-01-02T03:04:00Z",
                "output_path": None,
            },
        ],
    ]

    for payload in malformed_payloads:
        store.write_text(json.dumps(payload), encoding="utf-8")
        original = store.read_bytes()
        with pytest.raises(ValueError, match="Malformed schedule storage"):
            schedules.list()
        assert store.read_bytes() == original


def test_repository_rejects_duplicate_injected_id_without_rewriting(
    tmp_path: Path,
) -> None:
    """Keep existing schedules intact when an injected ID collides."""
    store = tmp_path / "schedules.json"
    schedules = ScheduleRepository(
        store,
        clock=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
        id_factory=lambda: "same-id",
    )
    schedules.add("first.txt", "0 0 * * *")
    original = store.read_bytes()

    with pytest.raises(ValueError, match="duplicate schedule ID"):
        schedules.add("second.txt", "0 1 * * *")

    assert store.read_bytes() == original


def test_cli_schedule_run_uses_injected_repository(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wire the exact schedule run form to the shared runner."""
    schedules = repository(tmp_path / "schedules.json")
    observed: list[tuple[ScheduleRepository, object]] = []

    class FakeRunner:
        def __init__(self, repo: ScheduleRepository, callback: object) -> None:
            observed.append((repo, callback))

        def run(self) -> None:
            observed.append((schedules, "run"))

    monkeypatch.setattr(cli, "_schedule_repository", lambda: schedules)
    monkeypatch.setattr(cli, "ScheduleRunner", FakeRunner)

    result = CliRunner().invoke(cli.app, ["schedule", "run"])

    assert result.exit_code == 0, result.output
    assert observed[0][0] is schedules
    assert observed[0][1] is cli._scheduled_build
    assert observed[1] == (schedules, "run")



def test_schedule_store_public_name_and_help_document_create_form() -> None:
    """Expose the requested store name and exact hybrid CLI syntax in help."""
    from dataweaver.scheduler import ScheduleStore

    assert ScheduleRepository is ScheduleStore
    result = CliRunner().invoke(cli.app, ["schedule", "--help"])
    assert result.exit_code == 0, result.output
    assert "dataweaver schedule SPEC --cron EXPR" in result.output



def test_add_and_remove_serialize_complete_transactions_across_processes(
    tmp_path: Path,
) -> None:
    """Preserve every unrelated concurrent schedule mutation."""
    path = tmp_path / "schedules.json"
    identifiers = iter(["remove-me", "keep-me"])
    initial = ScheduleRepository(
        path,
        clock=lambda: datetime(2025, 1, 2, tzinfo=timezone.utc),
        id_factory=lambda: next(identifiers),
    )
    removed = initial.add("remove.txt", "0 0 * * *")
    initial.add("keep.txt", "0 1 * * *")

    context = multiprocessing.get_context("spawn")
    start = context.Event()
    processes = [
        context.Process(target=_add_schedule, args=(path, worker, start))
        for worker in range(4)
    ]
    processes.append(
        context.Process(target=_remove_schedule, args=(path, removed.id, start))
    )
    for process in processes:
        process.start()
    start.set()
    for process in processes:
        process.join(timeout=60)
        assert process.exitcode == 0

    records = ScheduleRepository(path).list()
    assert {record.id for record in records} == {
        "keep-me",
        "worker-0",
        "worker-1",
        "worker-2",
        "worker-3",
    }
