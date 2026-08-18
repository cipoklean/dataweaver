"""Tests for bounded subprocess-tree execution."""

from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import dataweaver._subprocess as subprocess_module
from dataweaver._subprocess import ProcessTreeCleanupError, _run_killable_subprocess


def test_killable_subprocess_terminates_descendants_on_timeout(tmp_path: Path) -> None:
    """Prevent a timed-out descendant from surviving to write a marker."""
    marker = tmp_path / "descendant-finished.txt"
    child_code = (
        "import pathlib,sys,time; "
        "time.sleep(2); pathlib.Path(sys.argv[1]).write_text('alive', encoding='utf-8')"
    )
    parent_code = (
        "import subprocess,sys,time; "
        f"subprocess.Popen([sys.executable, '-c', {child_code!r}, sys.argv[1]]); "
        "time.sleep(30)"
    )

    with pytest.raises(subprocess.TimeoutExpired):
        _run_killable_subprocess(
            [sys.executable, "-c", parent_code, str(marker)],
            timeout=1,
            capture_output=True,
            text=True,
            check=False,
        )

    time.sleep(2)
    assert not marker.exists()


def test_killable_subprocess_returns_completed_process() -> None:
    """Return the captured status and streams for a completed command."""
    completed = _run_killable_subprocess(
        [sys.executable, "-c", "print('ok')"],
        timeout=10,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0
    assert completed.stdout.strip() == "ok"
    assert completed.stderr == ""



class _FakeWindowsProcess:
    """Record direct-process fallback calls for Windows cleanup tests."""

    pid = 4321

    def __init__(self) -> None:
        self.killed = False
        self.wait_timeouts: list[float] = []

    def poll(self) -> int | None:
        return -9 if self.killed else None

    def kill(self) -> None:
        self.killed = True

    def wait(self, *, timeout: float) -> int:
        self.wait_timeouts.append(timeout)
        return -9


@pytest.mark.parametrize(
    "taskkill_result",
    [subprocess.CompletedProcess([], 5), OSError("taskkill unavailable")],
)
def test_windows_tree_cleanup_failure_kills_and_reaps_direct_process_bounded(
    monkeypatch: pytest.MonkeyPatch,
    taskkill_result: subprocess.CompletedProcess[bytes] | OSError,
) -> None:
    """Fail closed when taskkill cannot confirm descendant termination."""
    process = _FakeWindowsProcess()
    observed: dict[str, object] = {}

    def taskkill(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        observed["command"] = command
        observed["kwargs"] = kwargs
        if isinstance(taskkill_result, OSError):
            raise taskkill_result
        return taskkill_result

    monkeypatch.setattr(subprocess_module, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(subprocess_module.subprocess, "run", taskkill)

    with pytest.raises(ProcessTreeCleanupError, match="descendant cleanup"):
        subprocess_module._kill_process_tree(process)  # type: ignore[arg-type]

    assert observed["command"] == ["taskkill", "/PID", "4321", "/T", "/F"]
    assert observed["kwargs"] == {
        "check": False,
        "capture_output": True,
        "timeout": subprocess_module._CLEANUP_TIMEOUT,
    }
    assert process.killed is True
    assert process.wait_timeouts == [subprocess_module._CLEANUP_TIMEOUT]
