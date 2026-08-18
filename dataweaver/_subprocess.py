"""Internal bounded subprocess execution with descendant cleanup."""

from __future__ import annotations

import os
import signal
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

_CLEANUP_TIMEOUT = 10.0


class ProcessTreeCleanupError(RuntimeError):
    """Raised when timed-out subprocess-tree cleanup cannot be confirmed."""


def _run_killable_subprocess(
    args: Sequence[str],
    *,
    timeout: float,
    cwd: str | Path | None = None,
    capture_output: bool = False,
    text: bool = False,
    check: bool = False,
    env: Mapping[str, str] | None = None,
    **popen_kwargs: Any,
) -> subprocess.CompletedProcess[Any]:
    """Run a command in a new process group and kill its descendants on timeout."""
    if capture_output and (
        popen_kwargs.get("stdout") is not None
        or popen_kwargs.get("stderr") is not None
    ):
        raise ValueError("stdout and stderr arguments may not be used with capture_output")
    if capture_output:
        popen_kwargs["stdout"] = subprocess.PIPE
        popen_kwargs["stderr"] = subprocess.PIPE

    if os.name == "nt":
        popen_kwargs["creationflags"] = (
            int(popen_kwargs.get("creationflags", 0))
            | subprocess.CREATE_NEW_PROCESS_GROUP
        )
    else:
        popen_kwargs["start_new_session"] = True

    process = subprocess.Popen(
        args,
        cwd=cwd,
        text=text,
        env=env,
        **popen_kwargs,
    )
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        try:
            _kill_process_tree(process)
            try:
                stdout, stderr = process.communicate(timeout=_CLEANUP_TIMEOUT)
            except (OSError, subprocess.SubprocessError) as cleanup_error:
                raise ProcessTreeCleanupError(
                    "Timed-out subprocess exited, but its output pipes did not close; "
                    "descendant cleanup could not be confirmed."
                ) from cleanup_error
        except ProcessTreeCleanupError as cleanup_error:
            raise cleanup_error from error
        raise subprocess.TimeoutExpired(
            process.args,
            timeout,
            output=stdout if stdout is not None else error.output,
            stderr=stderr if stderr is not None else error.stderr,
        ) from error

    completed = subprocess.CompletedProcess(
        process.args,
        process.returncode,
        stdout,
        stderr,
    )
    if check:
        completed.check_returncode()
    return completed


def _kill_process_tree(process: subprocess.Popen[Any]) -> None:
    """Terminate a timed-out process tree and confirm the direct child is reaped."""
    if os.name == "nt":
        try:
            completed = subprocess.run(
                ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                check=False,
                capture_output=True,
                timeout=_CLEANUP_TIMEOUT,
            )
        except (OSError, subprocess.SubprocessError) as error:
            _kill_and_reap_direct_process(process)
            raise ProcessTreeCleanupError(
                "Windows process-tree cleanup failed; the direct process was "
                "terminated, but descendant cleanup could not be confirmed."
            ) from error
        if completed.returncode != 0:
            _kill_and_reap_direct_process(process)
            raise ProcessTreeCleanupError(
                "Windows process-tree cleanup returned a nonzero status; the direct "
                "process was terminated, but descendant cleanup could not be confirmed."
            )
        _confirm_direct_process_reaped(process, "Windows process-tree cleanup")
        return

    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        if process.poll() is None:
            _kill_and_reap_direct_process(process)
            raise ProcessTreeCleanupError(
                "POSIX process group was not found; the direct process was terminated, "
                "but descendant cleanup could not be confirmed."
            )
    except OSError as error:
        _kill_and_reap_direct_process(process)
        raise ProcessTreeCleanupError(
            "POSIX process-group cleanup failed; the direct process was terminated, "
            "but descendant cleanup could not be confirmed."
        ) from error
    _confirm_direct_process_reaped(process, "POSIX process-group cleanup")


def _confirm_direct_process_reaped(
    process: subprocess.Popen[Any],
    context: str,
) -> None:
    """Wait for the direct child with a fixed bound or fail closed."""
    try:
        process.wait(timeout=_CLEANUP_TIMEOUT)
    except (OSError, subprocess.SubprocessError) as error:
        try:
            _kill_and_reap_direct_process(process)
        except ProcessTreeCleanupError as fallback_error:
            raise ProcessTreeCleanupError(
                f"{context} did not reap the direct process, and direct cleanup failed."
            ) from fallback_error
        raise ProcessTreeCleanupError(
            f"{context} did not confirm direct-process reaping."
        ) from error


def _kill_and_reap_direct_process(process: subprocess.Popen[Any]) -> None:
    """Best-effort direct-child fallback with no unbounded wait."""
    try:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=_CLEANUP_TIMEOUT)
    except (OSError, subprocess.SubprocessError) as error:
        raise ProcessTreeCleanupError(
            "Could not terminate and reap the direct timed-out process."
        ) from error
    if process.poll() is None:
        raise ProcessTreeCleanupError(
            "Direct timed-out process remained alive after bounded cleanup."
        )


__all__ = ["ProcessTreeCleanupError"]
