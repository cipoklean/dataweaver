"""
Pytest verification for the generated DataWeaver pipeline.

Runs the standalone pipeline in an isolated subprocess, reads the actual and
expected artifacts, and compares them with pandas.testing.assert_frame_equal.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pandas.testing


PIPELINE_PATH = Path(__file__).resolve().parent / "generated_pipeline.py"
MOCK_INPUT_PATH = Path(__file__).resolve().parent / "mock_input.csv"
MOCK_EXPECTED_PATH = Path(__file__).resolve().parent / "mock_expected.csv"
MOCK_OUTPUT_PATH = Path(__file__).resolve().parent / "mock_output.csv"


def _run_pipeline() -> int:
    env = os.environ.copy()
    env["SOURCE_PATH"] = str(MOCK_INPUT_PATH)
    env["SINK_PATH"] = str(MOCK_OUTPUT_PATH)
    completed = subprocess.run(
        [sys.executable, str(PIPELINE_PATH)],
        cwd=MOCK_OUTPUT_PATH.parent,
        env=env,
        check=False,
        capture_output=True,
        text=True,
        timeout=15,
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"Pipeline exited with status {completed.returncode}\n"
            f"stdout:\n{completed.stdout}\n"
            f"stderr:\n{completed.stderr}"
        )
    return completed.returncode


def test_pipeline_produces_expected_output() -> None:
    _run_pipeline()

    expected = pd.read_csv(MOCK_EXPECTED_PATH)
    actual = pd.read_csv(MOCK_OUTPUT_PATH)

    pandas.testing.assert_frame_equal(actual, expected, check_dtype=False)

    MOCK_OUTPUT_PATH.unlink(missing_ok=True)
