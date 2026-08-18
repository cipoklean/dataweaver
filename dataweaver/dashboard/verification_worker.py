"""Timed child-process work for deterministic dashboard verification."""

from __future__ import annotations

import io
import json
import os
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any

from dataweaver.dashboard.components import _allowlisted_pytest_counts
from dataweaver.engine import CodeGenerator
from dataweaver.schemas import PipelineSpec
from dataweaver.utils import (
    PipelineTestGenerator,
    artifact_names_for_spec,
    generate_mock_data,
    generate_multi_source_mock_data,
    write_dataframe_fixture,
)


def run_worker(spec_path: Path, result_path: Path) -> None:
    """Build deterministic fixtures and run pytest inside the outer timed child."""
    captured_stdout = io.StringIO()
    captured_stderr = io.StringIO()
    payload: dict[str, Any]
    try:
        with redirect_stdout(captured_stdout), redirect_stderr(captured_stderr):
            spec = PipelineSpec.model_validate_json(spec_path.read_text(encoding="utf-8"))
            names = artifact_names_for_spec(spec)
            CodeGenerator().generate_file(spec, Path("generated_pipeline.py"))
            test_arguments: dict[str, Any]
            if spec.source is not None:
                input_frame, expected_frame = generate_mock_data(spec)
                write_dataframe_fixture(input_frame, Path(names["mock_input"]), spec.source)
                test_arguments = {"mock_input_path": names["mock_input"]}
            else:
                mock_result = generate_multi_source_mock_data(spec)
                for source_result, artifact_name in zip(
                    mock_result.sources, names["mock_inputs"], strict=True
                ):
                    write_dataframe_fixture(
                        source_result.dataframe,
                        Path(artifact_name),
                        source_result.config,
                    )
                expected_frame = mock_result.expected
                test_arguments = {"mock_input_paths": names["mock_inputs"]}
            write_dataframe_fixture(
                expected_frame, Path(names["mock_expected"]), spec.sink
            )
            PipelineTestGenerator().generate_file(
                spec,
                Path(names["test"]),
                pipeline_path="generated_pipeline.py",
                expected_path=names["mock_expected"],
                actual_output_path=names["mock_output"],
                **test_arguments,
            )

            import pytest

            returncode = int(
                pytest.main([names["test"], "-q", "-p", "no:cacheprovider"])
            )
        payload = {
            "status": "success" if returncode == 0 else "failure",
            "returncode": returncode,
            "pytest_counts": _allowlisted_pytest_counts(
                captured_stdout.getvalue(), captured_stderr.getvalue()
            ),
            "rows_processed": len(expected_frame) if returncode == 0 else 0,
        }
    except Exception:
        payload = {
            "status": "error",
            "returncode": None,
            "pytest_counts": {},
            "rows_processed": 0,
        }
    result_path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True),
        encoding="utf-8",
    )


def main(arguments: list[str] | None = None) -> int:
    """Run the dashboard verification worker from its subprocess command line."""
    values = sys.argv[1:] if arguments is None else arguments
    if len(values) != 2:
        return 2
    run_worker(Path(values[0]), Path(values[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
