"""Deterministic Python code generation for validated pipeline specifications."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from dataweaver.schemas.pipeline import PipelineSpec

_TEMPLATE_NAME = "etl_pipeline.py.jinja"


def _python_literal(value: Any) -> str:
    """Render validated schema data as a safe, deterministic Python literal."""
    return repr(value)


class CodeGenerator:
    """Render validated pipeline specifications into standalone Python scripts."""

    def __init__(self, template_dir: str | Path | None = None) -> None:
        resolved_template_dir = (
            Path(template_dir)
            if template_dir is not None
            else Path(__file__).resolve().parent.parent / "templates"
        )
        self._environment = Environment(
            loader=FileSystemLoader(str(resolved_template_dir)),
            autoescape=False,
            undefined=StrictUndefined,
            trim_blocks=True,
            lstrip_blocks=True,
            keep_trailing_newline=True,
            newline_sequence="\n",
        )
        self._environment.filters["py_repr"] = _python_literal
        self._template = self._environment.get_template(_TEMPLATE_NAME)

    def generate_code(self, spec: PipelineSpec) -> str:
        """Render a validated pipeline specification into Python source code."""
        if not isinstance(spec, PipelineSpec):
            raise TypeError("spec must be a validated PipelineSpec instance")
        return self._template.render(spec=spec)

    def generate_file(self, spec: PipelineSpec, output_path: str | Path) -> Path:
        """Render a pipeline and write it to an UTF-8 Python source file."""
        code = self.generate_code(spec)
        destination = Path(output_path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("w", encoding="utf-8", newline="\n") as output_file:
            output_file.write(code)
        return destination
