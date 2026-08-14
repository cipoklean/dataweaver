"""Public Python API for parsing and generating DataWeaver pipelines."""

from dataweaver.engine.generator import CodeGenerator
from dataweaver.engine.parser import SpecParser, SpecParsingError
from dataweaver.schemas.pipeline import PipelineSpec
from dataweaver.utils.test_generator import PipelineTestGenerator

__version__ = "0.1.0"


def parse_spec(plain_text: str) -> PipelineSpec:
    """Parse plain-English ETL spec into a validated PipelineSpec."""
    parser = SpecParser()
    return parser.parse(plain_text)


def generate_code(spec: PipelineSpec) -> str:
    """Generate Python ETL code from a validated spec."""
    generator = CodeGenerator()
    return generator.generate_code(spec)


def generate_pipeline(plain_text: str) -> str:
    """Generate Python ETL code directly from a plain-English specification."""
    spec = parse_spec(plain_text)
    return generate_code(spec)


__all__ = [
    "parse_spec",
    "generate_code",
    "generate_pipeline",
    "SpecParser",
    "CodeGenerator",
    "PipelineTestGenerator",
    "PipelineSpec",
    "SpecParsingError",
]
