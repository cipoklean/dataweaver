# DataWeaver

DataWeaver converts plain-English ETL instructions into deterministic, standalone Python/Pandas pipelines. It can be used as a CLI, imported as a Python library, run in CI/CD, or packaged in Docker.

## Integration

### Install from GitHub

```console
pip install git+https://github.com/cipoklean/dataweaver.git
```

For local development with the project test dependencies:

```console
python -m pip install -e ".[test]"
```

### Quick Start

#### 1. Install DataWeaver

```console
pip install git+https://github.com/cipoklean/dataweaver.git
```

#### 2. Configure your provider and API key

DataWeaver has two protocol adapters: `openai` for OpenAI and endpoints that implement OpenAI Chat Completions with JSON response-format support, and `anthropic` for the native Anthropic API. Provider-specific services are selected entirely through model, base URL, and environment configuration.

OpenAI:

```console
export OPENAI_API_KEY="your-key"
export DATAWEAVER_LLM_MODEL="gpt-4o-mini"
```

Groq through its OpenAI-compatible endpoint:

```console
export DATAWEAVER_LLM_PROVIDER="openai"
export DATAWEAVER_LLM_MODEL="llama-3.3-70b-versatile"
export DATAWEAVER_LLM_BASE_URL="https://api.groq.com/openai/v1"
export DATAWEAVER_API_KEY_ENV="GROQ_API_KEY"
export GROQ_API_KEY="your-key"
```

OpenRouter through its OpenAI-compatible endpoint:

```console
export DATAWEAVER_LLM_PROVIDER="openai"
export DATAWEAVER_LLM_MODEL="meta-llama/llama-3.3-70b-instruct:free"
export DATAWEAVER_LLM_BASE_URL="https://openrouter.ai/api/v1"
export DATAWEAVER_API_KEY_ENV="OPENROUTER_API_KEY"
export OPENROUTER_API_KEY="your-key"
```

Anthropic:

```console
export DATAWEAVER_LLM_PROVIDER="anthropic"
export DATAWEAVER_LLM_MODEL="claude-3-5-haiku-latest"
export ANTHROPIC_API_KEY="your-key"
```

On Windows PowerShell, replace `export NAME="value"` with `$env:NAME = "value"`. On Windows Command Prompt, use `set NAME=value`.

#### 3. Run the CLI

Create a text specification such as `specs/example_etl_spec.txt`, then run:

```console
dataweaver build specs/example_etl_spec.txt --output output/pipeline.py
```

Use `--dry-run` to print generated Python without writing a file:

```console
dataweaver build specs/example_etl_spec.txt --dry-run
```

## Supported Operations

DataWeaver supports these ordered transforms:

- `filter` with `eq`, `ne`, `gt`, `gte`, `lt`, or `lte`
- `drop_null`
- `math_operation` with `add` or `multiply`
- `rename_column`
- `group_by` on one column, with named `sum`, `count`, `mean`, `min`, and `max` aggregations
- `string_operation` with `lower`, `upper`, `strip`, `replace`, or `contains`
- in-place `type_cast` to `int`, `float`, `str`, `bool`, or `datetime`
- `deduplicate` with `first` or `last` retention
- `sort` with an explicit ascending boolean
- `add_column` with a scalar value
- `quality_check` with these explicit semantics:
  - `assert_row_count` enforces inclusive configured minimum and/or maximum row counts
  - `assert_no_nulls` requires every value in the configured columns to be non-null
  - `assert_range` requires non-null numeric values within inclusive configured minimum and/or maximum bounds
  - `assert_unique` requires each combination of the configured columns to be unique

Sources and sinks support CSV (`path`), Excel `.xlsx` (`path`, `sheet_name`), JSON (`path`, `orientation`), Parquet (`path`), and SQLite (`path`, `table`). Format-specific fields are required and unrelated fields are rejected. A pipeline cannot write any ordinary or mixed format to its source path. Separate sheets in one workbook and separate tables in one SQLite database are allowed when their names are genuinely distinct under case-insensitive comparison.

## Configuration with `dataweaver.yaml`

DataWeaver looks for `dataweaver.yaml`, then `.dataweaver.yaml`, in the current working directory. Copy `dataweaver.example.yaml` as a starting point:

```yaml
provider: openai
model: your-model-name
base_url: https://your-api-endpoint.example/v1
api_key_env: PROVIDER_API_KEY
```

`api_key_env` is the **name** of the environment variable containing the secret. Never put an API key value in YAML; DataWeaver rejects plaintext `api_key` fields. Because project configuration can choose both an endpoint and which environment variable is read, run DataWeaver only with configuration files from repositories you trust.

Configuration precedence is:

1. Explicit Python constructor arguments, when used.
2. Environment variables.
3. `dataweaver.yaml` or `.dataweaver.yaml`.
4. Built-in provider defaults.

### OpenAI

Official OpenAI needs no custom base URL:

```yaml
provider: openai
model: gpt-4o-mini
base_url: null
api_key_env: OPENAI_API_KEY
```

### Groq

Groq uses the OpenAI-compatible adapter; no Groq-specific code is hardcoded:

```yaml
provider: openai
model: llama-3.3-70b-versatile
base_url: https://api.groq.com/openai/v1
api_key_env: GROQ_API_KEY
```

### OpenRouter

```yaml
provider: openai
model: meta-llama/llama-3.3-70b-instruct:free
base_url: https://openrouter.ai/api/v1
api_key_env: OPENROUTER_API_KEY
```

### Anthropic

Anthropic uses its native adapter and does not require `base_url`:

```yaml
provider: anthropic
model: claude-3-5-haiku-latest
base_url: null
api_key_env: ANTHROPIC_API_KEY
```

Any other hosted or local service that implements OpenAI Chat Completions and JSON response-format support uses the same `provider: openai` configuration with its own model and endpoint. If a local endpoint expects a placeholder token, keep that token in the environment variable referenced by `api_key_env`, never in YAML.

### Environment Overrides

The primary provider-agnostic variables are:

| Variable | Purpose |
| --- | --- |
| `DATAWEAVER_LLM_PROVIDER` | Protocol adapter: `openai` or `anthropic` |
| `DATAWEAVER_LLM_MODEL` | Model name |
| `DATAWEAVER_LLM_BASE_URL` | Optional OpenAI-compatible endpoint |
| `DATAWEAVER_API_KEY_ENV` | Name of the environment variable holding the API key |
| `DATAWEAVER_LLM_API_KEY` | Optional direct secret override for CI environments |

Short `LLM_PROVIDER`, `LLM_MODEL`, `LLM_BASE_URL`, `LLM_API_KEY_ENV`, and `LLM_API_KEY` aliases are also supported. Existing `OPENAI_API_KEY`, `OPENAI_BASE_URL`, and `ANTHROPIC_API_KEY` variables remain compatible.

## Use as a Python Library

The package-level API is a thin wrapper around the existing parser and generator:

```python
from dataweaver import generate_pipeline

code = generate_pipeline(
    "Read data.csv, filter age > 18, save adults.csv"
)
```

For separate parsing and generation:

```python
from dataweaver import generate_code, parse_spec

spec = parse_spec("Read data.csv and write output.csv")
code = generate_code(spec)
```

Advanced integrations can import `SpecParser`, `CodeGenerator`, `PipelineTestGenerator`, `PipelineSpec`, and `SpecParsingError` directly from `dataweaver`.

## Generating and Running Automated Tests

Use `--with-tests` to generate deterministic mock input, expected output, and a pytest verification module beside the pipeline:

```console
dataweaver build specs/example_etl_spec.txt \
  --output output/generated_pipeline.py \
  --with-tests
```

Generated artifacts use fixed names with extensions matching the configured source and sink formats. The existing CSV names remain unchanged:

```text
output/
├── generated_pipeline.py
├── mock_input.<source-extension>
├── mock_expected.<sink-extension>
└── test_pipeline.py
```

For CSV-to-CSV pipelines these are exactly `mock_input.csv` and `mock_expected.csv`. Excel, JSON, Parquet, and SQLite pipelines use `.xlsx`, `.json`, `.parquet`, and `.sqlite` respectively.

Run pytest from the artifact directory:

```console
cd output
pytest test_pipeline.py
```

The generated test runs the pipeline in an isolated subprocess, reads the actual and expected artifacts with the configured sink format, compares them using `pandas.testing.assert_frame_equal`, and removes the temporary `mock_output.<sink-extension>` after success. `--with-tests` writes files and cannot be combined with `--dry-run`. Generated pipeline and test code remain standalone and do not import DataWeaver.

## CI/CD Integration with GitHub Actions

The example workflow at `.github/workflows/dataweaver-ci.yml` runs whenever a file under `specs/` changes. It installs the pushed DataWeaver commit from GitHub, generates and tests every top-level `specs/*.txt` pipeline, and uploads the complete `output/` directory as an artifact.

Configure these GitHub Actions secrets in the consuming repository:

- `LLM_API_KEY`: provider API key.
- `LLM_BASE_URL`: optional OpenAI-compatible endpoint; leave empty for official OpenAI or Anthropic.
- `LLM_MODEL`: model name.

The workflow defaults to the OpenAI-compatible adapter. Set the optional repository variable `LLM_PROVIDER` to `anthropic` for the native Anthropic adapter. Secrets are passed through environment variables and are never written to the repository or generated artifacts.

## Docker

Build the image:

```console
docker build -t dataweaver .
```

Run CLI help:

```console
docker run --rm dataweaver
```

Run a build with mounted input and output directories:

```console
docker run --rm \
  -e OPENAI_API_KEY \
  -e OPENAI_BASE_URL \
  -e DATAWEAVER_LLM_MODEL \
  -v "${PWD}/specs:/app/specs" \
  -v "${PWD}/output:/app/output" \
  dataweaver build specs/example_etl_spec.txt \
    --output output/pipeline.py \
    --with-tests
```

Or use Compose after setting the environment values in your shell or an ignored `.env` file:

```console
docker compose run --rm dataweaver
```

The Compose service mounts `./specs` read-only at `/app/specs` and `./output` at `/app/output`, forwards generic DataWeaver settings plus OpenAI/Anthropic credentials from the host environment, then generates the pipeline and its automated tests.
