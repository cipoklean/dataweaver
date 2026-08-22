# DataWeaver

DataWeaver converts plain-English ETL instructions into deterministic, standalone Python/Pandas pipelines. It can be used as a CLI, imported as a Python library, run in CI/CD, or packaged in Docker.

## Installation & Quick Start

### Judge Quick Start (no API key required)

The fastest way to see DataWeaver work without configuring an LLM provider:

1. Open `demos/single-source/` in this repository.
2. Run the pre-built proof:
   ```console
   cd demos/single-source
   python -m pytest test_pipeline.py -q
   ```
   This runs the generated standalone pipeline against stored deterministic fixtures and compares the serialized output with the expected artifact. It does not call any LLM, does not need credentials, and does not modify the repository.
3. Read `pipeline_steps.md` for a one-page description of what the pipeline does and why each step is there.
4. Read `generated_pipeline.py` and `test_pipeline.py` to see the standalone code and the verification it carries.

That is the no-setup path. To run DataWeaver against your own plain-English specification, see the provider configuration below.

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

Use `--preview` to generate and execute the standalone pipeline against deterministic temporary fixtures, then display up to five rows from each input and the actual output. Preview bounds pipeline execution to 30 seconds, terminates the child process tree on timeout, and reports generic failures without child output. It does not save pipeline, fixture, output, test, or version-history artifacts and cannot be combined with `--output`, `--dry-run`, or `--with-tests`:

```console
dataweaver build specs/example_etl_spec.txt --preview
```

The equivalent first-class preview command is:

```console
dataweaver preview specs/example_etl_spec.txt
```

Every successfully parsed normal build, including `--dry-run`, records immutable local versions under `.dataweaver/versions/`; unchanged latest versions are deduplicated. Preview is excluded. Inspect, compare, or atomically restore specification text with:

```console
dataweaver history specs/example_etl_spec.txt
dataweaver diff VERSION_1 VERSION_2
dataweaver rollback VERSION_1
```

Create persistent local five-field cron schedules, list or remove them, and start the blocking execution runner with:

```console
dataweaver schedule specs/example_etl_spec.txt --cron "0 6 * * 1-5" --output output/pipeline.py
dataweaver schedule list
dataweaver schedule remove SCHEDULE_ID
dataweaver schedule run
```

Schedules are stored in `~/.dataweaver/schedules.json` with absolute specification/output paths and no API keys or resolved credentials. Scheduled executions use the same normal build service as direct builds. Every build attempt appends only the safe fields—spec name, user, UTC timestamp, success/failure status, and processed row count—to `~/.dataweaver/audit.log`; view bounded newest-first entries with:

```console
dataweaver audit --last 10
```

## Multi-Source Pipelines

A validated pipeline uses exactly one of `source` or a non-empty `sources` list. In multi-source mode, `sources[0]` is the primary input and each ordered `join` names a declared secondary source by `source` path, one shared `on` key, and `how: inner`, `left`, `right`, or `outer`. Paths must be unique after physical-path normalization; each configured source is loaded once, and a secondary source may feed multiple matching joins. The schema shape is:

```json
{
  "name": "orders_with_customers",
  "sources": [
    {"type": "csv", "path": "orders.csv"},
    {"type": "csv", "path": "customers.csv"}
  ],
  "transforms": [
    {"type": "join", "source": "customers.csv", "on": "customer_id", "how": "left"}
  ],
  "sink": {"type": "parquet", "path": "joined.parquet"}
}
```

`--preview` creates deterministic temporary fixtures, executes the standalone generated pipeline, and displays at most five rows per input and output without saving artifacts or version history. `--with-tests` instead writes one `mock_input_N.<ext>` per source plus the expected sink and generated pytest module.

## Scheduling

Create, inspect, remove, and execute persistent local schedules with the complete schedule syntax:

```console
dataweaver schedule SPEC_FILE --cron "0 6 * * 1-5" [--output OUTPUT.py]
dataweaver schedule list
dataweaver schedule remove SCHEDULE_ID
dataweaver schedule run
```

Schedules use standard five-field cron expressions. They are stored at `~/.dataweaver/schedules.json`; specification and optional output paths are persisted as absolute paths, without credentials. `dataweaver schedule run` is the blocking local runner and executes due jobs through the same audited build service as direct builds. It must remain running to trigger jobs; DataWeaver does not install an operating-system service or distributed scheduler.

## Versioning

Every successfully parsed non-preview build records immutable specification text and canonical parsed structure under `.dataweaver/versions/`, deduplicating an unchanged latest version. Dashboard authoring uses the stable logical source path `.dataweaver/dashboard-spec.txt` for the same repository. Version commands are:

```console
dataweaver history SPEC_FILE
dataweaver diff VERSION_1 VERSION_2
dataweaver rollback VERSION_ID
```

`history` is newest-first for the normalized specification path, `diff` compares both text and parsed structure, and `rollback` atomically restores the selected text to its recorded source path and records the rollback as a new version. Versions are local files rather than a remote collaboration or access-control system.

## Web Dashboard (local only — no auth, no remote host)

Launch the blocking local dashboard with:

```console
dataweaver dashboard
```

The command runs the installed app with the current Python interpreter and binds
Streamlit to `http://localhost:8501`. It does not import Streamlit into the CLI
process and does not expose a remote host. The dashboard keeps the current
plain-English text, parsed model, generated Python, and verification result in
session state; it uses the configured `SpecParser` and `CodeGenerator`, displays
syntax-highlighted Python, bounded version/audit tables, and a Graphviz
source-to-transform-to-sink DAG. Secondary sources connect to every join whose
path has the same normalized physical identity. Plugin labels show only the
plugin name and mask labels only the strategy—never plugin parameters, mask
columns, scalar values, or raw dataframe contents.

After generation, the dashboard runs deterministic fixture creation,
trusted-plugin oracle work, generated-test setup, and pytest inside one isolated
child-process tree with a 30-second outer timeout. Timeout cleanup terminates
that tree before removing all temporary artifacts. The UI never displays child
output or exception text: it reports only fixed status messages and allowlisted
pytest result counts. Successful verification records the verified output row
count; failed attempts record zero. Editing the specification invalidates prior
code, DAG, and verification results. Install the test extra (`python -m pip
install -e ".[test]"`) to make pytest available; without pytest, verification
reports a failure rather than crashing the app. LLM provider credentials are
still required for parsing. The launcher explicitly runs Streamlit headlessly,
stays bound to localhost, and does not open a browser.

**Scope note:** this dashboard is a local authoring tool. It has no
authentication, no remote deployment, no concurrent editing, no persistent
generated code, no production-data preview, and no sandbox for trusted plugins.
It is not a hosted product judges can reach over the network; it runs on
`localhost:8501` on the machine where `dataweaver dashboard` was launched.

The complete root CLI syntax is:

```console
dataweaver --help
dataweaver build SPEC_FILE [--output OUTPUT.py] [--dry-run] [--with-tests] [--preview]
dataweaver preview SPEC_FILE
dataweaver history SPEC_FILE
dataweaver diff VERSION_1 VERSION_2
dataweaver rollback VERSION_ID
dataweaver audit [--last COUNT]
dataweaver schedule SPEC_FILE --cron CRON [--output OUTPUT.py]
dataweaver schedule list
dataweaver schedule remove SCHEDULE_ID
dataweaver schedule run
dataweaver dashboard
```

`--dry-run`, `--preview`, and `--with-tests` are separate modes; preview cannot be combined with output, dry-run, or test artifacts, and dry-run cannot be combined with test artifacts.

## How This Project Was Built with Kiro

DataWeaver was built spec-first with Kiro. The spec documents that drove
implementation live in `.kiro/specs/`. Those files are real working content, not
placeholders — they were authored and iterated on during the build and remain in
the repository so judges can see how the project was specified before it was
implemented.

The Kiro hooks in `.kiro/hooks/` wire pytest runs and README updates to file
writes, so the working-tree stays aligned with the spec as the project evolves.
The agent config in `.kiro/agents/dataweaver.json` and the CLI settings in
`.kiro/settings/` are included so the workspace setup is reproducible.

## Plugin System

Custom transforms are trusted local Python modules discovered from `~/.dataweaver/plugins/` in deterministic filename order. Subclass `dataweaver.plugins.TransformPlugin`, assign a conservative lowercase `name`, implement `configure(params)` and `transform(dataframe)`, and reference it with a `plugin` transform. The complete example in **Trusted Local Transform Plugins** below shows this API. Discovery imports and executes plugin code with the current user's permissions: only install plugins you trust. There is no plugin sandbox, signature verification, or permissions boundary, and dashboard verification may execute configured plugins while building deterministic expected results.

## Security & Compliance

Every direct or scheduled build attempt appends exactly `spec_name`, `user`, UTC `timestamp`, `status`, and `rows_processed` to `~/.dataweaver/audit.log`. No API keys, specification text, generated code, plugin parameters, raw rows, or environment values are audit fields. Read bounded newest-first history with:

```console
dataweaver audit --last 10
```

The `mask_pii` transform supports `partial`, `full`, and `hash`: partial masking preserves only a minimal recognizable suffix/domain for detected email, phone, SSN, and credit-card shapes (otherwise `***`); full masking replaces every non-null value with `***`; hash emits a deterministic SHA-256 hexadecimal digest. Nulls remain null. Masking reduces accidental display but is not encryption or anonymization, deterministic hashes can permit correlation, and users remain responsible for access controls, retention, legal obligations, and verifying that configured columns contain the intended PII. Keep credentials in environment variables, review repository configuration before use, trust local plugins explicitly, and keep the dashboard on its localhost binding.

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
- `join` against a declared secondary source by configured path, on one shared key, using `inner`, `left`, `right`, or `outer`
- `plugin` for trusted local `TransformPlugin` implementations with recursive JSON-object parameters
- `mask_pii` on non-empty unique columns using deterministic `partial`, `full`, or SHA-256 `hash` masking

Pipelines may use either one `source` or a non-empty `sources` list. In multi-source mode the first source is primary, every source is loaded once, and ordered `join` transforms reference secondary sources by their configured path. Source paths must remain unambiguous after physical-path normalization.

Sources and sinks support CSV (`path`), Excel `.xlsx` (`path`, `sheet_name`), JSON (`path`, `orientation`), Parquet (`path`), and SQLite (`path`, `table`). Format-specific fields are required and unrelated fields are rejected. A pipeline cannot write any ordinary or mixed format to any source path. Separate sheets in one workbook and separate tables in one SQLite database are allowed when their names are genuinely distinct under case-insensitive comparison.

## Trusted Local Transform Plugins

Place plugin modules in `~/.dataweaver/plugins/` (on Windows, under the current user's home directory). Files are discovered in deterministic filename order; private files are ignored. A plugin subclasses `dataweaver.plugins.TransformPlugin`, declares a conservative lowercase name, and returns a pandas DataFrame:

```python
import pandas as pd
from dataweaver.plugins import TransformPlugin


class AddScore(TransformPlugin):
    name = "add_score"

    def configure(self, params: dict[str, object]) -> None:
        self.factor = float(params.get("factor", 1))

    def transform(self, dataframe: pd.DataFrame) -> pd.DataFrame:
        dataframe["score"] = dataframe["value"] * self.factor
        return dataframe
```

Plugin modules execute as **trusted local code** during discovery and pipeline execution. Only install plugins you trust. Generated plugin pipelines embed their own discovery/execution adapter, validate DataFrame results, and do not import DataWeaver themselves; installed plugins may still import the package base class shown above. For deterministic mock artifacts, place quality checks before plugins; when one secondary source is reused by multiple joins, place plugins after the final join. Mock generation rejects layouts that would replay trusted plugin side effects.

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

For CSV-to-CSV single-source pipelines these are exactly `mock_input.csv` and `mock_expected.csv`. Excel, JSON, Parquet, and SQLite pipelines use `.xlsx`, `.json`, `.parquet`, and `.sqlite` respectively. Multi-source pipelines emit one ordered artifact per source—`mock_input_1.<ext>`, `mock_input_2.<ext>`, and so on—while preserving the configured source order.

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
