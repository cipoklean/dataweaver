# DataWeaver

DataWeaver converts a plain-English ETL specification into a deterministic, standalone Python/Pandas pipeline.

## Installation

Install the project with its test dependencies:

```console
python -m pip install -e ".[test]"
```

Configure one supported LLM provider before building a pipeline:

```console
# OpenAI
set OPENAI_API_KEY=your-key

# Anthropic
set DATAWEAVER_LLM_PROVIDER=anthropic
set ANTHROPIC_API_KEY=your-key
```

On Linux or macOS, use `export` instead of `set`.

## Building a Pipeline

Write the ETL request in a text file, for example `pipeline.txt`:

```text
Read customers.csv, keep customers aged 18 or older, and write adults.csv.
```

Generate the standalone pipeline:

```console
dataweaver build pipeline.txt --output generated_pipeline.py
```

Preview generated Python without writing a file:

```console
dataweaver build pipeline.txt --dry-run
```

## Generating and Running Automated Tests

Use `--with-tests` to generate the pipeline together with deterministic mock data and a pytest verification file:

```console
dataweaver build pipeline.txt --output build/generated_pipeline.py --with-tests
```

DataWeaver writes these files beside the requested pipeline:

```text
build/
├── generated_pipeline.py
├── mock_input.csv
├── mock_expected.csv
└── test_pipeline.py
```

Run pytest from that artifact directory so the generated test's relative paths resolve consistently:

```console
cd build
pytest test_pipeline.py
```

The test launches `generated_pipeline.py` in a subprocess using `mock_input.csv`, compares the resulting CSV exactly with `mock_expected.csv` through `pandas.testing.assert_frame_equal`, and removes its temporary `mock_output.csv` after success. It overrides the generated module's source and sink paths only inside the test subprocess, so it does not read or overwrite the real paths from the original specification.

`--with-tests` writes files and therefore cannot be combined with `--dry-run`.
