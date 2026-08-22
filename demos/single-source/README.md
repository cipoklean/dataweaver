# DataWeaver pre-built demo

This folder contains a no-setup demo of a DataWeaver pipeline. It does not
call any LLM, does not need credentials, and does not modify the repository.

## Run the proof

```console
cd demos/single-source
python -m pytest test_pipeline.py -q
```

Expected output: `1 passed`.

## What this demonstrates

- A plain-English specification that was translated into a validated schema.
- A standalone Python pipeline generated from that schema.
- Deterministic mock input and expected output fixtures.
- An executable pytest that runs the pipeline in an isolated subprocess and
  compares the serialized output with the expected artifact.

The pipeline reads `customers.csv`, drops rows with a missing age, keeps
customers older than 18, renames `age` to `customer_age`, and writes
`adults.csv`.

Files:

- `pipeline_steps.md` — one-page description of the pipeline.
- `generated_pipeline.py` — the standalone pipeline code.
- `mock_input.csv` — deterministic fixture input.
- `mock_expected.csv` — the expected output fixture.
- `test_pipeline.py` — pytest verification module.
