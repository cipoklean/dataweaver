# DataWeaver pipeline: customers -> adults

## Plain-English specification

> Read customers.csv, remove rows with a missing age, keep customers older
> than 18, rename age to customer_age, and write adults.csv.

## What the pipeline does

1. Read `customers.csv`.
2. Drop rows where `age` is null.
3. Keep only rows where `age` is greater than 18.
4. Rename the `age` column to `customer_age`.
5. Write the result to `adults.csv` without a pandas index.

## Why each step is there

- Drop-null ensures downstream filters do not silently skip rows with missing
  age values.
- The age filter enforces the adult-only requirement.
- The rename makes the output column name explicit and self-documenting.
- No index is written so the CSV is clean for downstream consumers.

## Generated artifacts

This folder ships three generated artifacts plus the pipeline source:

- `generated_pipeline.py` — standalone pipeline, no DataWeaver import.
- `mock_input.csv` — deterministic input fixture.
- `mock_expected.csv` — expected output fixture.
- `test_pipeline.py` — pytest that runs the pipeline and compares output.

## Running it

```console
cd demos/single-source
python -m pytest test_pipeline.py -q
```

No API key, no LLM call, no setup beyond a Python environment with pandas and
pytest installed.
