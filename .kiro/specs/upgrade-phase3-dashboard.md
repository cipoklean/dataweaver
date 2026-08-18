# Upgrade Phase 3: Streamlit Dashboard

## Objective
Provide a local Streamlit dashboard for authoring plain-English ETL specifications, generating pipelines, running generated verification, viewing version history, and visualizing the pipeline DAG.

## Requirements
- Create `dataweaver/dashboard/__init__.py`, `app.py`, `components.py`, and `styles.css`.
- Add a pinned Streamlit dependency.
- Add `dataweaver dashboard` that launches on `localhost:8501`.
- Provide a plain-English specification text area.
- Provide a Generate Pipeline button using `SpecParser` and `CodeGenerator`.
- Display generated Python with syntax highlighting.
- Generate deterministic mock tests and display pass/fail output.
- Show execution/version history from the versioning subsystem.
- Show a DAG view from source(s) through ordered transforms to sink.
- Handle parser, generation, and test failures without crashing the app.
- Keep reusable formatting and graph construction logic testable without starting a browser.
- Do not display API keys, environment secrets, or sensitive raw values in logs.

## Architecture Decisions
- Keep `app.py` as composition/UI state and place pure helpers in `components.py`.
- Use Streamlit session state for the current spec, generated code, parsed model, and test output.
- Use Streamlit's native code, table, status, and Graphviz rendering APIs; avoid another graph dependency.
- Build DAG nodes with stable generated IDs and escaped user labels.
- Run generated verification in a temporary directory with a timeout and capture output.
- Read history through `VersionStore` rather than parsing storage files in the UI.
- Load `styles.css` from the package directory and inject it locally.
- Launch through `python -m streamlit run <app path> --server.address localhost --server.port 8501` using a subprocess.

## Test Cases
- DAG construction supports one source and multiple sources.
- DAG labels include every ordered transform and sink.
- User-provided labels are safely escaped.
- DataFrame/history formatting returns bounded display data.
- Generated verification reports success and failure output.
- UI helper imports do not start Streamlit or a web server.
- Dashboard launcher uses localhost port 8501 and returns a clear missing-dependency error.
- App parser/generator exceptions are surfaced as UI errors.
- Version history rendering handles no history and multiple entries.
- Stylesheet loading succeeds from installed package data.
