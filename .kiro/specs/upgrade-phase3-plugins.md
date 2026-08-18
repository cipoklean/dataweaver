# Upgrade Phase 3: Transform Plugin System

## Objective
Allow users to extend generated DataWeaver pipelines with custom dataframe transforms discovered from local Python modules, without modifying DataWeaver core code for each plugin.

## Requirements
- Create `dataweaver/plugins/__init__.py`, `base.py`, `loader.py`, and `examples/score_calculator.py`.
- Define abstract `TransformPlugin.name` and `TransformPlugin.transform`.
- Support optional parameter configuration without breaking the required base interface.
- Discover Python files in `~/.dataweaver/plugins/` by default.
- Import plugin modules safely and register concrete `TransformPlugin` subclasses.
- Reject duplicate names, invalid names, abstract classes, import failures, and malformed plugins clearly.
- Add schema transform `{ "type": "plugin", "name": "...", "params": {...} }`.
- Permit JSON-object parameters while rejecting non-JSON values.
- Generate standalone code that resolves and executes the requested plugin at runtime.
- Ensure returned values are pandas DataFrames.
- Make plugin directory and registry injectable for tests.
- Include the requested score calculator example.
- Extend parser guidance, mock oracle behavior, DAG rendering, and documentation.

## Architecture Decisions
- Keep plugin discovery isolated in `loader.py` using `importlib.util.spec_from_file_location` and deterministic file ordering.
- Instantiate one class per discovered concrete subclass and index by exact plugin name.
- Reserve names with a conservative identifier pattern to avoid ambiguous lookup.
- Add a default `configure(params)` hook on the base class; plugins may override it while the required transform signature stays unchanged.
- Generated scripts include a minimal compatible loader so they remain standalone relative to DataWeaver, while loading user plugins from the configured/default plugin directory.
- Treat plugin files as trusted local code and document that security boundary explicitly.
- Copy the dataframe before passing it to a plugin and validate the returned type.
- For deterministic generated mock tests, load and run the actual plugin rather than guessing its semantics.

## Test Cases
- Base class cannot be instantiated directly.
- Discovery finds a valid plugin and executes its transform.
- Discovery ignores non-Python files and private modules.
- Duplicate plugin names are rejected deterministically.
- Syntax/import errors and invalid subclasses produce actionable errors.
- Plugin params reach a configurable plugin.
- Non-JSON params and invalid plugin names fail schema validation.
- Generated pipeline executes a temporary plugin end to end.
- A plugin returning a non-DataFrame fails clearly.
- Missing plugin lookup identifies the requested name and search directory.
- Sample score calculator creates the expected score only when required columns exist.
