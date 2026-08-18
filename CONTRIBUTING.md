# Contributing to DataWeaver

Thank you for contributing to DataWeaver. We appreciate your time and effort in improving the project.

## Set Up the Project

Clone the repository and enter the project directory:

```bash
git clone https://github.com/cipoklean/dataweaver.git
cd dataweaver
```

Create and activate a virtual environment:

```bash
python -m venv .venv
```

On Windows:

```bash
.venv\Scripts\activate
```

On macOS or Linux:

```bash
source .venv/bin/activate
```

## Install Dependencies

Install DataWeaver and its dependencies in editable mode:

```bash
pip install -e .
```

## Run the Tests

Run the test suite before submitting changes:

```bash
pytest tests/
```

## Kiro Spec Workflow

New features should start with a Kiro spec file under `.kiro/specs/`. Use the spec to document and refine the feature requirements, design, and implementation tasks before changing the code.

Keep contributions focused, follow the existing project conventions, and ensure all tests pass before opening a pull request.
