"""Streamlit composition for the local DataWeaver dashboard."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from dataweaver.dashboard.components import (
    VerificationResult,
    bounded_audit_history,
    bounded_version_history,
    load_package_css,
    pipeline_graph_dot,
    run_generated_verification,
)
from dataweaver.engine import CodeGenerator, SpecParser
from dataweaver.security import AuditLogger
from dataweaver.versioning import VersionStore

_DASHBOARD_SPEC_PATH = Path(".dataweaver/dashboard-spec.txt")
_INITIAL_SPEC = "Read customers.csv, keep adult customers, and save adults.csv."


def main(
    *,
    st_module: Any | None = None,
    parser_factory: Any = SpecParser,
    generator_factory: Any = CodeGenerator,
    verification_runner: Any = run_generated_verification,
    version_store_factory: Any = VersionStore,
    audit_logger_factory: Any = AuditLogger,
) -> None:
    """Render the dashboard through injectable parser, storage, and UI seams."""
    if st_module is None:
        import streamlit as st_module

    st = st_module
    st.set_page_config(page_title="DataWeaver Dashboard", layout="wide")
    st.markdown(f"<style>{load_package_css()}</style>", unsafe_allow_html=True)
    st.title("DataWeaver Dashboard")
    st.caption("Author, generate, verify, and inspect a local ETL pipeline.")

    state = st.session_state
    state.setdefault("spec_text", _INITIAL_SPEC)
    state.setdefault("parsed_spec", None)
    state.setdefault("generated_code", "")
    state.setdefault("verification_result", None)
    state.setdefault("generated_spec_text", None)
    state.setdefault("generation_error", "")
    state.setdefault("storage_error", "")

    entered_text = st.text_area(
        "Plain-English pipeline specification",
        value=state["spec_text"],
        height=180,
    )
    state["spec_text"] = entered_text
    if state["generated_spec_text"] != entered_text:
        state["parsed_spec"] = None
        state["generated_code"] = ""
        state["verification_result"] = None
        state["generated_spec_text"] = None
        state["generation_error"] = ""
        state["storage_error"] = ""

    if st.button("Generate Pipeline", type="primary"):
        _generate_pipeline(
            st,
            state,
            entered_text,
            parser_factory=parser_factory,
            generator_factory=generator_factory,
            verification_runner=verification_runner,
            version_store_factory=version_store_factory,
            audit_logger_factory=audit_logger_factory,
        )

    if state["generation_error"]:
        st.error(state["generation_error"])
    if state["storage_error"]:
        st.warning(state["storage_error"])

    parsed_spec = state["parsed_spec"]
    generated_code = state["generated_code"]
    if parsed_spec is not None and generated_code:
        st.subheader("Generated Python")
        st.code(generated_code, language="python", line_numbers=True)
        st.subheader("Pipeline DAG")
        try:
            st.graphviz_chart(pipeline_graph_dot(parsed_spec), use_container_width=True)
        except Exception as error:
            st.error(_safe_error("Could not render pipeline graph", error))

    result = state["verification_result"]
    if isinstance(result, VerificationResult):
        _render_verification(st, result)

    st.subheader("Version History")
    try:
        versions = version_store_factory().history_for_spec(
            _DASHBOARD_SPEC_PATH, newest_first=True
        )
        version_table = bounded_version_history(versions, limit=10)
        if version_table.empty:
            st.info("No dashboard specification versions have been recorded yet.")
        else:
            st.dataframe(version_table, use_container_width=True, hide_index=True)
    except Exception as error:
        st.error(_safe_error("Could not load version history", error))

    st.subheader("Execution History")
    try:
        audits = audit_logger_factory().history(limit=10)
        audit_table = bounded_audit_history(audits, limit=10)
        if audit_table.empty:
            st.info("No audited executions are available yet.")
        else:
            st.dataframe(audit_table, use_container_width=True, hide_index=True)
    except Exception as error:
        st.error(_safe_error("Could not load execution history", error))


def _generate_pipeline(
    st: Any,
    state: Any,
    text: str,
    *,
    parser_factory: Any,
    generator_factory: Any,
    verification_runner: Any,
    version_store_factory: Any,
    audit_logger_factory: Any,
) -> None:
    """Handle one atomic parse, generation, verification, and history action."""
    state["generation_error"] = ""
    state["storage_error"] = ""
    state["parsed_spec"] = None
    state["generated_code"] = ""
    state["verification_result"] = None
    state["generated_spec_text"] = None
    try:
        parsed_spec = parser_factory().parse(text)
    except Exception as error:
        state["generation_error"] = _safe_error(
            "Could not parse the specification", error
        )
        return

    try:
        generated_code = generator_factory().generate_code(parsed_spec)
    except Exception as error:
        state["generation_error"] = _safe_error(
            "Could not generate pipeline code", error
        )
        return

    state["parsed_spec"] = parsed_spec
    state["generated_code"] = generated_code
    state["generated_spec_text"] = text
    try:
        candidate = verification_runner(parsed_spec)
        if not isinstance(candidate, VerificationResult):
            raise TypeError("verification runner returned an invalid result")
        result = VerificationResult(
            status=candidate.status,
            returncode=candidate.returncode,
            stdout=candidate.stdout,
            stderr=candidate.stderr,
            rows_processed=candidate.rows_processed,
            summary=candidate.summary,
        )
    except Exception:
        result = VerificationResult(
            status="error",
            returncode=None,
            stdout="",
            stderr="",
            summary="Verification runner failed.",
        )
    state["verification_result"] = result

    storage_errors: list[str] = []
    try:
        version_store_factory().record(_DASHBOARD_SPEC_PATH, text, parsed_spec)
    except Exception as error:
        storage_errors.append(_safe_error("Could not record version", error))
    try:
        audit_logger_factory().log(
            parsed_spec.name,
            "success" if result.succeeded else "failure",
            result.rows_processed if result.succeeded else 0,
        )
    except Exception as error:
        storage_errors.append(_safe_error("Could not record audit event", error))
    state["storage_error"] = " ".join(storage_errors)
    if result.succeeded:
        st.success("Pipeline generated and verified successfully.")


def _render_verification(st: Any, result: VerificationResult) -> None:
    """Render safe status and allowlisted summary for one verification result."""
    st.subheader("Generated Verification")
    if result.status == "success":
        st.success("Generated pytest verification passed.")
    elif result.status == "timeout":
        st.warning("Generated pytest verification timed out.")
    elif result.status == "failure":
        st.error(f"Generated pytest verification failed (exit {result.returncode}).")
    else:
        st.error("Generated pytest verification could not be prepared or run.")
    st.code(result.summary or "No allowlisted verification summary.", language="text")


def _safe_error(prefix: str, error: Exception) -> str:
    """Return a generic UI error without untrusted exception details."""
    del error
    return f"{prefix}."


if __name__ == "__main__":
    main()
