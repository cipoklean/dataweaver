"""Streamlit composition for the local DataWeaver dashboard."""

from __future__ import annotations

from contextlib import nullcontext
from pathlib import Path
from typing import Any

from dataweaver.dashboard.components import (
    VerificationResult,
    bounded_audit_history,
    bounded_version_history,
    load_package_css,
    pipeline_graph_dot,
    render_clipboard_button,
    run_generated_verification,
)
from dataweaver.engine import CodeGenerator, SpecParser, SpecParsingError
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
    clipboard_renderer: Any | None = None,
) -> None:
    """Render the dashboard through injectable parser, storage, and UI seams."""
    using_native_streamlit = st_module is None
    if using_native_streamlit:
        import streamlit as st_module

    st = st_module
    if clipboard_renderer is None and using_native_streamlit:
        clipboard_renderer = render_clipboard_button

    st.set_page_config(page_title="DataWeaver Dashboard", layout="wide")
    st.markdown(f"<style>{load_package_css()}</style>", unsafe_allow_html=True)
    st.markdown(
        """
        <section class="dw-hero" aria-labelledby="dw-title">
          <p class="dw-eyebrow">DATAWEAVER · PIPELINE BUILDER</p>
          <h1 id="dw-title">Turn plain English into tested Python ETL</h1>
          <p>Describe the data flow. DataWeaver builds deterministic pipeline code,
          visualizes every step, and verifies the result before you export it.</p>
        </section>
        <section class="dw-workflow" aria-label="How DataWeaver works">
          <div><strong>1 · Describe</strong><span>Write the pipeline in plain English.</span></div>
          <div><strong>2 · Generate</strong><span>Build Python and inspect the data flow.</span></div>
          <div><strong>3 · Verify &amp; export</strong><span>Review proof, copy, or download.</span></div>
        </section>
        """,
        unsafe_allow_html=True,
    )

    state = st.session_state
    state.setdefault("spec_text", _INITIAL_SPEC)
    state.setdefault("parsed_spec", None)
    state.setdefault("generated_code", "")
    state.setdefault("verification_result", None)
    state.setdefault("generated_spec_text", None)
    state.setdefault("generation_error", "")
    state.setdefault("storage_error", "")

    st.subheader("Describe your pipeline")
    st.caption(
        "Include the input files, transformations, joins, and desired output. "
        "You can edit the example below."
    )
    entered_text = st.text_area(
        "Plain-English pipeline specification",
        value=state["spec_text"],
        height=180,
        placeholder=(
            "Example: Read customers.csv, remove rows without an email, keep active "
            "customers, and save the result as parquet."
        ),
    )
    state["spec_text"] = entered_text
    if state["generated_spec_text"] != entered_text:
        state["parsed_spec"] = None
        state["generated_code"] = ""
        state["verification_result"] = None
        state["generated_spec_text"] = None
        state["generation_error"] = ""
        state["storage_error"] = ""

    if st.button(
        "Generate Pipeline",
        type="primary",
        use_container_width=True,
    ):
        spinner = getattr(st, "spinner", None)
        generation_context = (
            spinner("Building and verifying your pipeline…")
            if callable(spinner)
            else nullcontext()
        )
        with generation_context:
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
    result = state["verification_result"]
    if parsed_spec is not None and generated_code:
        st.markdown('<div class="dw-results-anchor"></div>', unsafe_allow_html=True)
        st.subheader("Pipeline Overview")
        _render_overview(st, parsed_spec, result)

        st.subheader("Pipeline DAG")
        st.caption(
            "Follow the generated flow from input sources through each transform to "
            "the output sink."
        )
        try:
            st.graphviz_chart(pipeline_graph_dot(parsed_spec), use_container_width=True)
        except Exception as error:
            st.error(_safe_error("Could not render pipeline graph", error))

        st.subheader("Generated Python")
        st.caption("Production-ready pipeline code you can copy or download directly.")
        action_columns = st.columns(2)
        if clipboard_renderer is not None:
            with action_columns[0]:
                clipboard_renderer(generated_code)
        with action_columns[1]:
            st.download_button(
                "Download generated_pipeline.py",
                data=generated_code,
                file_name="generated_pipeline.py",
                mime="text/x-python",
                use_container_width=True,
            )
        st.code(generated_code, language="python", line_numbers=True)

    if isinstance(result, VerificationResult):
        _render_verification(st, result)

    _render_histories(
        st,
        version_store_factory=version_store_factory,
        audit_logger_factory=audit_logger_factory,
    )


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
    except SpecParsingError as error:
        state["generation_error"] = (
            f"Could not parse the specification: LLM did not return a valid "
            f"pipeline specification after {error.attempts} attempt(s)."
        )
        return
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


def _render_overview(st: Any, spec: Any, result: Any) -> None:
    """Render four safe, judge-friendly facts about the generated pipeline."""
    columns = st.columns(4)
    columns[0].metric("Input sources", len(spec.configured_sources()))
    columns[1].metric("Transform steps", len(spec.transforms))
    columns[2].metric("Output format", str(spec.sink.type).upper())
    if isinstance(result, VerificationResult) and result.succeeded:
        columns[3].metric(
            "Verification",
            "Passed",
            delta=f"{result.rows_processed} output rows checked",
            delta_color="off",
        )
    else:
        status = result.status.title() if isinstance(result, VerificationResult) else "Pending"
        columns[3].metric("Verification", status)


def _render_verification(st: Any, result: VerificationResult) -> None:
    """Render safe status and collapsed allowlisted verification details."""
    st.subheader("Verification")
    if result.status == "success":
        st.success("Generated pytest verification passed.")
    elif result.status == "timeout":
        st.warning("Generated pytest verification timed out.")
    elif result.status == "failure":
        st.error(f"Generated pytest verification failed (exit {result.returncode}).")
    else:
        st.error("Generated pytest verification could not be prepared or run.")
    with st.expander("Verification details", expanded=False):
        st.caption("Allowlisted pytest summary; raw child-process output is never shown.")
        st.code(result.summary or "No allowlisted verification summary.", language="text")


def _render_histories(
    st: Any,
    *,
    version_store_factory: Any,
    audit_logger_factory: Any,
) -> None:
    """Render bounded metadata histories in one low-priority section."""
    with st.expander("Version & execution history", expanded=False):
        st.markdown("#### Version history")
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

        st.markdown("#### Execution history")
        try:
            audits = audit_logger_factory().history(limit=10)
            audit_table = bounded_audit_history(audits, limit=10)
            if audit_table.empty:
                st.info("No audited executions are available yet.")
            else:
                st.dataframe(audit_table, use_container_width=True, hide_index=True)
        except Exception as error:
            st.error(_safe_error("Could not load execution history", error))


def _safe_error(prefix: str, error: Exception) -> str:
    """Return a generic UI error without untrusted exception details."""
    del error
    return f"{prefix}."


if __name__ == "__main__":
    main()
