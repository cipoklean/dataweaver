# Upgrade Phase 3: Security and Compliance

## Objective
Add efficient PII discovery, deterministic masking transforms, and append-only execution auditing so DataWeaver pipelines can reduce exposure of sensitive data and provide a local compliance trail.

## Requirements
### PII Detection
- Create `dataweaver/security/pii_detector.py` with email, phone, SSN, and credit-card patterns.
- Return `column -> list[PII type]` for detected values.
- Ignore nulls and non-string values safely.
- Bound sampled rows per column to avoid materially slowing large pipelines.
- Compile patterns once and avoid catastrophic expressions.

### Masking
- Create `dataweaver/security/masking.py`.
- Implement partial email masking such as `a***@example.com`.
- Implement partial phone masking that preserves the final four digits.
- Support `partial`, `full`, and `hash` strategies.
- Add `mask_pii` transform with non-empty unique `columns` and one supported strategy.
- Preserve nulls and avoid mutating caller-owned DataFrames.
- Use deterministic SHA-256 hashes for the hash strategy.
- Apply type-aware partial masking based on detected PII; provide safe generic fallback masking.

### Audit Logging
- Create `dataweaver/security/audit.py`.
- Append JSON Lines to `~/.dataweaver/audit.log` by default.
- Log spec name, user, UTC timestamp, status, and rows processed for every build attempt.
- Never truncate or delete existing entries.
- Use a lock/atomic append strategy suitable for local concurrent processes.
- Validate entries when reading and support bounded newest-first history.
- Add `dataweaver audit --last N` rendered as a Rich table.
- Never log API keys, full specs, generated code, or dataframe contents.

## Architecture Decisions
- Compile anchored/search regexes as module-level patterns and sample a configurable maximum number of non-null values per column.
- Keep `PIIDetector` stateless apart from sample limits.
- Implement `DataMasker.mask_column` as a copy-returning operation and reuse it in generated runtime and mock oracle semantics.
- Embed lightweight masking helpers in generated standalone scripts rather than importing DataWeaver.
- Resolve strategy behavior deterministically: full uses a constant token; hash uses full SHA-256 hex; partial uses PII-specific formatters.
- Implement audit as append-only JSONL with one complete line per event and injectable path/clock/user resolver.
- Audit CLI build status in `finally`-style logic so success and failure are both captured.

## Test Cases
- Detector finds email, phone, SSN, and credit-card values in separate and shared columns.
- Detector ignores null/non-string values and respects the sample limit.
- Email and phone partial masks match documented output and do not reveal full values.
- Full and hash masking are deterministic; hash does not contain the original value.
- `mask_column` preserves nulls and leaves the input DataFrame unchanged.
- `mask_pii` schema validates all strategies and rejects empty/duplicate columns.
- Generated pipelines execute partial, full, and hash masking.
- Audit appends multiple entries without overwriting prior bytes.
- Audit history honors limits, rejects invalid limits, and tolerates a missing file.
- Every CLI build success and failure writes one safe audit event.
- Audit table displays the requested last N entries and no sensitive payloads.
