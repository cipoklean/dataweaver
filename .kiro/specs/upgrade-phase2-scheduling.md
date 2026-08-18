# Upgrade Phase 2: Pipeline Scheduling

## Objective
Add persistent local cron scheduling for DataWeaver specifications, with CLI commands to create, list, remove, and execute scheduled builds while keeping secrets out of persisted job data.

## Requirements
- Create `dataweaver/scheduler.py`.
- Add a pinned APScheduler dependency.
- Persist jobs in `~/.dataweaver/schedules.json` by default.
- Support `dataweaver schedule SPEC --cron "EXPRESSION"`.
- Support `dataweaver schedule list`.
- Support `dataweaver schedule remove ID`.
- Validate standard five-field cron expressions and return clear errors.
- Assign each job a stable unique ID.
- Store the absolute spec path, cron expression, creation timestamp, and optional output path.
- Never persist API keys or resolved credentials.
- Run the normal DataWeaver build path at each scheduled interval and log success/failure.
- Use atomic writes and create the parent data directory when needed.
- Handle missing/corrupt schedule storage with actionable errors.
- Keep scheduling storage injectable for deterministic tests.

## Architecture Decisions
- Use APScheduler `CronTrigger.from_crontab` for five-field cron validation and execution semantics.
- Separate pure repository operations (`add`, `list`, `remove`) from the long-running scheduler runner.
- Represent jobs as JSON-serializable records and validate records when loading.
- Write updates to a sibling temporary file and replace the target atomically.
- Invoke DataWeaver through an injected build callback in tests and the CLI command path in production.
- Use timezone-aware UTC timestamps for metadata while cron execution follows the local scheduler timezone unless configured later.
- Keep the CLI non-interactive and provide IDs in Rich tables.

## Test Cases
- Valid cron expressions create persisted jobs with unique IDs.
- Invalid field counts, ranges, and tokens are rejected clearly.
- Listing an absent store returns an empty list.
- Listing returns jobs in deterministic creation order.
- Removing an existing job persists the deletion; removing an unknown ID reports an error.
- Corrupt JSON and malformed records are rejected without data loss.
- Atomic writes leave valid JSON.
- A scheduled callback invokes the requested spec and records/logs success.
- Callback failures are logged and do not delete the schedule.
- CLI create/list/remove commands render expected output and exit codes.
- Persisted JSON contains no API key material.
