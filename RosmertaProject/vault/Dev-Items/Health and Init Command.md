---
FileType: 🚥 Dev Item
Type: Feature
Status: Done
Priority: 🟡
Bucket: workflows
Cycle: "6"
DependsOn: 
StartDate: 2026-12-19
EndDate: 2026-12-19
tags: 
---
> [!info] 2026-12-19: **Done** (started before Cycle 6 opens). `workflows/health.py` plus two read-only commands:
> - **`rosmerta health`:**
>   - checks PostgreSQL, the IB Gateway (reusing `gateway_status`) and an SEC EDGAR request, each with its latency;
>   - shows the refresh's staleness table plus any individual stale tickers;
>   - exit codes: 0 ok, 1 down, 2 stale or warning; `-q` gives one line.
> - **`rosmerta init`:** checks `.env` (values hidden), the DB, the schema against the bundle (parsed at run time, 17 objects), the 4 watchlists, the log dir and the Gateway port, then prints next steps.
>
> 19 tests; suite 632. On prod (12-19): all three services ok, every list fresh, no stale tickers; `init` complete.
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg).

# Summary
A single `health` (and/or `init`) command that answers "is the system ready and how current is my data?" in one shot: is PostgreSQL reachable, is the IB Gateway up at `127.0.0.1:4001`, is EDGAR responding — and, per watchlist, how stale is each ticker's price/fundamentals data. Removes the guesswork before a fetch run and gives a fast daily "am I up to date" check.

# Development Plan
- [x] `health` — check DB connect (`db_config`), IB Gateway socket, EDGAR ping; render a Rich status table (✓/✗ + latency).
- [x] Data-freshness section: per watchlist, last `timestamp` / `period_end` vs now, flag stale tickers.
- [x] Optional `init` — verify schema present (tables/views from `db/init.sql`), create if missing, seed dev watchlists. *(Built read-only: it lists what's missing and prints the command, e.g. `./db/rebuild.sh` or the seed file. It doesn't create or seed anything, in line with the caution rules and `rebuild.sh`'s own empty-DB guard.)*
- [x] Lazy-import heavy deps; `--list` to scope freshness to one watchlist. *(`--lists`)*

# Dependencies
##### Depends on
- Nothing hard; reads `fetch_log` / latest timestamps (nicer once [[Incremental Fetch and Dedup]] lands).
##### Requires
- `db_config.get_db_config()`, IB Gateway, EDGAR.
# Links
##### Relevant Docs
- `db_config.py`, `db/init.sql`, `price_retrival/`, Architecture Vision → `init` / health-check.
##### Prerequisite for
- Trustworthy scheduled workflows (know services are up before running).
