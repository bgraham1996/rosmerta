---
FileType: 🚥 Dev Item
Type: Chore
Status: Done
Priority: 🟡
Bucket: tech-debt
Cycle: "6"
DependsOn: 
StartDate: 2026-12-18
EndDate: 2026-12-18
tags: 
---
> [!info] 2026-12-18: **Done** (started before Cycle 6 opens). `utils/logs.py` `setup_logging()` sets a stderr console handler (`ROSMERTA_LOG_LEVEL`, `--log-level`, `-v` = DEBUG) and a rotating `rosmerta.log` (5 × 5 MB, at least INFO) in `ROSMERTA_LOG_DIR`. It also holds `ib_insync` at WARNING everywhere, not just in `refresh run`: its INFO lines carry the account number and executions, which the 12-18 benchmarks backfill printed to the console. The `cli` group in `main.py` calls it, with `-v/--verbose`, `--log-level` and `--no-log-file`. So do the `__main__` blocks of the fetchers and refresh scripts. The three in-method `basicConfig` calls are gone. `scheduled.py` reuses `default_log_dir()` and `quiet_loggers()`. An autouse fixture keeps tests out of `~/Library/Logs`. 11 tests in `tests/test_logs.py`; suite 567. Smoke test: `fetch price XLK` logged to console and file with no ib_insync chatter.
> [!info] **2026-12-18: scheduled into [[Cycle 6]]** (bg).

# Summary
Logging is ad-hoc: each fetcher calls `logging.basicConfig(level=INFO)` *inside* a method (`ib_api.py:52`, `edgar_api.py:230`, `trades_api.py:83`), so config depends on import/call order (only the first `basicConfig` wins) and there's no central setup — while `utils/utils/logs.py` is a broken stub. The Roadmap's "Logging library" backlog item. Add one place that configures logging (level, format, console + rotating file), have every module use `logging.getLogger(__name__)`, and drop the scattered `basicConfig` calls.

# Development Plan
- [x] A `setup_logging()` (in `utils/`) configuring root handlers, format, and a log level from env/CLI (`--verbose`).
- [x] Call it once at CLI startup in `main.py`; remove the in-method `basicConfig` calls in the fetchers.
- [x] Rotating file handler + console. *The file goes to `ROSMERTA_LOG_DIR` (`~/Library/Logs/rosmerta/rosmerta.log`), beside `refresh.jsonl`, instead of a repo `logs/`, so there is nothing to gitignore.*
- [ ] ~~Delete or replace the broken `utils/utils/logs.py` stub.~~ *Left in place: the new setup is `utils/logs.py`, and the `utils/utils/` stubs belong to [[Finish Directory Reorg]].*

# Dependencies
##### Depends on
- Overlaps with [[Finish Directory Reorg]] (which flags the broken `utils/utils/` stubs).
##### Requires
- Stdlib `logging` only.
# Links
##### Relevant Docs
- `price_retrival/{ib_api,edgar_api,trades_api}.py` (`basicConfig`), `main.py`, `utils/utils/logs.py`, Roadmap → Logging library.
##### Prerequisite for
- Debuggable scheduled workflows (know what ran and what failed).
