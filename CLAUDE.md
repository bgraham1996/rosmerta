# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working in the **rosmerta**
project. It is self-contained: rosmerta was extracted as a standalone copy, so the wider-workspace
context that used to live in a vault-root `CLAUDE.md` is consolidated below.

## Origin & wider context

Rosmerta originated inside the **Immrama** Obsidian vault, under a `Developer/` directory that
doubles as a [uv](https://docs.astral.sh/uv/) workspace (pinned to Python 3.13). A few things
carried over from that environment that are still worth knowing:

- **Independent uv project.** Rosmerta has its own `pyproject.toml` / `uv.lock` / `.venv` and is
  *not* a member of the parent `Developer/` uv workspace. Run all uv commands from this directory.
- **Its own git repo.** In the vault, each project under `Developer/` (rosmerta, apollo, yemo,
  etc.) was an independent git repository — there was no top-level repo. This extracted copy is
  likewise a self-standing repo.
- **Sibling-project conventions.** A sibling project, `yemo`, defined a `metadata.json`/`project/`
  scaffold pattern intended to track projects and surface them back into Obsidian via `dataview`.
  That explains the untracked `project/` + `metadata.json` scaffolding you may still see here; it
  is not part of the rosmerta CLI itself.
- **Skills.** Vault automation skills (`vault-automation`, `vault-search`) may be bundled under
  `.claude/skills/` in this copy. They are general vault helpers, not rosmerta-specific tooling.

## What this is

Rosmerta is a `click`-based **Stock Analysis & Portfolio Management CLI**. It pulls hourly price
bars and portfolio positions from **Interactive Brokers** (`ib-insync`), fundamentals and
dividends from **SEC EDGAR** (free XBRL API), stores everything in **PostgreSQL**, and exposes a
**Dash** dashboard for visualization. It is an independent uv project (own `pyproject.toml` /
`uv.lock` / `.venv`) — it is *not* a member of the parent `Developer/` uv workspace.

## Environment & running

**Location:** the local checkout is `~/dev/rosmerta_neo` (it moved up from
`~/dev/rosmerta_neo/rosmerta_prod` on 2026-11-18); the GitHub repo is `bgraham1996/rosmerta`. A zsh
alias, `rosmerta`, runs `~/dev/rosmerta_neo/.venv/bin/python ~/dev/rosmerta_neo/main.py`. The
`.venv` has absolute paths baked into its scripts, so if the checkout moves again, rebuild it
(`uv sync` on a fresh `.venv`) and update the alias.

Python 3.13+ (`.python-version`). Run everything through uv from this directory:

```bash
uv sync                          # install/sync deps
uv run main.py --help            # the CLI is a click.group() named `rosmerta`
uv run main.py dashboard         # launch the Dash app (default 127.0.0.1:8050)
uv run main.py dashboard --debug # auto-reload + dev tools
```

`pyproject.toml` declares `[project.scripts] rosmerta = "main:cli"` (since 2026-12-18), so
`uv run rosmerta <command>` works too. The build is hatchling with `dev-mode-dirs = ["."]`: the
flat-layout repo root goes on `sys.path` in an editable install, and nothing is built for
distribution. `--version` reads the `pyproject` version through package metadata, so a `.venv`
from before the change needs one `uv sync`. Configuration template: `.env.example`.

### Configuration (`.env`, read by `db_config.py` and `main.py`)

- `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER` / `DB_PASS` — PostgreSQL connection. `get_db_config()`
  returns a psycopg2-style dict (keys: `host, port, dbname, user, password`), or `None` when
  `no_db=True`. Prod (`rosmerta__prod`) runs **locally on the Mac** (Homebrew PostgreSQL 15 on
  `localhost:5432`, found 2026-12-15). The code defaults (`db_config.py`, `db/rebuild.sh`) are
  `localhost:5432/stocks` as `stock_user` since 2026-12-18; `.env` sets the prod name and user.
  The old LAN box (`10.0.0.1`) is no longer used by rosmerta; old migration/seed comments that
  mention it are historical.
- `email` — required User-Agent for the SEC EDGAR API (SEC mandates a contact email; 10 req/s limit).

Interactive Brokers: a TWS/IB **Gateway** must be reachable at `127.0.0.1:4001`. It is a **live**
login, not paper (checked 2026-12-11 with `gateway status`); nothing in rosmerta places orders.
IBC sets the Gateway's read-only API at every start, so **always connect with `readonly=True`**;
without it the Gateway pops up a "write access" dialog (`tests/test_ib_readonly.py`).
The gateway runs on the Mac (Gateway 10.51 in `~/Applications`), and so does the prod DB (see
Configuration above). The headless setup (IBC, started by hand with `gateway start`; no launch agent since 2026-12-17; credentials only in `~/ibc/config.ini`,
never in the repo) is documented in `ops/ibc/README.md` and `project/design/headless-ib.md`.

## CLI surface (`main.py`)

All commands accept `--no-db` (skip persistence) where persistence applies. The group itself takes
`-v/--verbose`, `--log-level LEVEL` and `--no-log-file`, before the subcommand (see Logging under
Conventions). Command groups:

- `fetch price <TICKER> [-s <date>] [-e <date>]` — OHLCV bars from IB (`--bar-size`, default
  hourly; `'1 day'` too). Without `-s` it continues from the last stored bar at that bar size;
  `-e` defaults to tomorrow. `--no-db` needs `-s`. `--exchange IDEALPRO` fetches an FX pair
  (`fetch price GBPUSD --exchange IDEALPRO`); see the FX note under Database.
- `fetch fundamentals <TICKER> [-s -e]` — financial statements from EDGAR (omit dates for all).
- `fetch dividends <TICKER> [-s -e]` — dividend ex-dates + amounts from IB, derived from daily
  adjusted vs unadjusted closes (default last 10 years; needs IB Gateway).
- `fetch trades [-s -e] [--file X.xml ...]` — executed trades from the IB Flex Web Service
  (query 1571459; no Gateway; `IB_FLEX_TOKEN` / `IB_FLEX_TRADES_QUERY_ID` in `.env`) into
  `transaction`/`trade`, with each trade's commission (`trade.commission`, a positive cost). The
  report's Cash Transactions (dividends, payments in lieu, withholding) go into
  `cash_transaction`. `--file` loads XML saved from a manual portal run instead (no token, no
  throttle). It's for history the Web Service can't serve, since a query covers at most 365
  days. Re-runs are idempotent (`ib_trade_id`; `(source, source_id)`) and fill in missing
  commissions.
  **One SendRequest per ~15 minutes at most**: IB locks the token after repeated attempts.
  Only the soft "could not be generated" throttle is retried. An expired or invalid token, a bad
  query id or a lockout fails at once with the fix in the message (`_FLEX_FATAL_ERRORS`), and
  `refresh run` records the reason. The token expires periodically (last on 2026-12-17); renew it
  in the IB portal and update `IB_FLEX_TOKEN`.
- `portfolio` — current IB positions with P&L (no DB). `portfolio --db [--reconcile] [--as-of
  YYYY-MM-DD]` instead shows the book derived from stored trades (`data_models/portfolio.py`):
  holdings with unrealised P&L, realised by symbol, closed-trade stats, entitled dividends, and
  warnings for unmatched sells and unpriced holdings. `--reconcile` compares the derived quantities
  with live IB positions. `--currency CCY` (default: `ROSMERTA_BASE_CURRENCY`, else USD) adds the
  book in that currency, with P&L split into price and FX effects. With the default USD base the
  book is all-USD, so nothing is added unless you pass e.g. `--currency GBP`.
- `health [--lists core,benchmarks,holdings,fx] [--detail] [--no-gateway] [--no-edgar] [-q]` —
  one read-only readiness check (`workflows/health.py`, since 2026-12-19).
  - Services: PostgreSQL (connect + version), the IB Gateway (the `gateway status` check) and SEC
    EDGAR (one submissions request with the `email` User-Agent).
  - Freshness: the refresh's staleness report (`load_staleness_facts` / `evaluate_staleness`), plus
    each ticker whose last hourly bar is more than 2 weekdays old (`stale_tickers`).
  - Exit codes: 0 = all ok and fresh, 1 = a service down, 2 = services up but a warning or stale
    data. `-q` prints one line for schedulers.
- `init` — read-only setup checklist (`workflows/health.py`). It checks:
  - `.env` variables (never shows values);
  - the DB connection;
  - the schema against the fresh-create bundle, with table and view names parsed from `db/init.sql`
    and `db/create/*.sql` at run time;
  - the `core` / `benchmarks` / `holdings` / `fx` watchlists, the log directory and the Gateway port.

  It prints the commands for anything missing (`cp .env.example .env`, `./db/rebuild.sh` for an
  empty DB, the seed files) and never writes.
- `gateway status [-q]` — read-only Gateway health check (`price_retrival/gateway.py`): port,
  API handshake, server time/skew, paper vs live (account ids never shown). Exit 0 = logged in,
  1 = not running, 2 = running but not logged in (e.g. waiting for 2FA). `-q` prints one line
  for schedulers.
- `gateway stop` / `gateway start [--no-wait] [--timeout]` — stop the headless Gateway (e.g. to
  use IBKR Mobile: one login at a time on a live account) and start it again
  (`price_retrival/gateway_control.py`). Stop uses `launchctl bootout` when the agent is loaded
  (killing the process would read as a crash and launchd would relaunch it), else kills IBC's
  wrapper scripts **before** the JVM, because `ibcstart.sh` relaunches the JVM when it finds an
  autorestart file. Start bootstraps/kickstarts the agent if its plist is installed, else runs
  `~/ibc/gatewaystartmacos.sh -inline` detached (the normal path: the plist was removed on
  2026-12-17 because bg prefers starting it by hand); both mean a full login, so 2FA on the phone.
- `refresh run [--lists core,benchmarks,holdings,fx] [--no-prices] [--no-trades] [--no-fundamentals]` —
  the scheduled refresh
  (`workflows/refresh_data/scheduled.py`). The steps run in order:
  1. **Exactly one** Flex trades attempt; never loop it. It goes first (since 2026-12-29) because
     Flex answers at 22:35 but refused both nights it started after prices (about 22:43). IB's soft
     throttle is a `warning` (the run still exits 0); any other Flex error fails the run.
  2. Gateway pre-flight; prices are skipped, not retried, if it's down.
  3. Incremental prices per list via `update_core.main`, hourly. `fx` gets daily bars as well
     (`LIST_BAR_SIZES`).
  4. **Weekly fundamentals**: when the newest successful EDGAR fetch in `fetch_log` is ≥ 7
     calendar days old, one `bulk_fetch_fundamentals` pass over `core` + `holdings`; otherwise
     "not due". Foreign filers come back `empty` every pass (reported, not an error); the step
     fails only on `error` results or when nothing attempted succeeds.
  5. A staleness check (prices ≤ 2 business days, fundamentals ≤ 14 days, trades step ≤ 4 days).

  Each run appends a JSON line to `~/Library/Logs/rosmerta/refresh.jsonl` (override with
  `ROSMERTA_LOG_DIR`) and exits 0 only if everything succeeded and nothing is stale.
  `refresh status` is the read-only freshness table plus recent runs. launchd runs it on
  weekdays at 22:35 UK (`ops/launchd/`, after a 22:30 `pmset` wake) from the **main checkout**.
- `bulk price|fundamentals|dividends --list <WATCHLIST>` — iterate a watchlist. Supports
  `--dry-run`. `bulk price` without `-s` continues each ticker from its own last stored bar (the
  dry run shows each start); `bulk fundamentals` adds freshness skipping (`--max-age`, `--force`)
  and `--replace [--backup-dir]` (CSV backup, then per-stock delete + re-save of EDGAR rows in one
  transaction; full history only, implies `--force`; a stock that fetches nothing keeps its rows).
- `check gaps [--list core,holdings,benchmarks] [--bar-size] [--detail|--summary] [--no-stale]
  [--repair [--apply] [--max-windows 20]]` — holes in stored bars (`price_retrival/gaps.py`):
  `missing` / `partial` sessions between a stock's first and last bar, and `stale` tails.
  `--repair` alone is a **dry run** that prints the refetch plan. `--repair --apply` checks the
  Gateway first, refetches each window via `bulk_fetch._fetch_single_ticker` (upsert), then
  re-detects and marks each window filled / partly filled / not filled.
- `check fundamentals [--list core,holdings] [--since 2021] [--summary|--detail] [--kind K]
  [--symbol S] [--as-of]` — read-only holes in stored EDGAR fundamentals
  (`price_retrival/fundamentals_check.py`; design `project/design/fundamentals-quality.md`).
  Expected quarters come from each stock's own quarter ends (steps rounded to whole quarters),
  **never the Q1–Q4 labels**, which are wrong for 52/53-week filers until the phase-2 fetcher
  fix. Kinds: `missing_quarter`, `missing_fields` (revenue / net_income / cash_flow / shares /
  eps all-NULL in a quarter), `label_clash`, `stale` (> 135 days), `no_data`, and with
  `--filings` (network, one SEC request per stock) `behind_filings`: a newer 10-Q/10-K is filed
  than stored, because companyfacts lags some combined filers (DUK, PLD, SO, CEG in Dec 2026;
  the filing fallback below now fills them on fetch). Summary is the default; it also prints
  field-group fill rates.
  Tested in `tests/test_fundamentals_check.py` and `tests/test_financials_visibility.py`.
  Also `implausible`: gross profit above revenue, or a Q4 whose revenue is negative or under 15% of
  the other quarters' average.
- `futures continuous ROOT [--bar-size] [--depth 1|2] [--recompute-rolls]` / `futures rolls ROOT
  [--depth] [--bar-size]` — build a continuous series and store its roll schedule, or show the
  stored schedule (see *Continuous series* under Database).
- `check edgar-tags SYMBOL [--column C] [--all]` — which XBRL concepts a company tags per column
  (one EDGAR request): `mapped` (in `XBRL_TAG_MAP`), `component` (inputs to derived columns),
  `candidate` (`CANDIDATE_TAGS`, present but unused). The first stop when a column is empty.
- `score [--lists core,holdings] [--top 25] [--weights value=1,momentum=1,growth=1] [--as-of]
  [--backtest]` — the composite valuation score (`price_models/valuation_score.py`): rank, points
  per pillar, entry context; `--backtest` adds the month-end rank backtest per pillar. Read-only.
- `metrics [--lists core,holdings] [--symbol S] [--sort operating_margin] [--as-of]` — derived
  fundamental metrics per stock, point in time (`price_models/fundamental_metrics.py`).
  Read-only.
- `cluster moves [--as-of] [--k 8] [--weeks 104] [--symbol S]` — stocks that move together, from
  excess weekly returns (● = held); `cluster behaviour [--as-of] [--k] [--method kmeans|ward]` —
  stocks in a similar state today. Read-only (`price_models/clustering.py`).
- `features list` / `features show SET` — registered features, named sets, keys and fingerprint
  (no DB). `features build SET [--as-of] [--start] [--min-coverage] [--out FILE [--force]]` — build
  the matrix; writes only to the file you name (`.csv`, `.csv.gz`; `.parquet` only if `pyarrow` is
  installed, which it isn't on purpose: pandas 3 would switch string storage app-wide).
  `features coverage SET [--by-stock]` — how much of it has values. Read-only connection.
- `model evaluate [--target return|drop] [--threshold 0.08] [--features] [--bars 21] [--first-test 2022-01-01]` — walk-forward test of
  XGBoost beside a linear model and the valuation score (`ml/`). Read-only; about 40 s.
- `model drops [--symbol S] [--threshold 0.08] [--bars 21]` — each open position's chance of touching that
  drop, from volatility alone. Positions come from the stored trades, not the `holdings` watchlist. Read-only.
- `dashboard` — launch Dash.

`main.py` imports fetcher modules lazily *inside* each command so the CLI starts fast and a
missing IB/EDGAR dependency only fails the command that needs it. `_run_bulk_fetch` is the shared
driver for all three bulk subcommands; Rich `Progress`/`Table` render all output. Keep new
commands consistent with this lazy-import + Rich-output style.

## Architecture

### `price_retrival/` — data fetchers (note: directory name is misspelled, keep it)

- `ib_api.py` — `IBStockDataFetcher` context manager; hourly bars in ≤30-day chunks. Its
  `_save_bars_to_db` is now a thin IB adapter that converts the ib-insync DataFrame to candle
  tuples and delegates the upsert to `ohlcv_store.upsert_hourly_bars` (one shared write path).
- `ohlcv_store.py` — **source-agnostic, bar-size-aware** OHLCV candle store, decoupled from any
  vendor. The general path is `upsert_bars(conn, stock_id, candles, bar_size='1 hour')` /
  `read_bars(conn, stock_id, bar_size='1 hour', start, end)`: candles `(ts, o, h, l, c, v)` tuples
  are written into the generalised `price_bars` table keyed by `(stock_id, bar_size, timestamp)`
  (`ON CONFLICT` upsert; de-dups a batch last-wins), and `bar_size` is the IB `barSizeSetting`
  string (`'1 hour'`, `'1 min'`, `'5 mins'`, …) so multiple timeframes coexist for one stock.
  `upsert_hourly_bars` / `read_hourly_bars` are thin `bar_size='1 hour'` wrappers kept for
  back-compat. Any source (IB, synthetic, third-party) writes candles through here. The
  `_execute_values` module symbol is the test seam (monkeypatched to model ON CONFLICT against
  the FakeDB).
- `futures.py` — futures registry & navigation for the "contracts-as-stocks" model.
  `get_or_create_root` / `register_contract` idempotently upsert a root (`sec_type='FUTROOT'`) and
  its contracts (`sec_type='FUT'`, `parent_stock_id` → root) via `ON CONFLICT (symbol)`, storing
  the **normalised** symbol (`ESZ26`, never IB's `localSymbol ESZ6`) plus `expiry`/`multiplier`/
  `ib_con_id`. `get_child_contracts(conn, root_symbol)` is the root→children navigation (ordered
  by expiry) — the only model function built now; front-month/roll/aggregation are deferred.
- `edgar_api.py` — `EdgarFundamentalsFetcher`; `XBRL_TAG_MAP` maps DB columns to ordered lists of
  US-GAAP XBRL tags (companies use different tags for the same concept — first match wins).
  Since 2026-12-18 (design `fundamentals-quality.md` D2/D3; prod reloaded the same day with
  `bulk fundamentals --list core|holdings --replace`, which deletes and re-saves each stock's EDGAR
  rows in one transaction after a CSV backup to `db_exports/`; use it after any fetcher change
  that alters labels, since a plain upsert would keep the old rows):
  - **Labels:** period ends in the first 10 days of a month are labelled as the previous month's
    end (`snap_month_end`), so 52/53-week filers (JNJ, KO, NVDA, …) get the right Q1–Q4 and fiscal
    year. The stored `period_end` stays the real date.
  - **Year-to-date de-cumulation:** 6/9-month facts are kept, and within one start date Q2 = H1 − Q1,
    Q3 = 9M − H1 (reported quarters win; EPS never). Q4 still derives as FY − (Q1+Q2+Q3). This
    fills quarterly cash flow, which 10-Qs only report year-to-date. Single quarters run up to
    125 days (17-week quarters). Tested in `tests/test_edgar_quarters.py`.
  - V's EPS and share counts are per share class (dimensioned) and absent from companyfacts, so
    V stays without them.
  Since 2026-12-18 (design `financials-coverage.md`; prod reloaded the same day after a
  `pg_dump`):
  - **Derived columns** come from `COMPONENT_TAGS` (fetched, never stored) through
    `derive_fields`:
    - `total_liabilities` = `Liabilities`, else liabilities-and-equity − equity incl. NCI. The
      old fallback stored total assets for 31 stocks.
    - `total_debt` = total borrowings (`total_debt_from`): LTD incl. current maturities (or
      noncurrent + current) + short-term borrowings (else commercial paper). `DebtCurrent` or
      the combined amount win when tagged. Leases are excluded.
    - `gross_profit` = revenue − a cost line that includes D&A, when GrossProfit isn't tagged.
      Since 2026-12-23 (D10) the **largest** cost tag wins (`LARGEST_WINS`), a fiscal year never
      mixes tagged and derived figures that disagree (`settle_gross_profit`), Q4 is worked out from
      costs when it would mix them, and a figure above revenue is left empty.
  - **Revenue:** `RevenuesNetOfInterestExpense` is first for revenue, so brokers and banks get
    net revenues. IBKR stored commissions only before; MS had none.
  - **One basis per fiscal year** (`price_retrival/edgar_basis.py`, since 2026-12-27, D11). Before
    extraction, `one_basis` picks the newest coherent version of each restated year, judged by revenue,
    so the derived Q4 is real. Costs never restated to match go empty.
    - **FY rows keep the latest restated figures**, so a year's quarters may not add up to its FY row.
      For growth at a fiscal year end use `market_comparison.growth_pair`, not the TTM sums.
    - `last_basis_report` lists the years it touched; `settle_basis = False` turns it off.
    - Tested in `tests/test_edgar_basis.py`.
  - **Coverage tools:** `CANDIDATE_TAGS` + `tag_coverage` back `check edgar-tags`, and
    `latest_periodic_filing` (submissions API) backs `check fundamentals --filings`.
  - **Filing fallback** (`price_retrival/edgar_filings.py`, since 2026-12-19). When companyfacts'
    newest periodic period is more than 20 days behind the newest 10-Q/10-K in the submissions
    API, `get_fundamentals` reads each newer filing's extracted XBRL instance (`*_htm.xml`).
    - What it reads: us-gaap/dei facts from undimensioned contexts only; the most precise copy
      wins when a fact repeats.
    - How it's used: the facts are merged in companyfacts' own shape before the normal pipeline,
      so rows stay `source = 'edgar'`. It matches companyfacts exactly on AAPL's 10-K (461/461
      facts) and KO's 10-Q (632/632).
    - On by default (`fill_from_filings`): it costs one submissions request per stock, plus an
      index and an instance per missing filing. `tests/conftest.py` turns it off for the suite.
    - It filled DUK, PLD and SO (Q2 + Q3 2026) and CEG (Q3) on 2026-12-19.
- `dividends_api.py` — `get_dividends(...)` fetches from `IBDividendsFetcher`, which pulls daily
  `TRADES` and `ADJUSTED_LAST` bars and derives ex-dates + cash amounts with the pure
  `derive_dividends_from_bars` (`source='ib_adjusted'`; no pay/declaration dates). IB's
  fundamentals feed is refused for this account (error 10358). Each store replaces the ticker's
  earlier `ib_adjusted` rows in the fetched window; tickers with records join the `dividends`
  watchlist. `EdgarDividendsFetcher` is cross-check only (EDGAR gives period totals, not payments)
  and is never stored. Dividends actually *received* come from Flex Cash Transactions (not built).
- `price_basis.py` — catches a **split or spin-off** (since 2026-12-23). IB then rescales a stock's
  whole history, but an incremental fetch brings only new bars, which left a false 82% crash in CTVA.
  - Every fetch re-reads its last stored day, so `get_hourly_bars` compares those bars before
    saving (`basis_factor`: one steady ratio more than 0.5% off). No extra IB requests.
  - On a mismatch it refetches the whole history, backs the old bars up to
    `<log dir>/price_basis/*.csv`, and replaces them in one transaction.
  - If the refetch covers under 98% of stored bars it raises and saves **nothing**, so the next run
    still sees the mismatch.
  - Reported in `FetchResult.rebase`, the notes column and the refresh's `prices` step. Dividends
    stored before the event need a refetch too. FX is skipped; futures use another path.
  - Tested in `tests/test_price_basis.py`.
- `gaps.py` — the price-gap detector behind `check gaps`. Sessions come from the **stored data**,
  not a holiday calendar. A New York day is a session when ≥ 50% of the usual number of stored
  equities have bars (rolling 21-day median). Its expected bar count is that day's most common
  count, which covers holidays and 4-bar half-days. The blind spot is a day missing for every
  stock.
  - Detection: `load_reference_days` / `load_stock_days` read; `sessions` → `find_gaps` →
    `plan_repairs` are pure.
  - Rules: a stock's short first day isn't flagged (IPOs open mid-session), and days before
    its first bar never count.
  - Repair: `repair(plan, fetch, recheck)` takes an injected fetcher. Stale tails are left to the
    refresh.
  - Tested in `tests/test_gaps.py`.
- `bulk_fetch.py` — watchlist resolution (`get_watchlist_tickers`, `get_available_lists`),
  freshness (`get_last_fetch_times`), the incremental price windows shared with `update_core`
  (`incremental_starts`, `get_last_bar_times`, `tomorrow`, `default_start_for`), and
  `bulk_fetch_{prices,fundamentals,dividends}`. Watchlist tickers are de-duplicated by symbol. Each
  returns a list of `FetchResult` (`status` ∈ `success`/`empty`/`skipped`/`error`; `error` holds
  the failure or skip reason, `source` where a successful dividend fetch came from, and `note`
  the Notes-column text). **Bulk price
  fetching opens a fresh IB connection per ticker** (`_fetch_single_ticker`) for isolation.
  - **`empty` means IB answered with no bars; every failure is `error`** (since 2026-12-28).
    `get_hourly_bars` still returns None for both, and sets `last_error` / `connection_lost`.
    A connection lost part way through saves nothing, so no hole is left behind.
  - `update_core.main` (the refresh) waits up to 2 minutes for a lost Gateway, then refetches the
    dropped tickers once (its nightly restart at 23:45 takes ~30 s). `bulk price` only reports them.
  - Tested in `tests/test_lost_connection.py`.

### `data_models/` — analysis layer (separate from fetchers)

`Asset` and `Market` live in `data_models/__init__.py` (it was the root `data_models.py` until
2026-12-08), so `from data_models import Asset, Market` is unchanged. The package also holds
placeholder modules for planned work (`time_periods.py`, `technical_events.py`, `main.py`) —
empty stubs are intentional.

- `Asset(conn, ticker, start_date, end_date, timeframe='hourly')` — reads price/dividend/
  fundamental data already in the DB and computes stats, growth, volume-by-price levels, and
  indicators. Heavily **lazy-cached** via `self._*_cache` fields; mutating methods set the cache
  and `clear_*` resets it. Dates are passed as `'%Y-%m-%d %H:%M:%S'` strings and treated as UTC.
- `Market(conn, start_date, end_date, stock_list='core', timeframe='hourly')` — a collection of
  `Asset`s drawn from a watchlist; builds cross-sectional panels (`get_panel(field)`) and market
  stats. Workflow: `seed_assets()` → `populate_assets()` → `get_panel()` / `get_market_stats()`.
  Indicators apply across the whole market via `add_indicators(conn, Indicator(...))` (each asset
  gets its own copy), or a whole family at once via `add_indicator_family(conn, name, param,
  values, **fixed)` / `add_indicator_range(conn, name, param, start, stop, step)`. Their
  cross-sectional (timestamp × symbol) result is read back with
  `get_indicator_panel(conn, name, **params)` — single-Series indicators only. Argument order is
  conn first everywhere: `Asset.add_indicator(conn, indicator, source=)`. The legacy
  `(indicator, conn)` order is still accepted.

`utils/bars.py` holds the OHLCV resampling used by `Asset` for `daily`/`weekly`/`monthly`
timeframes (`RESAMPLE_RULES`, `resample_ohlcv`, `OHLCV_AGG`).

**Trading days** (since 2026-12-19, design `cross-currency.md` D7/D8):
- `SESSION_RULES` give each `sec_type` its day:
  - `STK`: the New York date;
  - `CASH`: New York + 7 h, so the FX day rolls at 17:00 NY;
  - futures: Chicago + 7 h, rolling at 17:00 CT.
- `session_day` / `session_date` / `session_day_sql` apply the rule.
- `bars_per_day(timeframe, sec_type, exchange)` counts bars in a session: stocks 8 hourly (the long-standing
  convention), futures 23 (Eurex 21, ICE 20), FX 24. `Asset.get_offset_growth` uses it.
- `Asset.get_daily_closes` groups intraday bars by session too (since 2026-12-29). A futures root
  (`ES`) raises, pointing to `ES.c1`; an empty load logs which bar sizes are stored.
- `resample_ohlcv(…, sec_type=)` labels bars with their trading day before binning, so weekly
  and monthly bars group whole sessions. `Asset` passes its row's `sec_type`.
- The daily-close SQL in `dividend_analysis` and the futures roll (`continuous._daily_volume` /
  `_find_roll_ts`) use the same rule.
- Checked on prod 2026-12-19:
  - equities are unchanged (161,790 daily closes identical);
  - FX daily-from-hourly matches IB's daily bars within 0.0002 on 98.6% of days (55% with the
    UTC day);
  - ES rolls now land at the 17:00 CT session open instead of UTC midnight.

### `data_models/fx.py` — exchange rates (read-only)

`load_fx_closes(conn, bar_size='1 day')` gives the wide closes of every `CASH` pair (UTC
timestamp × symbol). `fx_rate(closes, base, quote)` gives units of `quote` per `base`: the
stored pair, else its inverse, else a cross through a currency both share (missing legs stay
NaN). `convert(amounts, closes, from_ccy, to_ccy)` applies the rate in force at each timestamp.
Since 2026-12-19 (design `cross-currency.md`):
- `base_currency()` reads `ROSMERTA_BASE_CURRENCY` (default `USD` since bg's call on
  2026-12-19; set `GBP` to see the book in sterling).
- `rate_series(hourly, daily, from, to)` gives one rate series: hourly where stored, else daily
  closes counted from 22:00 UTC on their date.
- `rate_at(series, times)` gives the rate in force at each time, NaN if more than 7 days stale.

Conversion happens at analysis time only; stored data stays in its own currency. Tested in
`tests/test_fx.py` and `tests/test_portfolio_base.py`.

### `data_models/futures.py` — futures contracts (read-only)

**Markets** (`price_retrival/futures.py` `MARKETS`, since 2026-12-29): `ES`, `NQ`, `YM` (CBOT), `FESX` (Euro Stoxx 50,
IB's `ESTX50`) and `FTSE` (IB's `Z`). Our root is what's stored; `market_for(root)` gives IB's symbol, exchange, currency,
trading class and real multiplier. Add a market there. All five are stored since 2026-12-29: ES at one minute and hourly,
the rest hourly from November 2024 (`FTSE.c1` is thin before 10 December 2024). The `futures` watchlist holds the five
`.c1` series. Update by hand with `update_futures.main(('NQ', 'YM', 'FESX', 'FTSE'))`; the nightly refresh doesn't.
Prices are in each market's own currency, so compare returns.

Since 2026-12-29 (design `futures-analysis.md` D6): `contracts(conn, 'ES')` (expiry, multiplier, first and
last bar), `rolls(conn, 'ES.c1')`, and `active_contract(conn, 'ES', as_of)`, the contract `.c1` was following.
- That follows volume; `price_retrival.futures.get_front_contract` is the nearest expiry. They differ in the
  days before an expiry. It returns `None` with a warning when the stored schedule can't say.
- `Asset` carries `root`, `expiry`, `multiplier` and `is_adjusted` (`None` / `False` for non-futures).
  `.c1` prices are adjusted: use them for returns, and a single contract for real price levels.
- Tested in `tests/test_futures_analysis.py`.

### `dividend_analysis.py` — dividend metrics (read-only)

Backs the dividend dashboard view. `load_watchlist_data(conn, list_name)` runs one query per
table for a whole watchlist (members, dividends, fundamentals, and **daily closes reduced from
hourly bars in SQL** on the UTC day) and caches the result in-process for 15 minutes
(`clear_cache()` after a refresh). `compute_metrics(data, as_of=None)` returns one row per payer
(`METRIC_COLUMNS`): TTM/forward yield, 3y/5y/max growth, no-cut and growth streaks, payout ratio
(GAAP diluted EPS), FCF coverage, 5-year yield range and percentile, estimated next ex-date,
specials, and `stopped`/`variable` flags. `as_of` defaults to the latest close in the data, so
yields stay consistent when prod prices lag. Everything below the loaders is a pure function on
DataFrames. Two rules worth knowing: only `regular` dividends count towards yield and growth,
and growth/streaks use a **year-end run rate** (last *n* payments up to 31 Dec), not calendar
totals, so a December payment slipping into January isn't read as a cut.

### `price_models/` — price models and market comparison (read-only)

The modules below live in the `price_models/` package (moved from the repo root on
2026-12-15); import them as `from price_models import market_comparison as mc`, etc.

#### `price_models/market_comparison.py` — benchmarks and peer averages

The "market" side of market-vs-asset comparison (design: `project/design/price-models.md`).
Same two layers as `dividend_analysis`: `load_comparison_data(conn, list_name='core')` loads
members, daily closes, benchmark-ETF closes, `industry`/`sector` tags and fundamentals (reusing
`dividend_analysis` loaders; 15-minute cache, `clear_cache()`), and everything else is a pure
function on DataFrames. Benchmark ETFs live in their own **`benchmarks` watchlist, never
`core`**: SPY and XLV (seeded in prod 2026-12-11), plus the other ten SPDR sector ETFs (XLK XLF XLE
XLI XLB XLU XLP XLY XLRE XLC, seeded 2026-12-18; `SECTOR_ETFS` maps each `sector` tag to its ETF).
Seed: `db/db_scripts/seeds/benchmarks_watchlist.sql`; refresh with `bulk price --list benchmarks`. Averages (`average_returns`: `equal` / `median` / `cap`, cap
weights from the *previous* day's market cap with shares counted after a filing lag) are taken
per day over members that have a return, so short-history stocks join when their data starts.
`resolve_peer_groups` picks industry → sector → universe (a group needs ≥ `MIN_GROUP_SIZE` = 5
members) and peer averages always leave the stock itself out. `benchmark_returns` /
`benchmark_indices` give every benchmark side by side; `stock_vs_benchmarks` gives one stock
beside `CORE_BENCHMARKS` (SPY, XLV), its own sector ETF (`sector_etf_for`), the universe and its
peers. The other sector ETFs are left out so the Stock tab chart stays readable. `suspect_moves` lists implausible single-day moves
(nothing is filtered silently). Tested in `tests/test_market_comparison.py`.

The "asset" side lives in the same module: `relative_metrics(data, benchmark='universe'|'peers'|
'SPY'|…, as_of=None)` returns one row per stock (`RELATIVE_COLUMNS`): excess return over
1m/3m/6m/1y/3y (`window_return` is half-open `(start, as_of]` and NaN when the history doesn't
cover the window), 1-year relative-strength percentile, and beta / annualised alpha /
correlation / R² / volatility ratio / up-down capture from **weekly** returns over 2 years
(NaN under 52 weeks), drawdowns vs the benchmark, plus `*_rank` cross-sectional percentiles.
Series helpers for charts: `relative_strength`, `rolling_beta`. `as_of` defaults to the latest
close. Tested in `tests/test_relative_metrics.py`.

Valuation multiples (same module): `ttm_table(fundamentals)` builds TTM revenue / net income / FCF
per period end. It **ignores the Q1–Q4 labels** and matches quarters by `period_end`; when four
consecutive quarters aren't all present, it falls back to annual, then annual + quarters since −
the same quarters a year earlier. (The labels used to be wrong for 52/53-week filers and Q2–Q4
cash flow was empty; both were fixed in the fetcher and prod reloaded on 2026-12-18, so the
fallback is now a safety net, kept on purpose.)
`known_from` applies the D7 filing lag (45 days; 75 for FY and FY-coincident Q4).
`asof_panel` makes any fundamentals column point-in-time (newest period wins, max age 450
days). `multiples_panels(data)` gives daily `pe`/`ps`/`pfcf`/`pb`/`ev_sales` (NaN for non-positive
denominators) and `earnings_yield`/`fcf_yield`; `multiples_snapshot(data, as_of)` gives one row
per stock vs its peer median (leave-one-out, ≥ 3 values) and its own 5-year history;
`multiple_history` is for charts. Tested in `tests/test_valuation_multiples.py`.
Share counts go through `clean_shares` first. Stored counts mix split bases while IB prices are
split-adjusted: GOOGL's Q1-2022 row is pre-split, and NVDA's 2021 rows predate its 10:1 split.
`clean_shares` rescales earlier rows at jumps matching a split ratio and drops placeholders
(< 1M, e.g. GEHC/VTRS rows of exactly 100) and counts > 3× off the stock's median. Test fixtures
using unit-scale share counts must request the `unit_scale_shares` fixture.

#### `price_models/price_stats.py` — goals-oriented price stats

Pure functions on daily closes (the 2026-04-24 "goals, not just features" ask):
- `stock_stats(closes, as_of)` gives `STAT_COLUMNS`: the 52-week high/low/average and position
  in range (needs 350+ days of history); YTD return from the previous year's last close, with
  YTD high and low; average absolute weekly and monthly moves and share of up weeks over a year;
  annualised volatility over 1m/3m/1y, plus the 3-month figure's percentile vs its own 5 years;
  drawdown from the highest close and max drawdown over a year; the 20-trading-day move
  distribution over 5 years (formalising `workflows/macro_stats/running_20d_returns`, which is
  left as is); and whether the price is above its 200-day average.
- `stats_table(panel)` adds `<col>_rank` percentiles; `breadth(table)` gives watchlist goal
  numbers (near 52w high/low, above 200d, up YTD, medians); `with_dividend_stats` joins
  `dividend_analysis` metrics.

`Asset.get_daily_closes` / `Asset.get_price_stats` and `Market.get_stats_table` (breadth in
`.attrs['breadth']`) wrap it for the analysis classes. These need `get_prices` /
`populate_assets` first, and a daily or finer timeframe. The Market vs Asset view's **Stats** tab
shows the table under a breadth strip. Tested in `tests/test_price_stats.py`.

#### `price_models/fair_value.py` — fair-value price model

Builds on `market_comparison`. Each of six methods gives an implied price = price × reference
multiple ÷ current multiple, for P/E, P/S and P/FCF against (a) the leave-one-out peer median,
only when the peer group is a real industry/sector (not the universe fallback), and (b) the stock's
own trailing 5-year median. The DCF is deferred (design D5). `fair_value_panels(data)` gives the
daily band (`low`/`mid`/`high` = IQR and median of valid methods, needing ≥ 2 methods from
≥ 2 different multiples) and `upside`; `fair_value_snapshot(data, as_of)` gives one row per
stock; `fair_value_history` is for charts. All inputs are point-in-time, so
`fair_value_backtest` (month-end ranks by upside, bar-count forward returns minus the
cross-section mean, quintiles + Spearman IC) is look-ahead-free. **On prod 2020–2026 it found no
edge** (IC ≈ 0 at 1/3 months, slightly negative at 6), so treat the band as valuation context, not
a timing signal. Tested in `tests/test_fair_value.py`.

#### `price_models/price_ranges.py` — price-movement range model

Statistical, no ML (design D6). `range_snapshot(data, as_of, benchmark='SPY')` returns one row per
stock (`RANGE_COLUMNS`):
- 1m/3m/6m p10–p90 prices from a seeded moving-block bootstrap (4-week blocks) of the last 156
  weekly returns. Not demeaned, so the centre carries past drift; read the width.
- `stretch_50/200`: log distance from the moving average in units of σ_daily(prev. close) ×
  √(n/3), with its own 5-year percentile.
- `market_share_3m`: 1 − (residual width ÷ total width)², with residuals = stock − β × benchmark.
- `calibration_3m`: share of past 3-month outcomes inside a 10–90 band built only from earlier
  data. On prod it averaged 0.795.

`range_cone` gives dated percentile paths for charts. Tested in `tests/test_price_ranges.py`.

#### `price_models/valuation_score.py` — composite valuation score

Design: `project/design/valuation-model.md` (bg's answers 2026-12-17). One 0–100 score per stock
over `core` + `holdings` (`load_universe` → `market_comparison.combine_comparison_data`, with a
`lists` column). Three **equally weighted** pillars (`PILLARS`), each the mean of its factors'
percentile ranks:
- **value**: fair-value upside, plus cheapness vs peers and vs own 5-year history. Each multiple
  is ranked separately, then averaged. Peers count only for real industry/sector groups.
- **momentum**: 6m and 1y excess return vs the leave-one-out universe. It's vectorised, and a test
  pins it to `relative_metrics`.
- **growth**: TTM revenue growth, EPS change scaled by |prior| (so loss → profit ranks high), and
  FCF margin. These come from `growth_table` over `ttm_table`.

Missing data is never filled. Weights renormalise over the pillars present. A stock needs the
value pillar and ≥ 60% of the weight, or it's unscored (foreign filers; also V, which lacks
`shares_outstanding`). `<pillar>_points` sum to `score`. Stretch-200 percentile (`entry`) and
band position are context only. `score_backtest` runs `price_models/backtest.rank_backtest`
(shared with `fair_value_backtest`) per pillar. On prod 2020–2026 only momentum showed an
edge (IC ≈ 0.06 at 63 bars, t ≈ 2.6); value was slightly negative and the composite ≈ 0.025.
Weights are a decision, not fitted. Tested in `tests/test_valuation_score.py`.

#### `price_models/sector_moves.py` — sector moves (model for the sector view)

The model behind the `sector_moves` dashboard view (Cycle 6). Pure functions
on `ComparisonData`, grouped by the `sector` tag (a stock with several takes the alphabetically
first; no tag → `untagged`). Periods `1d / 1w / 1m / 3m / ytd / 1y` use `window_return` over
`(start, as_of]`.
- `sector_table(data, period, method, as_of)` gives one row per sector (`SECTOR_COLUMNS`): return,
  start weight, **contribution**, breadth, best/worst member, the SPDR ETF's return and the gap
  to it, and a `small` flag (< 3 members; flagged, never hidden).
- Contributions treat the period as buy-and-hold with weights fixed at the start (`equal`, or
  `cap` from the start-day market cap, which leaves out members with no known cap; see
  `n_weighted`). They sum exactly to `.attrs['universe_return']`, which differs slightly from
  compounding the daily-rebalanced universe index. `median` gives returns only.
- `member_moves` is the drill-down. `sector_period_matrix` (sector × period, plus a `universe`
  row) is for the heatmap. `sector_index_lines` gives rebased daily lines, ours or the ETFs
  (`etfs=True`, labelled by sector, plus SPY as `market`).

Tested in `tests/test_sector_moves.py`.

#### `price_models/fundamental_metrics.py` — derived fundamental metrics (read-only)

Design: `project/design/financials-coverage.md` D8. Read time, never stored.
- `metrics_table(fundamentals)` works over `ttm_table(…, FLOW_FIELDS, STOCK_FIELDS)` (the extra
  fields include gross profit, operating income, OCF and total assets). It gives:
  - TTM gross / operating / net / FCF margin (NaN unless revenue > 0);
  - ROE and ROA on the average of the period-end and year-earlier balance;
  - `net_debt` (total borrowings − cash) and `net_debt_to_op_income` (operating income stands
    in for EBITDA);
  - `ocf_to_net_income`;
  - YoY `revenue_growth` and `op_income_growth` (change ÷ |prior|).
- `metrics_snapshot(data, as_of)` is point in time with `<metric>_rank` percentiles. The
  `rosmerta metrics` CLI shows it.
- Not part of the valuation score. Tested in `tests/test_fundamental_metrics.py`.

#### `price_models/clustering.py` — clustering (exploratory, read-only)

- `cluster_moves(returns, k=8)`: Ward on the excess-return correlation matrix of 104 weekly returns.
  On prod its groups beat same-sector pairs out of sample (0.18 vs 0.13 average excess correlation
  over the next 26 weeks, six dates). Use this one for concentration and diversification.
- `cluster(features, k=None, method=, groups=)`: k-means or Ward on the `price-ranked` feature set
  (the 23 price features, ranked). Weak and short-lived groups (silhouette ≈ 0.23; about a third
  the same a month apart), so read it as a snapshot. Stocks missing a feature are dropped and
  reported, never filled.
- `report(source, mode, k=)` builds everything the CLI and the Clusters view show.
- `comovement` scores any grouping against sectors. Tested in `tests/test_clustering.py`.

### `data_models/portfolio.py` — portfolio analytics (read-only)

Design: `project/design/portfolio-analytics.md`, applied with its recommended defaults. `trade` is
the source of truth and positions are derived each run; nothing is written to `position`.
- `fifo_match(trades, opening_lots=None)` → `(open_lots, closed, unmatched)`. FIFO per symbol in
  `(dt, trade_id)` order. Long-only: a sell with no earlier buy goes to `unmatched` and is never
  invented. Shares with no buy row at all (transfers in from another broker) come
  from the **`opening_lot`** table, which `Portfolio.get_opening_lots` reads as synthetic BUYs at
  `as_of` with no fee. Lot figures are personal: insert them in the DB (template in
  `migrations/add_opening_lot.sql`), never commit them. **This repo is public**: keep personal
  portfolio figures (P&L, dividends, fees, cost basis, position sizes, trade prices) out of
  docs, board notes, tests and commit messages.
- `attach_dividends` adds *entitled* income from `dividends` (`ib_adjusted`): shares held at the
  close before each ex-date × amount. Buying on the ex-date isn't entitled; selling on it is.
- `holdings` gives NaN unrealised plus a `price_missing` flag when a symbol has no bars, never 0.
  It uses the latest `1 hour` close at or before `as_of`.
- `realized_summary`, `performance_stats`, and `reconcile` (derived vs live IB quantities).

`Portfolio(conn, as_of=None)` wraps it, lazy-cached like `Asset`/`Market`, with `get_lots`,
`get_holdings`, `get_closed_positions`, `get_unmatched`, `get_dividend_events`, `realized_pl(by=)`,
`unrealized_pl`, `get_performance_stats` and `summary`. Phase 3 (2026-12-18) added fees and
received dividends:
- **Fees:** `trade.commission` is spread per share through FIFO. Each closed slice has `fees` (its
  share of the buy and sell commissions) and `realized_net`, and each open lot keeps its buy fees.
  Price P&L columns stay gross. An unknown commission gives NaN fees, never 0, and `summary`
  counts them in `fees_missing`.
- **Dividends:** `dividends_received` / `get_dividends_received` give the cash per symbol from
  `cash_transaction`: received, withholding, net, beside the entitled figure. The difference
  shows payments after `as_of` or holdings the trades don't explain.

**Base currency** (2026-12-19, design `cross-currency.md`):
- `Portfolio(conn, as_of, base='GBP')` adds `get_lots_base`, `get_holdings_base`, `get_cash_base`
  and `base_summary`, built on the pure functions `lots_in_base`, `closed_in_base`,
  `holdings_in_base` and `cash_in_base`.
- Rates: a buy converts at the rate at the trade, a sell at the rate at the sale, a holding at the
  rate at its price's timestamp, cash at the pay date.
- Split: `price_effect` (qty × price move × exit/today rate) + `fx_effect` (qty × entry price ×
  rate change) = base P&L exactly.
- Closed slices now keep `open_fees` / `close_fees`, so each converts at its own rate.
- A missing rate gives NaN and a `rate_missing` flag, never 1.0. The native view is unchanged.

Tested in `tests/test_portfolio.py`, `tests/test_portfolio_phase3.py` and
`tests/test_portfolio_base.py`.

### `indicators.py` — indicator registry

Indicators register via the `@register("name")` decorator into `_REGISTRY`; `Indicator(name,
**params)` wraps a registered function with a cache and a `key` (name + sorted params). `Asset`
consumes these through `add_indicator` / `get_indicator`. `Indicator(...)` checks its
parameters against the function's signature when constructed (`check_params`): an unknown or
missing parameter raises `TypeError` listing the valid ones. `indicator_params(name)` lists them.
Built-ins: `sma, ema, ema_arb, rsi, rsi_ema_cross, macd, bollinger, atr, stochastic, adx, obv, vwap`
plus the forward-looking family; `docs/indicators.md` is the catalog. Add a new indicator by
writing a `@register`-decorated function — no other wiring. Declare what differs from the defaults:
`inputs="ohlcv"`, `outputs=(…)` for a DataFrame result, **`lookahead=True` if it reads future bars**
(the feature bridge refuses those), and bump `version` when its maths changes. `indicator_info(name)`
reads them back.

### `features/` — feature sets for ML (read-only, being built)

Design and build plan: `project/design/feature-sets.md`. Phases 1–4 are built (2026-12-23):
the registry and specs (`registry.py`), the data layer and builder (`data.py`, `build.py`), and the
v1 features (`price.py`, `relative.py`, `fundamental.py`) with the 41-column `v1` set (`sets.py`; `price-ranked` is its 23 price features, ranked).
The CLI is `rosmerta features …`. - `@feature(name, inputs=, scope=, version=)` registers a function; `Feature(name, timeframe,
  **params)` pins it. The `key` (`ret(bars=21)@daily`) is its identity and column name, with
  defaults written in. `.rank()` / `.zscore()` add a cross-sectional transform.
- `Feature.indicator(name, timeframe, column=, **params)` bridges any indicator and raises on
  `lookahead` ones.
- `FeatureSet` combines with `+` / `-`; `family` / `indicator_family` expand lists and ranges.
  `register_set` names one and fixes `rows` / `universe` (default daily, `core+holdings`).
  `fingerprint` hashes keys and versions, not `rows` / `universe`.
- `build(conn, set, as_of=, start=, min_coverage=, source=)` → `(matrix, coverage)`: one row per
  (date, symbol) that traded, one column per key, NaN never filled. A weekly or monthly value
  shows only once its period has completed.
- `load_source(conn, "core+holdings")` loads once and is reusable through `source=`; OHLCV and
  hourly bars load only when a feature asks. `UniverseSource.cut(t)` is the data as known at *t*.
- Series features run on each stock's **own bars** (missing days left out) and must return one value
  per bar; panel features get date × symbol frames.
- **Every registered feature must be in a registered set**: `tests/test_feature_build.py` checks
  each for look-ahead (full history vs history cut at *t*) and fails if one isn't covered.
- Features reuse the snapshot models' maths (`price_stats`, `price_ranges`, `market_comparison`,
  `fundamental_metrics`); `tests/test_feature_v1.py` pins them to each other. Value and quality
  features read the shared `multiples` / `metrics` inputs, so add one there, not by hand.
- `timeframes=` on `@feature` limits where a feature's maths is valid. Window parameters are `bars`.
- Not point in time: watchlist membership and tags are today's, so there is survivorship bias.
- **Targets** (`targets.py`, since 2026-12-27) read the future and are kept apart: a `FeatureSet` refuses a
  `Target`. `Target(name, timeframe, bars=)` counts bars *t*+1 … *t*+`bars` from *t*'s close, on each
  stock's own bars. Two exist: `fwd_excess_ret` (regression) and `drop_hit` (yes/no).
- Tested in `tests/test_feature_registry.py`, `test_feature_build.py`,
  `test_feature_v1.py` and `test_cli_features.py`.

### `ml/` — trained models (read-only)

Design and results: `project/design/xgboost-model.md`. **The first return model has no skill** (IC −0.03
from 2022, against +0.05 for the valuation score). **8% drops are predictable, but volatility alone
(`vol-only` set, AUC 0.69) matches XGBoost on 41 features (0.68).** Nothing is stored.
- `ModelSpec(feature_set, target, model='xgb'|'ridge' (return) or 'xgb'|'logistic' (yes/no), …)`; its `id` hashes everything that defines it.
- `walk_forward` gives expanding splits, with the target's horizon plus 5 bars left out before each test
  block. Never use a random split: neighbouring rows share most of their forward window.
- `evaluate(spec, source, rivals=)` ranks out-of-sample predictions beside the valuation score on the same
  month-ends and stocks. Yes/no targets are judged by within-date AUC, Brier score and calibration, beside
  the base rate (`compare_probabilities`). `rosmerta model evaluate` shows it.
- `predict_latest(spec, source)` trains on every finished window and predicts each stock's last bar. It backs
  `rosmerta model drops`, which uses `vol-only` (`log_vol(bars=63)`), not XGBoost.
- **Don't tune settings against the test months.** `XGB_PARAMS` were fixed before the first run.
- Tested in `tests/test_ml.py`, including look-ahead, a planted signal and pure noise.

### `dashboards/` — Dash app

`app.py` is the app factory (`create_app`/`run`); a persistent header + dropdown swaps the active
view. Views subclass `base.View`, self-register with `@register_view("key")` (registry in
`registry.py`), and use `self.cid(name)` to namespace component IDs. **To add a view:** create
`dashboards/views/<name>.py` and add its import line to `dashboards/views/__init__.py` (importing
the package is what triggers registration). `theme.py`, `figures/` (Plotly figure builders), and
`assets/style.css` support the views.

Views: `asset_deep_dive`, `watchlist_overview`, `dividend_returns`, `market_vs_asset`, `portfolio`,
`sector_moves`, `clusters`, `placeholder`.

`clusters` (over `price_models/clustering.report`, core + holdings) is one page: grouping and
cluster-count controls, a headline strip, the cluster grid (a click selects), a correlation heatmap in
cluster order, a two-dimensional map, and the members. Clusters never get their own colours (there can
be twelve). Figures: `dashboards/figures/clusters.py`; tested in `tests/test_clusters_view.py`.

**AG Grid (dash-ag-grid 35):** build every table with `dashboards/grids.py` (since 2026-12-28):
`make_grid`, `num_col`, `flag_col` (true/false as words), `ribbon`, `style_if` and the formatters
(`PCT1`, `SIGNED_PCT1`, `DEC2`, …). These fail silently otherwise:
- `valueFormatter` functions must be *expressions* (`d3.format('+.2f')(params.value)`), never a
  `function(params) {…}` body;
- the theme goes in `dashGridOptions['theme']`; an `ag-theme-…` class does nothing;
- a `cellRenderer` is the name of a function in `dashboards/assets/dashAgGridComponentFunctions.js`;
- for clickable rows pass `rowSelection=SELECT_ROW` (the `'single'` string is deprecated);
- an ascending sort puts blanks first, so leave `sort` off when rows arrive ranked.

`tests/test_grids.py` checks every view.

**Dash 4 colours:** dropdowns, date pickers and number boxes read `--Dash-*` CSS variables, set at the
top of `dashboards/assets/style.css`. Don't restyle by class name; the names changed in Dash 4.

`sector_moves` (over `price_models/sector_moves.py`) is one page.
- **Controls:** watchlist, an "Include holdings" toggle (default on, loaded through
  `valuation_score.load_universe`), period (1d → 1y) and weighting (equal / cap / median).
- **Panels:**
  - a headline strip (universe vs SPY, breadth, top and bottom sector);
  - a sector × period heatmap, coloured per column;
  - a contribution bar chart, with small sectors dimmed;
  - the sector grid;
  - rebased lines, our sectors or the SPDR ETFs over 1/3/5 years, with the selected sector
    highlighted;
  - a members drill-down for the clicked sector.
- **Code:** helpers (`sector_view_data`, `member_rows`, `line_levels`) are tested in
  `tests/test_sector_moves_view.py`; figures live in `dashboards/figures/sector_moves.py`. The cold
  load is ~3 s on prod.

`portfolio` (over `data_models.portfolio`, with an as-of date) has three tabs:
- **Holdings**: headline strip, open holdings grid, completeness warnings (unmatched sells,
  unpriced names), and entitled dividend payments.
- **Closed trades**: stats strip, realised by month of exit, holding period vs return, and every
  closed FIFO slice.
- **Trade chart**: a traded symbol's daily price with buy/sell markers and average cost while
  held.

It labels price P&L as gross and shows fees, net and dividends received beside it. A **Currency**
toggle (Native / the base currency, shown only when the base isn't USD) switches the headline and the Holdings and Closed grids to
base figures with price and FX effect columns. Helpers (`book_view_data`, `symbol_trades`, `avg_cost_for`)
are tested in `tests/test_portfolio_view.py`; figures live in `dashboards/figures/portfolio.py`.

`market_vs_asset` (watchlist + benchmark: SPY / XLV / watchlist average / peer group) has five tabs
(**Stats** is described under `price_models/price_stats.py` above):
- **Screener**: an AG Grid joining `relative_metrics`, `multiples_snapshot`, `fair_value_snapshot`
  and `range_snapshot` (`screener_table`). It's cached per (watchlist, benchmark) while the
  `market_comparison` data cache holds; the cold load is ~11 s on prod.
- **Stock**: a stat strip; the stock vs SPY/XLV/universe/peers rebased, plus its
  relative-strength line; price with the fair-value band and the 3-month cone; a multiple vs its
  peer median.
- **Peers**: the resolved peer group.
- **Score**: the composite valuation score (`valuation_score.score_table` via `score_view_data`)
  over the watchlist plus `holdings`. That union is cached by `load_universe`, which reuses the
  combined data while the per-list caches hold. The tab has:
  - editable pillar weights and an "Include holdings" toggle;
  - a headline strip that includes where your holdings rank;
  - a grid of rank, points per pillar, factor inputs, entry context and coverage (● = held);
  - a stacked points-by-pillar chart of the top 25;
  - a "Run backtest" button for `score_backtest` since 2020.

  A row click opens the Stock tab, which only finds stocks in the selected watchlist.

It reuses the dividend view's grid helpers and `_connect`; its figures are in
`dashboards/figures/market_vs_asset.py`, and it's tested in `tests/test_market_vs_asset_view.py`.
`dividend_returns` is a tabbed view over `dividend_analysis`: **Screener** (AG Grid; row click
opens the Stock tab via the `dividend_returns--selected-symbol` store) and **Stock** (drill-down:
stat strip + payment history, yield-vs-5y-range and price-with-ex-dates figures from
`dashboards/figures/dividends.py`) and **Ex-date behaviour** (event study: average path around
ex-dates with IQR band, optional market adjustment, the Stock tab's ticker overlaid, per-stock
drop/recovery/buy-before table; maths in `dividend_analysis.ex_date_events` and friends) and
**Income** (projector: **$1,000 per ticker by default**, editable per row; income, 12-month
payment calendar by estimated ex-date month, N-year projection with/without reinvesting; maths
in `dividend_analysis.income_positions` / `payment_calendar` / `project_income`) and **Total
return** (price vs dividend split over 1/3/5 years, since 2020 or a custom range, plus the
total with dividends reinvested; `dividend_analysis.total_return_split`). Its
helpers are pure and tested in `tests/test_dividend_screener.py`, `test_dividend_drill_down.py`
`test_ex_dividend_behaviour.py`, `test_dividend_income.py` and
`test_dividend_total_return.py`. `dashboards/symbols.py`
holds the shared `resolve_symbol` (case-insensitive ticker lookup). The app sets
`suppress_callback_exceptions` (only the open view is on the page), so a misspelt callback id fails
silently in the browser; `tests/test_dashboard_callbacks.py` catches it. **Never query the
DB at import time** in a view module — load in `layout()` or a callback — so the dashboard and
the test suite still start when Postgres is down.

### Database

- **Fresh-create bundle** (reconciled and checked against prod 2026-12-15; see `db/README.md`):
  `db/init.sql` (`stocks`, `price_bars`, `dividends`, `fundamentals`, `stock_tags`, `fetch_log`,
  the `updated_at` trigger, views `v_active_tags` / `v_latest_fundamentals`, and the
  `price_hourly` back-compat view of hourly `price_bars` rows; writes go to `price_bars`), then
  `db/create/watchlists.sql` (`watchlist_members`, `v_watchlists`) and
  `db/create/portfolio.sql` (`transaction`, `trade`, `transfer`, `position`, `cash_transaction`,
  `opening_lot`;
  `trade.commission` from `migrations/add_trade_commission_and_cash_transactions.sql`). `db/rebuild.sh`
  applies them in order and refuses to run on a database that already has tables. The bundle
  matches prod exactly, column order included (later `ALTER`-added columns sit at the end of each
  table). `db/init_legacy.sql` is the archived pre-reconcile file; don't use it.
- **Schema changes** need a migration in `db/db_scripts/migrations/` (the upgrade trail; never
  edit one already applied) **and** the matching change to the bundle in the same commit. Views
  built on `f.*` must be re-created in the migration, because Postgres expands `*` at creation.
  `migrations/align_with_create_bundle.sql` (2026-12-15) brings an existing DB in line: it
  re-creates `v_latest_fundamentals` with the 8 later `fundamentals` columns, renames the old
  `price_hourly_stock_id_fkey`, and refreshes a comment.
- `db/db_scripts/seeds/` (watchlist seeds incl. `benchmarks_watchlist.sql` /
  `holdings_watchlist.sql` (a blank template: what's held is personal, so never commit the symbols), stock tags), `exports/` (exports and audits), `backups/` (old dumps);
  `db/scripts/` holds the `returns_*.sql` analysis queries.
- `db_exports/` — generated CSVs (gitignored).
- **Bar-size storage model:** `price_bars` is keyed by `(stock_id, bar_size, timestamp)` (bar_size
  first, so the PK index serves the size-scoped range read); `bar_size VARCHAR(16) NOT NULL
  DEFAULT '1 hour'`. Migration `add_bar_size_support.sql` produced it from the old `price_hourly`
  table.
- **FX pairs live in `stocks` too** (since 2026-12-19; migration `add_cash_sec_type.sql`, seed
  `fx_watchlist.sql`):
  - Rows: `sec_type = 'CASH'`, the market-convention symbol (`GBPUSD`, `EURUSD`, `EURGBP`: base
    then quote), `exchange = 'IDEALPRO'` and `currency` = the quote currency. They form the `fx`
    watchlist.
  - Fetching: `ib_api` treats exchange `IDEALPRO` as FX. It builds a `Forex` contract and asks
    for `MIDPOINT` bars over all hours; volume is stored as 0. `bulk_fetch.routing_for` sends FX
    rows through IDEALPRO and equities through SMART.
  - Bars: `'1 day'` rows sit at UTC midnight of the bar's date, alongside `'1 hour'`.
    `price_bars` is `NUMERIC(12,4)`, so rates keep 4 decimals (pip precision).
  - Reading: `data_models/fx.py` has `load_fx_closes` and `fx_rate(closes, base, quote)` (the
    stored pair, its inverse, or a cross through a shared currency), plus `convert`.
  - Excluded: `check gaps` (its sessions come from equities) and the dashboard watchlist pickers.
- **Futures live in `stocks` as "contracts-as-stocks"**: a self-FK `parent_stock_id` links a
  contract to its root, and `sec_type` (`STK`/`FUTROOT`/`FUT`/`CONTFUT`, plus `CASH` for FX), `expiry`, `multiplier`
  describe it. Each contract (`ESZ26`) and its root (`ES`) are ordinary `stocks` rows with distinct
  symbols (no clash with `UNIQUE(symbol)`); a contract's candles are just `price_bars` rows — no
  new price table.
- **Continuous series** (`price_retrival/continuous.py`, `futures continuous ROOT [--bar-size]
  [--depth 1|2] [--recompute-rolls]`):
  - `.c1` is the front month: a volume roll on CME trading days, ratio back-adjusted, with the
    newest contract as the unadjusted anchor.
  - Since 2026-12-19 each build stores its roll schedule in **`futures_roll`** (migration
    `add_futures_roll.sql`): from/to contract, `roll_ts`, ratio, and a method of `volume` /
    `expiry` / `first_bar` / `follows_c1` / `no_overlap`. Later builds **reuse** the stored rolls,
    so history doesn't move. `--recompute-rolls` rebuilds them, and `futures rolls ROOT` shows
    them.
  - `--depth 2` builds `.c2`, one contract further out on `.c1`'s roll dates. It's **only stored
    when the deferred contract covers ≥ 80% of every window** (`MIN_DEEP_COVERAGE`); otherwise it
    prints the coverage per window and writes nothing.
  - **Hourly roll-up** (`price_retrival/rollup.py`, since 2026-12-29): with a finer `--bar-size`, the last
    step stores `'1 hour'` bars for the series and its contracts, which is what `Asset` reads for hourly to
    monthly. The series is always redone in full, because a new front contract rescales its history.
    `--no-hourly` skips it. Tested in `tests/test_rollup.py`. Run on prod for ES on 2026-12-29.
  - **Catching up ES** is by hand: `futures fetch ES --expiry <YYYYMMDD> --bar-size '1 min' -s <last bar's day>`, then
    `futures continuous ES --bar-size '1 min'`. Leave `-e` off: IB returns no minute bars for an end in the future.
  - **Hourly rows aren't only stocks** (FX and futures too): a query over all of `price_hourly` needs a
    `sec_type` or watchlist filter.
  - `--min-coverage` lowers the bar. ES's deferred months were backfilled on 2026-12-19/21, and
    all 9 `.c2` joins line up, but the contracts didn't trade in about a third of minutes (54–99%
    coverage). **`ES.c2` is deliberately not stored** (bg, 2026-12-21): nothing reads it yet. Build
    it on demand with `futures continuous ES --bar-size '1 min' --depth 2 --min-coverage …`.

## Tests

There are two distinct kinds of tests, kept separate on purpose:

- **`tests/` — the automated pytest suite** (`uv run pytest`; GitHub Actions runs it on push to
  `main` and on PRs via `.github/workflows/tests.yml`, so it must stay secret-free). DB-free and network-free: it
  covers the indicator registry (`indicators.py`), OHLCV resampling (`utils/bars.py`), the
  `Asset`/`Market` analysis computations (`data_models/`), the dividend metrics
  (`dividend_analysis.py`), the market-comparison, fair-value, price-range, price-stats and valuation-score
  modules, portfolio analytics (`data_models/portfolio.py`), the gateway health check and
  scheduled refresh, the dashboard views' data helpers, and the
  futures storage/registry
  layer (`test_futures.py` → `price_retrival/ohlcv_store.py` + `futures.py`). `tests/conftest.py`
  provides a `FakeConnection`/`FakeDB` that stands in for psycopg2. It began as read-only (the
  analysis layer only reads) and now also models the futures **write path** — stock upserts,
  `parent_stock_id` navigation, `commit`/`rollback` no-ops, and a candle ON-CONFLICT model wired
  in via the `ohlcv_store._execute_values` monkeypatch seam — so storage is tested without a live
  PostgreSQL. Config lives in `[tool.pytest.ini_options]` in
  `pyproject.toml` (`testpaths = ["tests"]`, `pythonpath = ["."]`). When you add a fetcher-free,
  pure-logic feature, add a unit test here. See `tests/README.md`.
- **Root `*_test.py` + `dev_test/` — runnable live-DB scripts, *not* pytest** (`market_test.py`,
  `indicators_and_asset_test.py`, `dev_test/check_pfe_gaps.py`). They connect to a **live
  populated PostgreSQL** and (for the asset test) write a PNG/CSV via a headless matplotlib
  (`Agg`) backend. They are **excluded from pytest collection** via `testpaths`; run them
  directly, e.g. `uv run market_test.py`, against a real DB.

The pytest suite previously pinned two behavioural bugs it surfaced; both are now fixed and the
suite asserts the correct behaviour: `Asset.get_price_levels` bins `avg_price` over the
`avg_price` min/max (so no out-of-range bars are dropped), and `Market.get_market_stats` computes
`count`/`std` from the symbol columns alone (no longer polluted by the `avg` column). See
`tests/README.md`.

## Conventions

- Keep the `price_retrival` spelling — it is the real module path.
- Fetchers persist; `data_models`/`indicators` only read and analyze. Don't blur that line.
- New CLI commands: lazy-import heavy deps inside the command body and render with Rich, matching
  the existing `fetch`/`bulk` commands.
- `.env`, `*.csv`, `*.png`, and `db_exports/` are gitignored — don't commit generated data.
- **Currencies:** convert at analysis time with `data_models/fx.py`, and never store converted
  values. `market_comparison.load_comparison_data` logs a warning when a watchlist mixes
  currencies (`warn_mixed_currencies`), because cross-sectional figures don't convert.
- **Logging** (`utils/logs.py`, since 2026-12-18): modules only do
  `logger = logging.getLogger(__name__)`; never call `logging.basicConfig` in a module.
  - Only entry points call `setup_logging()`: the `cli` group in `main.py` and each module's
    `__main__` block.
  - It sets a stderr console handler at `ROSMERTA_LOG_LEVEL` / `--log-level` (default INFO;
    `-v` = DEBUG) and a rotating `rosmerta.log` (5 × 5 MB, at least INFO) in `ROSMERTA_LOG_DIR`
    (default `~/Library/Logs/rosmerta`, beside `refresh.jsonl`).
  - It holds `ib_insync` at WARNING, because its INFO lines carry account ids.
  - `tests/conftest.py` has an autouse fixture that points the log dir at `tmp_path` and removes
    the handlers after each test.
  - `utils/utils/logs.py` is an older planning stub, not this.
