# Rosmerta

**Stock Analysis & Portfolio Management CLI**

Rosmerta is a comprehensive command-line tool for financial data analysis, combining real-time data from Interactive Brokers with fundamental data from SEC EDGAR filings.

## Features

- **Price Data**: Fetch hourly price bars from Interactive Brokers
- **Fundamentals**: Retrieve financial statements and metrics from SEC EDGAR
- **Dividends**: ex-dates and amounts derived from IB adjusted prices
- **Trades and Portfolio**: executed trades and commissions from IB Flex (or saved Flex
  reports); a FIFO book with realised/unrealised P&L, fees and net, entitled and received
  dividends, opening lots for shares transferred in, and reconciliation against live IB positions;
  also in another base currency (`--currency GBP`; the default base is USD) with P&L split into
  the price and FX effects
- **Market vs Asset**: SPY/XLV and peer-group benchmarks, relative performance, valuation
  multiples, a fair-value band and statistical price ranges
- **Exchange rates**: GBPUSD, EURUSD and EURGBP from IB (daily and hourly midpoints), refreshed
  nightly, with a helper that gives any direction or cross (`data_models/fx.py`)
- **Clusters**: which stocks move together or behave alike, with your holdings marked.
- **Sector Moves**: sector returns over 1 day to 1 year, each sector's contribution to the
  universe move, breadth, our sectors vs the SPDR sector ETFs, and a members drill-down
- **Unattended refresh**: headless IB Gateway (IBC) and a scheduled nightly data refresh
- **Bulk Operations**: Process entire watchlists efficiently
- **Analysis Layer**: `Asset` / `Market` models with stats, growth, volume-by-price, and indicators
- **Dashboard**: Dash app for interactive visualization
- **Database Integration**: Store and manage data with PostgreSQL
- **Rich CLI Interface**: Beautiful tables and progress indicators

## Installation

Rosmerta is a [uv](https://docs.astral.sh/uv/) project (Python 3.13, pinned via
`.python-version`). Run every command through `uv` from the project directory.

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd rosmerta
   ```

2. **Install dependencies**
   ```bash
   uv sync          # creates .venv and installs from uv.lock
   ```

3. **Environment setup**
   Copy the template and fill in your values. `.env` is gitignored, and the template
   (`.env.example`) lists every variable with a comment:
   ```bash
   cp .env.example .env
   ```
   The required ones are `email` (the SEC EDGAR User-Agent contact) and the `DB_*`
   PostgreSQL settings. `IB_FLEX_TOKEN` / `IB_FLEX_TRADES_QUERY_ID` are needed for
   `fetch trades` and `refresh run`.

> **Running the CLI:** `uv sync` installs a `rosmerta` console script into `.venv`, so
> `uv run rosmerta <command>` and `uv run main.py <command>` are the same thing. The
> examples below use `uv run main.py`.

## Prerequisites

- **Python 3.13+** with **uv**
- **PostgreSQL** (for data storage; runs locally, and the code defaults to `localhost:5432/stocks`)
- **Interactive Brokers Gateway** reachable at `127.0.0.1:4001` (a **live** login; the API is
  read-only and nothing places orders) for price data and portfolio. Headless setup:
  [`ops/ibc/README.md`](ops/ibc/README.md)

## Quick Start

```bash
uv run main.py --help            # the CLI is a click.group() named `rosmerta`
uv run main.py init              # setup checklist: .env, DB, schema, watchlists (read-only)
uv run main.py health            # services up? data current? (exit 0 / 1 down / 2 stale)
```

### Fetch Price Data
```bash
# Single ticker, continuing from the last stored bar (hourly by default)
uv run main.py fetch price AAPL

# A specific range (backfill or repair)
uv run main.py fetch price AAPL --start 2024-01-01 --end 2024-03-31

# Sub-hourly: --bar-size accepts '1 min' / '5 mins' / '15 mins' / '30 mins' / '1 hour'
# (keep the window tight — sub-hourly issues many IB requests)
uv run main.py fetch price AAPL -s 2026-10-20 -e 2026-10-24 --bar-size '1 min'

# Skip database storage
uv run main.py fetch price AAPL --start 2024-01-01 --end 2024-03-31 --no-db
```

### Fetch Fundamental Data
```bash
# Single ticker with date range
uv run main.py fetch fundamentals PFE --start 2020-01-01 --end 2024-12-31

# All available data
uv run main.py fetch fundamentals MSFT
```

### Fetch Dividends
```bash
# Ex-dates + amounts derived from IB adjusted prices (needs IB Gateway; default last 10 years)
uv run main.py fetch dividends KO

# Preview without storing
uv run main.py fetch dividends KO --start 2023-01-01 --no-db
```

### Portfolio Management
```bash
# View current positions with P&L (no DB)
uv run main.py portfolio

# Book derived from stored trades: holdings, realised P&L with fees, dividends entitled/received
uv run main.py fetch trades                 # IB Flex; at most once per ~15 minutes
uv run main.py fetch trades --file ~/Downloads/flex_2024.xml   # a report saved from the IB portal
uv run main.py portfolio --db --reconcile   # compare with live IB positions
uv run main.py portfolio --db --as-of 2026-06-30
```

### Gateway and Scheduled Refresh
```bash
uv run main.py gateway status      # exit 0 logged in, 1 not running, 2 not logged in
uv run main.py refresh run         # gateway check → prices (core, benchmarks, holdings, fx) → trades → weekly fundamentals → staleness
uv run main.py refresh status      # data freshness and recent runs
```
launchd runs `refresh run` on weekdays at 22:35; see [`ops/launchd/README.md`](ops/launchd/README.md).

### Bulk Operations
```bash
# Bring a watchlist's prices up to date (each ticker from its last stored bar)
uv run main.py bulk price --list core

# Fetch a fixed range for the entire watchlist
uv run main.py bulk price --list core --start 2025-01-01 --end 2025-02-01

# Fetch fundamentals with automatic freshness checking
uv run main.py bulk fundamentals --list pharma_top20

# Force refresh all data
uv run main.py bulk fundamentals --list core --force
uv run main.py bulk fundamentals --list core --replace   # reload: back up, then delete + re-save per stock
```

### Valuation Score
```bash
# Rank core + holdings by the composite score (value, momentum, growth)
uv run main.py score

# Lean towards value, and add the month-end backtest
uv run main.py score --weights value=2,momentum=1,growth=1 --backtest
```
The same ranking is on the dashboard's **Market vs Asset → Score** tab. See
**[docs/valuation-score.md](docs/valuation-score.md)**.

### Clusters
```bash
uv run main.py cluster moves                 # stocks that move together (your holdings marked ●)
uv run main.py cluster moves --symbol NVDA   # just one stock's group
uv run main.py cluster behaviour             # stocks in a similar state today
```

### Feature Sets
```bash
uv run main.py features list                 # registered features and named sets
uv run main.py features show v1              # every feature in a set, and its fingerprint
uv run main.py features coverage v1          # how much of the matrix has values

# Build the matrix (one row per date and stock) and save it
uv run main.py features build v1 --start 2024-01-01 --out v1.csv
uv run main.py model evaluate                # walk-forward test of XGBoost against the valuation score
uv run main.py model evaluate --target drop  # can it foresee an 8% drop better than volatility alone?
uv run main.py model drops                   # each holding's chance of an 8% drop in 21 trading days
```
Every value uses only what was known at that day's close. Stocks missing a figure keep a blank.

### Dashboard
```bash
# Launch the Dash app (default 127.0.0.1:8050)
uv run main.py dashboard

# With auto-reload + dev tools
uv run main.py dashboard --debug
```

## Commands

### Data Fetching
- `fetch price <TICKER>` - Fetch OHLCV bars from IB (`--bar-size`, default `1 hour`)
- `fetch fundamentals <TICKER>` - Fetch SEC EDGAR financial statements
- `fetch dividends <TICKER>` - Fetch dividend history from IB (derived from adjusted prices)
- `fetch trades [--file X.xml]` - Fetch executed trades, commissions and cash transactions from
  the IB Flex Web Service, or load a Flex report saved from the IB portal

### Portfolio
- `portfolio` - Show current IB positions with P&L
- `portfolio --db [--reconcile] [--as-of]` - The book derived from stored trades

### Operations
- `gateway status [-q]` - Read-only IB Gateway health check
- `gateway stop` / `gateway start` - Stop the Gateway to use IBKR Mobile, start it again (2FA)
- `refresh run` / `refresh status` - Scheduled data refresh and its freshness report

### Bulk Operations
- `bulk price --list <WATCHLIST>` - Bulk price fetching (`--bar-size`, default `1 hour`)
- `bulk fundamentals --list <WATCHLIST>` - Bulk fundamentals fetching
- `bulk dividends --list <WATCHLIST>` - Bulk dividends fetching

### Data Quality
- `check gaps [--list] [--summary] [--repair [--apply]]` - Find holes in stored price bars; `--repair`
  shows the refetch plan, `--repair --apply` refetches them from IB
- `check fundamentals [--list] [--since 2021] [--detail] [--kind K] [--symbol S]` - Read-only report
  of holes in stored EDGAR fundamentals: missing quarters, empty field groups (e.g. cash flow),
  label clashes, stale latest periods and stocks with no data, plus field fill rates

### Analysis
- `score [--lists] [--top] [--weights] [--as-of] [--backtest]` - Rank stocks by the composite
  valuation score ([guide](docs/valuation-score.md))

### Visualization
- `dashboard` - Launch the Dash dashboard

### Options
- `--start/-s`, `--end/-e` - Date ranges (YYYY-MM-DD)
- `--no-db` - Skip database storage
- `--dry-run` - Preview operations without execution
- `--force` - Override freshness checks
- `--exchange` - IB exchange routing (default: SMART)

## Project Structure

```
rosmerta/
  main.py              # CLI entry point (click.group named `rosmerta`)
  db_config.py         # Loads the DB connection dict from .env
  data_models/         # Analysis layer: Asset / Market in __init__.py (read-only over the DB)
  indicators.py        # Technical-indicator registry (see docs/indicators.md)
  features/            # Feature registry, pinned specs and feature sets for ML (`v1`: 41 features)
  ml/                  # Model specs, walk-forward splits and evaluation (XGBoost)
  dividend_analysis.py # Dividend metrics behind the dividend dashboard
  price_models/        # Price models and market comparison (read-only)
    market_comparison.py # Benchmarks, peer averages, relative metrics, valuation multiples
    fair_value.py        # Fair-value band from peer and own-history multiples
    price_ranges.py      # Bootstrap price ranges and stretch-from-trend
    price_stats.py       # Goals-oriented price stats (52w range, YTD, drawdowns)
  price_retrival/      # Data fetching modules (spelling is intentional)
    ib_api.py          # Interactive Brokers price bars
    edgar_api.py       # SEC EDGAR fundamentals client
    dividends_api.py   # EDGAR + IB dividends with dispatch/fallback
    portfolio.py       # IB portfolio positions
    gateway.py         # Read-only Gateway health check
    bulk_fetch.py      # Watchlist resolution + bulk operations
  utils/bars.py        # OHLCV resampling for daily/weekly/monthly timeframes
  db/                  # Schema + SQL helpers (see db/README.md)
    init.sql, create/  # Fresh-create bundle, applied by rebuild.sh
    db_scripts/        # migrations/ (upgrade trail), seeds/, exports/, backups/
    scripts/           # Analysis queries (returns_*.sql)
  dashboards/          # Dash app (app.py, views/, figures/, registry, theme)
  workflows/           # Refresh and analysis workflows (refresh_data/scheduled.py)
  ops/                 # IBC and launchd templates + runbooks (no credentials)
  tests/               # pytest suite, DB- and network-free (see tests/README.md)
```

## Analysis Layer

Separate from the fetchers (which only write), `data_models` only reads and
analyzes data already in the DB:

- **`Asset`** - one ticker over a date window/timeframe. Lazily computes and
  caches prices, stats, growth, dividends, net income, indicators, and
  volume-by-price levels.
- **`Market`** - a collection of `Asset`s drawn from a watchlist. Builds
  cross-sectional panels (`get_panel`) and market-wide stats. Workflow:
  `seed_assets()` → `populate_assets()` → `get_panel()` / `get_market_stats()`.

Technical indicators live in `indicators.py`: register a new one by writing an
`@register("name")`-decorated function - no other wiring needed. Registered:
`sma`, `ema`, `ema_arb`, `macd`, `rsi`, `rsi_ema_cross`, `bollinger`,
`stochastic`, `atr`, `adx`, `obv`, `vwap`, plus a forward-looking family
(`days_offset_gain`, `trading_days_offset_gain`, `max_forward_gain`,
`max_forward_drawdown`, `bars_to_target`). See **[docs/indicators.md](docs/indicators.md)**
for the full catalog, the `Asset` `source=` contract, and how to add one.

## Documentation

- [docs/valuation-score.md](docs/valuation-score.md) - the valuation score: how it's built, the
  `score` command, the dashboard Score tab, the backtest and troubleshooting
- [docs/indicators.md](docs/indicators.md) - technical indicators: catalog and how to add one

## Configuration

The application reads configuration from a `.env` file:

- `email` - Required SEC EDGAR User-Agent contact (SEC mandates it; 10 req/s limit)
- `DB_HOST` / `DB_PORT` / `DB_NAME` / `DB_USER` / `DB_PASS` - PostgreSQL connection,
  assembled into a psycopg2 connection dict by `db_config.get_db_config()`. Pass
  `--no-db` on commands to skip persistence entirely.

## Interactive Brokers Setup

1. **Install TWS or Gateway**
2. **Configure API access**:
   - Enable API in TWS/Gateway settings, read-only
   - Default connection: `127.0.0.1:4001`
3. **Headless (optional)**: IBC + launchd, see [`ops/ibc/README.md`](ops/ibc/README.md).
   Credentials live only in `~/ibc/config.ini`, never in this repo.

## Database Schema

The fresh-create bundle (`db/init.sql`, then `db/create/watchlists.sql` and
`db/create/portfolio.sql`, applied in order by `db/rebuild.sh` to an empty database) reproduces
the live schema exactly. It covers:
- Stocks and futures (`stocks`, contracts-as-stocks)
- Price data (`price_bars` OHLCV bars keyed by bar size; `price_hourly` is a back-compat view)
- Fundamental data (`fundamentals` financial statements)
- Dividends (`dividends`)
- Watchlist management (`watchlist_members` joined to `stocks`)
- Trades and portfolio (`transaction`, `trade`, `transfer`, `position`, `cash_transaction`,
  `opening_lot`)
- Data freshness tracking (`fetch_log`)

Existing databases are upgraded with `db/db_scripts/migrations/`. Seeds, exports and backups live
alongside in `db/db_scripts/`. `db/README.md` has the layout and the rules for changing the
schema.

## Tests

```bash
uv run pytest          # the automated suite in tests/ (no DB or network needed)
```

See [`tests/README.md`](tests/README.md). The `*_test.py` files at the project root
(`market_test.py`, `indicators_and_asset_test.py`, `dev_test/check_pfe_gaps.py`) are
**runnable scripts, not pytest suites**: they connect to a live, populated PostgreSQL. Run them
directly, e.g. `uv run market_test.py`.

## Development

The project uses:
- **uv** for environment and dependency management
- **Click** for the CLI framework
- **Rich** for terminal output (tables, progress)
- **ib-insync** for Interactive Brokers integration
- **psycopg2** for PostgreSQL connectivity
- **pandas / numpy** for data manipulation and analysis
- **Dash / Plotly** for the dashboard

## Error Handling

- Automatic retry logic for API failures
- Graceful handling of missing data
- Comprehensive error reporting in bulk operations
- Rate limiting compliance for external APIs

## License

[Add your license information here]

## Support

For issues and feature requests, please use the project's issue tracker.
