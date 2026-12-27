# tests/

Automated **unit** suite for rosmerta. Everything here is **DB-free and
network-free** — no PostgreSQL, no Interactive Brokers gateway — so it runs
anywhere and fast.

```bash
uv run pytest          # run the suite
uv run pytest -v       # verbose
```

GitHub Actions runs the same suite on every push to `main`, on pull requests, and
on demand (`.github/workflows/tests.yml`: Ubuntu, Python from `.python-version`,
`uv sync --locked`). Keep the suite DB-free and network-free so CI stays green
without secrets.

## What's covered

- `test_indicators.py` — the indicator registry (`sma`, `ema`, `macd`, `rsi`,
  `rsi_ema_cross`, `bollinger`, `stochastic`, `atr`, `adx`, `obv`, `vwap`, and the
  forward-looking `days_offset_gain` / `trading_days_offset_gain` /
  `max_forward_gain` / `max_forward_drawdown` / `bars_to_target`) against
  hand-verifiable inputs, plus the `Indicator` wrapper (registry lookup, key
  identity, compute caching). Reference docs live in
  [`docs/indicators.md`](../docs/indicators.md).
- `test_feature_registry.py` — feature specs and sets (`features/registry.py`): keys,
  composition, fingerprints, the indicator bridge, and a check that every
  indicator's declared `lookahead` / `inputs` / `outputs` match what it does.
- `test_feature_build.py` — the feature data layer and builder: the point-in-time check over
  every bridged indicator and registered feature, timeframe alignment, coverage.
- `test_feature_v1.py` — the v1 features against the snapshot models they come from, at
  several dates (synthetic universe in `feature_sources.py`).
- `test_cli_features.py` — the `rosmerta features` commands, with the DB stubbed.
- `test_clusters_view.py` — the clustering report and the Clusters dashboard view.
- `test_price_basis.py` — catching a split or spin-off in stored prices and replacing the history.
- `test_clustering.py` — clustering on data with known groups, and the `rosmerta cluster` commands.
- `test_bars.py` — OHLCV resampling in `utils/bars.py`.
- `test_data_models.py` — the analysis layer (`Asset` / `Market`) computations,
  driven by an in-memory fake connection.
- `test_dividend_analysis.py` — the dividend metrics layer (`dividend_analysis.py`):
  yields, run-rate growth and streaks, variable/stopped payers, yield history,
  next ex-date estimates, payout/FCF cover, and the bulk loaders + cache (with its
  own small fake connection).
- Market vs asset (Cycle 4): `test_market_comparison.py` (benchmark and peer
  averages, peer groups, `clean_shares`), `test_relative_metrics.py`,
  `test_valuation_multiples.py`, `test_fair_value.py`, `test_price_ranges.py`,
  `test_price_stats.py`, and `test_market_vs_asset_view.py` (screener/figure
  helpers and layout).
- Portfolio: `test_portfolio.py` (FIFO matching, unmatched sells, entitled
  dividends, holdings, stats, reconcile) and `test_portfolio_view.py`.
- Operations: `test_gateway.py` (Gateway health check, exit codes) and
  `test_scheduled_refresh.py` (step order, one Flex attempt, staleness, run log).
- Dividend dashboard: `test_dividend_screener.py`, `test_dividend_drill_down.py`,
  `test_ex_dividend_behaviour.py`, `test_dividend_income.py`,
  `test_dividend_total_return.py`, `test_dividends_ib_adjusted.py`.
- Fetchers and storage: `test_futures.py`, `test_continuous.py`,
  `test_bar_size.py`, `test_stock_lookup.py`, `test_ib_fetch_backfill.py`,
  `test_ib_explicit_timezone.py`, `test_flex_trade_timezone.py`,
  `test_ml.py` (targets, walk-forward splits, model evaluation), `test_edgar_extraction.py`, `test_edgar_basis.py` (restated years), `test_update_core_workflow.py`,
  `test_incremental_fetch.py` (incremental price windows, watchlist dedupe), plus CLI tests
  (`test_cli_*.py`) and workflow tests.

## The fake DB (`conftest.py`)

`Asset`/`Market` only ever *read* the database through a small
`conn.cursor() → execute / fetchone / fetchall` interface. `conftest.py` stands
a `FakeConnection` in for psycopg2 that answers each query from canned Python
data, so the analysis logic can be tested without a live DB. Fixtures: `db`,
`conn`, `sample_prices`, `date_bounds`, `utc`, and `unit_scale_shares` (lets
fixtures use share counts below `clean_shares`' 1M placeholder cut-off).

## Not collected here

The root-level `*_test.py` files (`market_test.py`,
`indicators_and_asset_test.py`) and `dev_test/` are **runnable scripts that hit a
live, populated PostgreSQL** — they are integration/diagnostic tools, not pytest
tests, and are excluded from collection via `testpaths` in `pyproject.toml`. Run
them directly (e.g. `uv run market_test.py`) against a real DB.

## Fixed bugs (previously surfaced here)

These two were once pinned as "known bugs" in the assertions; both are now
fixed and the tests assert the correct behaviour:

- `Asset.get_price_levels` used to build price bins over the **close** min/max
  while binning each bar's **avg_price**, silently dropping bars whose
  `avg_price` fell outside the close range. It now bins over the `avg_price`
  min/max, so every bar is counted.
- `Market.get_market_stats` used to compute `count`/`std` *after* appending the
  `avg` column, so those aggregations included `avg` itself (inflating `count`
  by 1 and polluting `std`). It now computes all three from the symbol columns
  alone.

`Market.populate_assets` previously called `Asset.get_growth(conn)` against a
zero-arg signature (guaranteed `TypeError`); that one-line typo was fixed.
