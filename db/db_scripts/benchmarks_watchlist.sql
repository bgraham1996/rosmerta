-- ============================================================
-- Benchmark ETFs for market-vs-asset comparison
-- ============================================================
-- Design: project/design/price-models.md (D1, confirmed 2026-12-11).
-- Read by: market_comparison.py (BENCHMARK_LIST = 'benchmarks').
--
-- SPY (S&P 500) is the market benchmark; XLV (Health Care Select Sector)
-- because ~40% of `core` is healthcare. They live in their own 'benchmarks'
-- watchlist and are deliberately NOT added to 'core', so they never count
-- towards the universe average.
--
-- Rows match what the IB price fetcher creates (exchange 'SMART', sec_type
-- 'STK': IB treats ETFs as STK), so a later `fetch price` finds them via its
-- symbol + exchange lookup instead of inserting a duplicate.
--
-- Idempotent. Then fetch history (needs IB Gateway):
--   uv run main.py bulk price --list benchmarks -s 2020-01-01 -e <tomorrow>
-- ============================================================

BEGIN;

INSERT INTO stocks (symbol, name, exchange, currency) VALUES
    ('SPY', 'SPDR S&P 500 ETF Trust',             'SMART', 'USD'),
    ('XLV', 'Health Care Select Sector SPDR Fund', 'SMART', 'USD')
ON CONFLICT (symbol) DO NOTHING;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'benchmarks', 'manual',
       'Benchmark ETF for market-vs-asset comparison (price-models design D1)'
FROM stocks s
WHERE s.symbol IN ('SPY', 'XLV')
ON CONFLICT (stock_id, list_name) DO NOTHING;

COMMIT;
