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
-- 2026-12-18: the other ten SPDR Select Sector ETFs joined them (Sector
-- movement dashboard view, Cycle 6), one per `sector` tag
-- (market_comparison.SECTOR_ETFS). XLRE starts in 2015 and XLC in 2018.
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
    ('XLV', 'Health Care Select Sector SPDR Fund', 'SMART', 'USD'),
    ('XLK',  'Technology Select Sector SPDR Fund',             'SMART', 'USD'),
    ('XLF',  'Financial Select Sector SPDR Fund',              'SMART', 'USD'),
    ('XLE',  'Energy Select Sector SPDR Fund',                 'SMART', 'USD'),
    ('XLI',  'Industrial Select Sector SPDR Fund',             'SMART', 'USD'),
    ('XLB',  'Materials Select Sector SPDR Fund',              'SMART', 'USD'),
    ('XLU',  'Utilities Select Sector SPDR Fund',              'SMART', 'USD'),
    ('XLP',  'Consumer Staples Select Sector SPDR Fund',       'SMART', 'USD'),
    ('XLY',  'Consumer Discretionary Select Sector SPDR Fund', 'SMART', 'USD'),
    ('XLRE', 'Real Estate Select Sector SPDR Fund',            'SMART', 'USD'),
    ('XLC',  'Communication Services Select Sector SPDR Fund', 'SMART', 'USD')
ON CONFLICT (symbol) DO NOTHING;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'benchmarks', 'manual',
       'Benchmark ETF for market-vs-asset comparison (price-models design D1)'
FROM stocks s
WHERE s.symbol IN ('SPY', 'XLV')
ON CONFLICT (stock_id, list_name) DO NOTHING;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'benchmarks', 'manual',
       'SPDR sector ETF for the sector movement view (2026-12-18)'
FROM stocks s
WHERE s.symbol IN ('XLK', 'XLF', 'XLE', 'XLI', 'XLB', 'XLU', 'XLP', 'XLY', 'XLRE', 'XLC')
ON CONFLICT (stock_id, list_name) DO NOTHING;

COMMIT;
