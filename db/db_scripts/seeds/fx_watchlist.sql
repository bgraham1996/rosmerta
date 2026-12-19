-- ============================================================
-- FX pairs (exchange rates) and the 'fx' watchlist
-- ============================================================
-- Board item "Exchange rate data acquisition" (Cycle 6). Needs
-- migrations/add_cash_sec_type.sql first.
--
-- One `stocks` row per pair under the market-convention symbol (base then
-- quote), sec_type 'CASH', exchange 'IDEALPRO' (IB's FX venue, which is how
-- the price fetcher tells a pair from a stock), currency = the quote currency.
-- Prices are IB MIDPOINT bars (FX has no traded price), volume stored as 0.
-- Read any direction or cross with data_models/fx.py (fx_rate).
--
-- Idempotent. Then fetch history (needs IB Gateway):
--   uv run main.py bulk price --list fx --bar-size '1 day' -s 2016-01-01
--   uv run main.py bulk price --list fx -s 2020-01-01
-- ============================================================

BEGIN;

INSERT INTO stocks (symbol, name, exchange, currency, sec_type) VALUES
    ('GBPUSD', 'GBP/USD', 'IDEALPRO', 'USD', 'CASH'),
    ('EURUSD', 'EUR/USD', 'IDEALPRO', 'USD', 'CASH'),
    ('EURGBP', 'EUR/GBP', 'IDEALPRO', 'GBP', 'CASH')
ON CONFLICT (symbol) DO NOTHING;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'fx', 'manual', 'FX pair (exchange rate data acquisition, 2026-12-19)'
FROM stocks s
WHERE s.symbol IN ('GBPUSD', 'EURUSD', 'EURGBP')
ON CONFLICT (stock_id, list_name) DO NOTHING;

COMMIT;
