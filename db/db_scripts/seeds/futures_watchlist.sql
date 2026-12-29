-- ============================================================
-- The 'futures' watchlist: one continuous series per market
-- ============================================================
-- Design project/design/futures-analysis.md D8 and D10. Members are the
-- continuous series, for returns across markets (Market(conn, ..., 'futures')).
-- Prices are in each market's own currency, so compare returns, not levels.
--
-- Run after the series exist: a series not built yet is skipped, so rerun this
-- after adding one. Keep it out of `bulk price` and `refresh run`, which fetch
-- stocks and FX; futures come from workflows/refresh_data/update_futures.py.
-- Idempotent.
-- ============================================================

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'futures', 'manual', 'Continuous front-month series'
FROM stocks s
WHERE s.symbol IN ('ES.c1', 'NQ.c1', 'YM.c1', 'FESX.c1', 'FTSE.c1')
  AND s.sec_type = 'CONTFUT'
ON CONFLICT (stock_id, list_name) DO NOTHING;
