-- ============================================================
-- `holdings` watchlist: every stock currently held
-- ============================================================
-- Created 2026-12-14 at bg's request (portfolio design decision 5), so held
-- symbols get prices even when they aren't in `core`. OKLO had no bars at all,
-- so the portfolio's unrealised P&L showed "no price" for it.
--
-- Members = live IB positions on 2026-12-14 (which cover the trade-derived
-- holdings too): ABT, ADSK, BNTX, OKLO, SMR. Overlap with `core` is
-- deliberate: the list means "what I hold", and the refresh (DEFAULT_LISTS
-- in workflows/refresh_data/scheduled.py) fetches it incrementally, so the
-- overlap costs a few seconds.
--
-- Keep it in step with the book: after buying a new name or selling out of one,
-- add or remove it here (`rosmerta portfolio --db --reconcile` lists live
-- positions).
--
-- Idempotent. Undo: DELETE FROM watchlist_members WHERE list_name = 'holdings';
-- ============================================================

BEGIN;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'holdings', 'manual', 'Held position (IB positions 2026-12-14)'
FROM stocks s
WHERE s.symbol IN ('ABT', 'ADSK', 'BNTX', 'OKLO', 'SMR')
ON CONFLICT (stock_id, list_name) DO NOTHING;

COMMIT;
