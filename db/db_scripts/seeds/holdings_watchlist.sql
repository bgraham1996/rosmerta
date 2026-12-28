-- ============================================================
-- `holdings` watchlist: every stock currently held (TEMPLATE)
-- ============================================================
-- The symbols are left blank on purpose: this repo is public, and what you hold
-- is personal. Fill them in a copy outside the repo and run that. Don't commit it.
--
-- The list means "what I hold", so overlap with `core` is fine: the refresh
-- (DEFAULT_LISTS in workflows/refresh_data/scheduled.py) fetches it
-- incrementally, and held names outside `core` get prices too.
--
-- Keep it in step with the book: after buying a new name or selling out of one,
-- add or remove it (`rosmerta portfolio --db --reconcile` lists live positions).
--
-- Idempotent. As it stands it adds nothing.
-- ============================================================

BEGIN;

INSERT INTO watchlist_members (stock_id, list_name, source, notes)
SELECT s.stock_id, 'holdings', 'manual', 'Held position'
FROM stocks s
WHERE s.symbol IN (
    NULL  -- replace with your symbols, e.g. 'AAA', 'BBB'
)
ON CONFLICT (stock_id, list_name) DO NOTHING;

COMMIT;
