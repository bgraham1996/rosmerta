-- ============================================================
-- Retire TECH (Bio-Techne) from the `core` watchlist
-- ============================================================
-- Decided by bg 2026-12-13. Since 2026-11-12 IB answers
-- "Error 200: No security definition has been found" for TECH (SMART/USD),
-- so the scheduled refresh can't fetch it and it held `core` stale.
--
-- Only the `core` membership is removed. Kept as they are:
--   * the stocks row (stock_id 90) and its 12,043 hourly bars to 2026-11-12
--     (history stays for analysis);
--   * its `dividends` watchlist membership (watchlist_member_id 171).
--
-- Restore (original row, as read before the delete):
--   INSERT INTO watchlist_members (watchlist_member_id, stock_id, list_name, source, added_at, notes)
--   VALUES (21, 90, 'core', 'manual', '2026-06-26 23:23:10.972198+01',
--           'Core watchlist expansion — March 2026');
-- ============================================================

BEGIN;

DELETE FROM watchlist_members
WHERE list_name = 'core'
  AND stock_id = (SELECT stock_id FROM stocks WHERE symbol = 'TECH');

COMMIT;
