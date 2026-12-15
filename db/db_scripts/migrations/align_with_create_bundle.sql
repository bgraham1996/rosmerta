-- =============================================================
-- Migration: align an existing DB with the fresh-create bundle
-- =============================================================
-- Found by the 2026-12-15 schema reconcile (diff of pg_dump --schema-only
-- between rosmerta__prod and a DB built from db/rebuild.sh). After this runs,
-- the two schemas are identical.
--
-- 1. v_latest_fundamentals was created as `f.*` before the R&D/SG&A and
--    financial-sector columns were added to fundamentals, and Postgres expands
--    `*` when a view is created, so the view lacks those 8 columns. Re-creating
--    it picks them up (CREATE OR REPLACE may add columns at the end).
-- 2. price_bars' FK still carries the name from the old price_hourly table.
-- 3. stocks.parent_stock_id's comment predates CONTFUT.
--
-- Idempotent and non-destructive: no data is touched.
--
-- Run as: psql -U stock_user -d <db> -h <host> \
--           -f db/db_scripts/migrations/align_with_create_bundle.sql
-- =============================================================

BEGIN;

CREATE OR REPLACE VIEW v_latest_fundamentals AS
SELECT DISTINCT ON (f.stock_id)
    s.symbol,
    s.exchange,
    f.*
FROM fundamentals f
JOIN stocks s ON s.stock_id = f.stock_id
ORDER BY f.stock_id, f.period_end DESC;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'price_hourly_stock_id_fkey'
                 AND conrelid = 'price_bars'::regclass) THEN
        ALTER TABLE price_bars
            RENAME CONSTRAINT price_hourly_stock_id_fkey TO price_bars_stock_id_fkey;
    END IF;
END $$;

COMMENT ON COLUMN stocks.parent_stock_id IS
    'Self-FK: a FUT/CONTFUT row points at its FUTROOT row. NULL for equities and roots.';

COMMIT;
