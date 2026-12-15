-- =============================================================================
-- rosmerta fresh-create schema, part 2 of 3: watchlists.
-- =============================================================================
-- Run after db/init.sql (it references stocks); db/rebuild.sh does this.
-- Originally applied to prod by db/db_scripts/migrations/add_watchlists.sql.
--
-- Named lists of stocks for bulk operations ('core', 'benchmarks', 'holdings',
-- 'dividends', ...). A stock can belong to several lists. Used by Market,
-- bulk_fetch, the scheduled refresh and the dashboard views.
-- =============================================================================

CREATE TABLE watchlist_members (
    watchlist_member_id  SERIAL PRIMARY KEY,
    stock_id             INTEGER NOT NULL REFERENCES stocks(stock_id),
    list_name            VARCHAR(100) NOT NULL,
    source               VARCHAR(20) DEFAULT 'manual',  -- 'manual', 'csv_import', 'programmatic'
    added_at             TIMESTAMPTZ DEFAULT NOW(),
    notes                TEXT,

    CONSTRAINT uq_watchlist_member UNIQUE (stock_id, list_name)
);

CREATE INDEX idx_watchlist_list_name ON watchlist_members (list_name);
CREATE INDEX idx_watchlist_stock ON watchlist_members (stock_id);
CREATE INDEX idx_watchlist_source ON watchlist_members (source);

-- Watchlist contents with stock details (active stocks only).
CREATE VIEW v_watchlists AS
SELECT
    wm.list_name,
    s.symbol,
    s.name,
    s.exchange,
    s.currency,
    wm.source,
    wm.added_at,
    wm.notes
FROM watchlist_members wm
JOIN stocks s ON s.stock_id = wm.stock_id
WHERE s.is_active = TRUE
ORDER BY wm.list_name, s.symbol;
