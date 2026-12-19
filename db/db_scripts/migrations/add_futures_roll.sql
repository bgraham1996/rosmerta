-- =============================================================
-- Migration: futures_roll — the stored roll schedule of continuous series
-- =============================================================
-- Board item "Futures continuous series follow-ups" (Cycle 7). Each build of a
-- continuous series (ES.c1, ES.c2, …; price_retrival/continuous.py) records its
-- rolls here: which contract hands over to which, when (roll_ts) and the
-- back-adjustment ratio at that join. Later builds reuse the stored rolls, so
-- history doesn't shift when new bars arrive for old contracts; pass
-- --recompute-rolls to `futures continuous` to rebuild them from the bars.
--
-- method: 'volume' (next contract's trading-day volume overtook the front's),
-- 'expiry' (fallback: first bar after the front's expiry), 'first_bar' (last
-- resort: the next contract's first bar), 'follows_c1' (a deeper series rolls
-- when the front series does).
--
-- Additive and idempotent. The matching create-bundle change is in db/init.sql.

CREATE TABLE IF NOT EXISTS futures_roll (
    series_stock_id INTEGER NOT NULL REFERENCES stocks(stock_id),
    bar_size        VARCHAR(16) NOT NULL,
    seq             INTEGER NOT NULL,
    from_stock_id   INTEGER NOT NULL REFERENCES stocks(stock_id),
    to_stock_id     INTEGER NOT NULL REFERENCES stocks(stock_id),
    roll_ts         TIMESTAMPTZ NOT NULL,
    ratio           DOUBLE PRECISION NOT NULL,
    method          VARCHAR(16) NOT NULL,
    built_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (series_stock_id, bar_size, from_stock_id)
);

COMMENT ON TABLE futures_roll IS
    'Roll schedule of each continuous futures series (CONTFUT), per bar size: from/to contract, roll time, back-adjustment ratio, method.';
