-- =============================================================
-- Migration: opening_lot (portfolio Decision 3B)
-- =============================================================
-- Design: project/design/portfolio-analytics.md, Decision 3.
--
-- Shares that entered the account without a buy in the trade history:
-- transfers in from another broker (e.g. vested employee shares) or
-- positions older than any loaded Flex report. data_models.portfolio reads
-- each row as a synthetic BUY at `as_of` (flagged `synthetic` in its output),
-- so FIFO can match later sells against it.
--
-- cost_price is the per-share cost basis (for shares from an employee
-- plan, the market value when they were acquired). commission defaults to 0: a transfer or vest has no purchase fee.
-- source says where the figures came from, e.g. 'broker_record' (exact) or
-- 'ib_avg_cost' (IB's blended average, approximate).
--
-- Add a lot with (values are the account holder's; keep them out of git):
--   INSERT INTO opening_lot (stock_id, quantity, cost_price, as_of, source, note)
--   SELECT stock_id, <qty>, <cost per share>, '<YYYY-MM-DD>', '<source>', '<note>'
--   FROM stocks WHERE symbol = '<SYMBOL>';
--
-- Additive only; matching change: db/create/portfolio.sql.
-- =============================================================

BEGIN;

CREATE TABLE IF NOT EXISTS opening_lot (
  opening_lot_id SERIAL PRIMARY KEY,
  stock_id INT NOT NULL REFERENCES stocks(stock_id),
  quantity NUMERIC(14,4) NOT NULL CHECK (quantity > 0),
  cost_price NUMERIC(12,4) NOT NULL,     -- per share
  commission NUMERIC(12,6) NOT NULL DEFAULT 0,
  as_of TIMESTAMPTZ NOT NULL,            -- when the shares entered the account
  source VARCHAR(30) NOT NULL,           -- broker_record, ib_avg_cost, statement, manual
  note TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);

COMMIT;
