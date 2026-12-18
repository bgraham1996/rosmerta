-- =============================================================
-- Migration: trade commissions + cash transactions (portfolio phase 3)
-- =============================================================
-- Design: project/design/portfolio-analytics.md, Decisions 4 and 6.
--
-- 1. trade.commission / trade.commission_currency: the fee paid on the
--    execution, stored as a POSITIVE cost (IB Flex reports ibCommission as a
--    negative cash amount; the ingest flips the sign so the column doesn't
--    carry a vendor's sign convention). NULL = unknown (older rows until
--    they're backfilled by ib_trade_id from a report that has the field).
--
-- 2. cash_transaction: cash actually received or paid on a holding, from IB
--    Flex Cash Transactions: dividends, payments in lieu, withholding tax.
--    amount is signed as cash moves (dividend +, withholding -). txn_type is
--    normalised (dividend / payment_in_lieu / withholding_tax / other).
--    source_id holds the vendor's transaction id; UNIQUE (source, source_id)
--    makes re-ingesting the same report a no-op.
--
-- Additive only; matching change: db/create/portfolio.sql.
-- Run as: psql -d <db> -f db/db_scripts/migrations/add_trade_commission_and_cash_transactions.sql
-- =============================================================

BEGIN;

ALTER TABLE trade
    ADD COLUMN IF NOT EXISTS commission NUMERIC(12,6),
    ADD COLUMN IF NOT EXISTS commission_currency VARCHAR(3);

CREATE TABLE IF NOT EXISTS cash_transaction (
  cash_transaction_id SERIAL PRIMARY KEY,
  stock_id INT REFERENCES stocks(stock_id),
  txn_type VARCHAR(20) NOT NULL,      -- dividend, payment_in_lieu, withholding_tax, other
  amount NUMERIC(14,4) NOT NULL,      -- signed cash: income +, tax/fees -
  currency VARCHAR(3),
  pay_date DATE,                      -- the date the cash moved
  ex_date DATE,                       -- dividends only, when the source gives it
  description TEXT,
  source VARCHAR(20) NOT NULL DEFAULT 'ib_flex',
  source_id VARCHAR(50),              -- e.g. IB Flex transactionID
  created_at TIMESTAMPTZ DEFAULT NOW(),
  CONSTRAINT uq_cash_transaction_source UNIQUE (source, source_id)
);

CREATE INDEX IF NOT EXISTS idx_cash_transaction_stock_date
    ON cash_transaction (stock_id, pay_date);

COMMIT;
