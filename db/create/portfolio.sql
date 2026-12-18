-- =============================================================================
-- rosmerta fresh-create schema, part 3 of 3: trades and portfolio.
-- =============================================================================
-- Run after db/init.sql (it references stocks); db/rebuild.sh does this.
-- Originally applied to prod by db/db_scripts/migrations/add_positions.sql,
-- with trade.ib_trade_id from migrations/add_trade_ib_id.sql.
--
-- `trade` is the source of truth for portfolio analytics
-- (data_models/portfolio.py derives positions on every run); `fetch trades`
-- fills `transaction` + `trade` from the IB Flex Web Service, and
-- `cash_transaction` from its Cash Transactions section. `transfer` and
-- `position` exist but nothing writes them yet.
-- =============================================================================

CREATE TABLE transaction (
  transaction_id SERIAL PRIMARY KEY,
  transaction_type VARCHAR(10) NOT NULL, -- buy, sell, deposit, withdraw, exchange, dividend
  transaction_date DATE
);

CREATE TABLE trade (
  trade_id SERIAL PRIMARY KEY,
  transaction_id INT NOT NULL REFERENCES transaction(transaction_id),
  trade_type VARCHAR(4),
  stock_id INT REFERENCES stocks(stock_id),
  stock_quantity INT,
  stock_price NUMERIC(12,4),
  trade_datetime TIMESTAMPTZ,
  -- IB Flex Trade.tradeID; UNIQUE makes the Flex ingest idempotent.
  -- NULL for trades entered by other means (UNIQUE ignores NULLs).
  ib_trade_id VARCHAR(50),

  CONSTRAINT uq_trade_ib_trade_id UNIQUE (ib_trade_id),

  -- Added by migrations/add_trade_commission_and_cash_transactions.sql:
  -- the fee as a POSITIVE cost (IB's negative ibCommission, sign flipped);
  -- NULL = unknown.
  commission NUMERIC(12,6),
  commission_currency VARCHAR(3)
);

COMMENT ON COLUMN trade.ib_trade_id IS 'Unique IB Flex execution id (Trade.tradeID); NULL for non-IB trades.';

CREATE TABLE transfer (
  transfer_id SERIAL PRIMARY KEY,
  transaction_id INT NOT NULL REFERENCES transaction(transaction_id),
  transfer_type VARCHAR(5), -- in, out, dividend payment
  transfer_datetime TIMESTAMPTZ,
  cash_amount NUMERIC(10, 2)
);

CREATE TABLE position (
  position_id SERIAL PRIMARY KEY,
  stock_id INT NOT NULL REFERENCES stocks(stock_id),
  trade_open_id INT NOT NULL REFERENCES trade(trade_id),
  trade_close_id INT REFERENCES trade(trade_id),
  asset_status VARCHAR(20), -- holding, shorted, closed hold, closed short
  position_open_dt TIMESTAMPTZ,
  position_close_dt TIMESTAMPTZ,
  realized_pl NUMERIC(12,4)
);

-- Added by migrations/add_trade_commission_and_cash_transactions.sql.
-- Cash received or paid on a holding (dividends, payments in lieu,
-- withholding tax), signed as cash moves; idempotent on (source, source_id).
CREATE TABLE cash_transaction (
  cash_transaction_id SERIAL PRIMARY KEY,
  stock_id INT REFERENCES stocks(stock_id),
  txn_type VARCHAR(20) NOT NULL,      -- dividend, payment_in_lieu, withholding_tax, other
  amount NUMERIC(14,4) NOT NULL,      -- signed cash: income +, tax/fees -
  currency VARCHAR(3),
  pay_date DATE,
  ex_date DATE,
  description TEXT,
  source VARCHAR(20) NOT NULL DEFAULT 'ib_flex',
  source_id VARCHAR(50),
  created_at TIMESTAMPTZ DEFAULT NOW(),
  CONSTRAINT uq_cash_transaction_source UNIQUE (source, source_id)
);

CREATE INDEX idx_cash_transaction_stock_date ON cash_transaction (stock_id, pay_date);

-- Added by migrations/add_opening_lot.sql (portfolio Decision 3B).
-- Shares with no buy in the trade history (transfers in from another broker);
-- read as synthetic BUYs at as_of by data_models.portfolio.
CREATE TABLE opening_lot (
  opening_lot_id SERIAL PRIMARY KEY,
  stock_id INT NOT NULL REFERENCES stocks(stock_id),
  quantity NUMERIC(14,4) NOT NULL CHECK (quantity > 0),
  cost_price NUMERIC(12,4) NOT NULL,
  commission NUMERIC(12,6) NOT NULL DEFAULT 0,
  as_of TIMESTAMPTZ NOT NULL,
  source VARCHAR(30) NOT NULL,
  note TEXT,
  created_at TIMESTAMPTZ DEFAULT NOW()
);
