-- =============================================================================
-- rosmerta fresh-create schema, part 3 of 3: trades and portfolio.
-- =============================================================================
-- Run after db/init.sql (it references stocks); db/rebuild.sh does this.
-- Originally applied to prod by db/db_scripts/migrations/add_positions.sql,
-- with trade.ib_trade_id from migrations/add_trade_ib_id.sql.
--
-- `trade` is the source of truth for portfolio analytics
-- (data_models/portfolio.py derives positions on every run); `fetch trades`
-- fills `transaction` + `trade` from the IB Flex Web Service. `transfer` and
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

  CONSTRAINT uq_trade_ib_trade_id UNIQUE (ib_trade_id)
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
