-- =============================================================
-- Migration: allow CASH (FX pairs) in stocks.sec_type
-- =============================================================
-- Board item "Exchange rate data acquisition" (Cycle 6). Exchange rates are
-- stored like everything else: one `stocks` row per pair, candles in
-- price_bars. A CASH row uses the normalised market-convention symbol
-- (GBPUSD, EURUSD, EURGBP: base then quote), exchange 'IDEALPRO' and
-- currency = the quote currency. IB's Forex('GBPUSD') / localSymbol 'GBP.USD'
-- is mapped in at ingestion (price_retrival/ib_api.py), so the DB stays
-- vendor-agnostic.
--
-- Pure DDL, idempotent, additive (only widens the allowed set). The matching
-- create-bundle change is in db/init.sql.

ALTER TABLE stocks DROP CONSTRAINT IF EXISTS ck_stocks_sec_type;
ALTER TABLE stocks
    ADD CONSTRAINT ck_stocks_sec_type
    CHECK (sec_type IN ('STK', 'FUTROOT', 'FUT', 'CONTFUT', 'CASH'));

COMMENT ON COLUMN stocks.sec_type IS
    'Row kind: STK (equity), FUTROOT (futures root/organizing parent), FUT (specific futures contract), CONTFUT (derived continuous series), CASH (FX pair, e.g. GBPUSD).';

DO $$
BEGIN
    RAISE NOTICE 'sec_type now allows STK/FUTROOT/FUT/CONTFUT/CASH.';
END $$;
