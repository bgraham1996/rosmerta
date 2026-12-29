"""
IB Flex Trades Fetcher — Historical executions into PostgreSQL
=============================================================
Pulls executed stock trades from Interactive Brokers' **Flex Web Service**
and persists them into the ``transaction`` + ``trade`` tables.

Why Flex (and not the Gateway)?
  IB's live ``reqExecutions`` API only returns roughly the last 7 days of
  fills. The Flex Web Service serves the full configured history of a saved
  *Flex Query* over HTTPS, so this fetcher needs **no** IB Gateway
  connection — only a Flex token, a Trades query id, and the DB.

Setup (one-time, in IB Account Management):
  1. Reports → Flex Queries → create an *Activity Flex Query* that includes
     the **Trades** section. Note its **Query ID**.
  2. Settings → enable the **Flex Web Service** and generate a **token**.
  3. Put both in ``.env``:
         IB_FLEX_TOKEN=...
         IB_FLEX_TRADES_QUERY_ID=...

Each IB ``Trade`` row maps to one ``transaction`` (type ``buy``/``sell``)
plus one ``trade`` row (stock_id, quantity, price, datetime). The Flex
``tradeID`` is stored in ``trade.ib_trade_id`` (see the
``add_trade_ib_id`` migration) so re-runs are idempotent.

Time zone: Flex ``dateTime`` values are naive wall-clock times in **US/Eastern**
(IB's statement time zone; e.g. fills land 09:30–16:00). They are localised to
``FLEX_TZ`` and stored as UTC, never left naive — a naive value would be stamped
with the DB session's zone (Europe/London) and land 4–5 h early.

Scope: stock (``STK``) trades only — the ``trade`` table is keyed to
``stocks``. Options/forex/other asset categories are skipped and logged.
"""

import logging
import time
from datetime import datetime
from urllib.request import urlopen
from urllib.error import URLError
import xml.etree.ElementTree as et

import pandas as pd
import psycopg2
from ib_insync import FlexReport

# IB's Flex Web Service. ib_insync's FlexReport.download() hard-codes the old
# ``gdcdyn`` ("g" data center) host, which no longer resolves on some networks
# (it CNAMEs to Akamai but the local resolver may fail it), while the ``ndcdyn``
# mirror resolves fine. IB's SendRequest response also hands back a GetStatement
# URL on gdcdyn, so we drive the exchange ourselves and rewrite the host. See
# _download_flex_report below.
# Flex reports execution times as naive US/Eastern wall-clock (see module doc).
FLEX_TZ = "America/New_York"

FLEX_HOST = "https://ndcdyn.interactivebrokers.com"
_FLEX_SEND_PATH = "/Universal/servlet/FlexStatementService.SendRequest"

# IB throttles repeat SendRequests for a query ("Statement could not be
# generated at this time. Please try again shortly.") for several minutes: a
# cold run succeeds at once, but a re-run soon after another request has to wait
# it out. These are the waits (seconds) between successive SendRequest attempts;
# attempts = len + 1 and total patience is their sum (~10 min here). A hard
# "too many failed attempts" lockout is never retried — that only deepens it.
_FLEX_SEND_BACKOFF = (15, 30, 60, 120, 180, 240)

# SendRequest errors that waiting can't fix, so they're never retried. Each
# entry pairs IB's error code with a phrase from its message (either matches)
# and the action that does fix it. Retrying an expired token for ten minutes
# (2026-12-17) only risked a lockout and hid the cause.
_FLEX_FATAL_ERRORS = (
    ("1012", "token has expired",
     "generate a new Flex Web Service token in the IB portal and update IB_FLEX_TOKEN in .env"),
    ("1015", "token is invalid",
     "check IB_FLEX_TOKEN in .env against the IB portal"),
    ("1014", "query is invalid",
     "check IB_FLEX_TRADES_QUERY_ID in .env against the IB portal"),
    ("1018", "too many",
     "wait ~15 min without requesting, then retry"),
)


# IB's soft throttle: it may simply work later, so callers can treat it as a
# warning rather than a failure.
_FLEX_THROTTLE = ("1001", "could not be generated")


class FlexThrottled(RuntimeError):
    """IB kept answering "could not be generated" until our patience ran out."""


def _is_soft_throttle(code, message):
    return ((code or "").strip() == _FLEX_THROTTLE[0]
            or _FLEX_THROTTLE[1] in (message or "").lower())


def _fatal_flex_error(code, message):
    """The fix for a SendRequest error that retrying won't cure, else None."""
    code, message = (code or "").strip(), (message or "").lower()
    for fatal_code, phrase, action in _FLEX_FATAL_ERRORS:
        if code == fatal_code or phrase in message:
            return action
    return None


def normalise_commission(value):
    """IB's ``ibCommission`` (negative cash, e.g. ``-1.000088``) as a positive
    cost, or None when absent/unparseable. A rebate comes out negative."""
    if value is None or value == "":
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return None if v != v else -v   # NaN → None


# IB Flex Cash Transactions ``type`` → our vendor-neutral txn_type.
CASH_TYPE_MAP = {
    "dividends": "dividend",
    "payment in lieu of dividends": "payment_in_lieu",
    "withholding tax": "withholding_tax",
}
CASH_COLUMNS = ['symbol', 'conid', 'listing_exchange', 'txn_type', 'amount', 'currency',
                'pay_date', 'ex_date', 'description', 'source_id']


def parse_cash_transactions(df):
    """Normalise a Flex ``CashTransaction`` DataFrame to ``CASH_COLUMNS``.

    Keeps ``DETAIL`` rows only when the report has a level-of-detail column
    (summary rows would double count). ``pay_date`` is the cash date
    (``dateTime``, else ``settleDate``/``reportDate``); ``source_id`` is IB's
    ``transactionID`` (falling back to ``actionID``). Pure; no DB.
    """
    if df is None or len(df) == 0:
        return pd.DataFrame(columns=CASH_COLUMNS)
    d = df.copy()
    if 'levelOfDetail' in d.columns:
        lod = d['levelOfDetail'].astype(str).str.upper()
        d = d[(lod == 'DETAIL') | (lod == '') | (lod == 'NAN')]

    def col(name):
        return d[name] if name in d.columns else pd.Series([None] * len(d), index=d.index)

    def to_date(series):
        text = series.astype(object).where(series.notna(), '').astype(str)
        text = text.str.replace(';', ' ').str.slice(0, 8)
        return pd.to_datetime(text, format='%Y%m%d', errors='coerce').dt.date

    def text_or_none(series):
        return pd.Series([None if v is None or v != v or str(v).strip() == '' else str(v)
                          for v in series], index=series.index, dtype=object)

    pay = to_date(col('dateTime'))
    for fallback in ('settleDate', 'reportDate'):
        pay = pay.where(pd.notna(pay), to_date(col(fallback)))
    ex = to_date(col('exDate'))
    raw_type = col('type').astype(object).where(col('type').notna(), '').astype(str)
    out = pd.DataFrame({
        'symbol': text_or_none(col('symbol')),
        'conid': pd.to_numeric(col('conid'), errors='coerce'),
        'listing_exchange': text_or_none(col('listingExchange')),
        'txn_type': pd.Series([CASH_TYPE_MAP.get(t.strip().lower(), 'other') for t in raw_type],
                              index=d.index),
        'amount': pd.to_numeric(col('amount'), errors='coerce'),
        'currency': text_or_none(col('currency')),
        'pay_date': pay,
        'ex_date': ex,
        'description': text_or_none(col('description')),
        'source_id': col('transactionID').astype(object).where(col('transactionID').notna(),
                                                                col('actionID')),
    })
    out['source_id'] = [None if v in (None, '') or v != v else str(v) for v in out['source_id']]
    out['ex_date'] = [None if v is None or v != v else v for v in out['ex_date']]
    out = out[out['amount'].notna()]
    return out[CASH_COLUMNS].reset_index(drop=True)


def load_report_file(path):
    """A ``FlexReport`` from a Flex XML file saved from the IB portal (a manual
    run, e.g. a custom date range the Web Service can't serve)."""
    data = open(path, 'rb').read()
    root = et.fromstring(data)
    if root.tag != "FlexQueryResponse":
        raise ValueError(f"{path} is not a Flex query response (root <{root.tag}>)")
    report = FlexReport()
    report.data = data
    report.root = root
    return report


class IBTradesFetcher:
    """
    Downloads a Trades Flex report from IB and stores stock executions
    into the ``transaction`` + ``trade`` tables.

    Mirrors ``IBStockDataFetcher``'s shape (DB connect, _get_or_create_stock,
    _save_*_to_db, context manager) but talks to the Flex Web Service over
    HTTPS instead of the IB Gateway.
    """

    def __init__(self, token, query_id, db_config=None):
        """
        Args:
            token:     IB Flex Web Service token.
            query_id:  Saved Trades Flex Query id.
            db_config: psycopg2 connection dict (see db_config.get_db_config).
                       If None, database features are disabled.
        """
        self.token = token
        self.query_id = query_id
        self.db_config = db_config
        self.db_conn = None
        self._stock_id_cache = {}
        # Why the last download failed (None after a success), so callers such
        # as the scheduled refresh can report the cause, not just "failed".
        self.last_error = None
        self.throttled = False    # last failure was only IB's soft throttle
        # The last Flex report downloaded or loaded (see download_trades).
        self.report = None

        self.logger = logging.getLogger(__name__)

    # ---------------------------------------------------------
    # Database Connection
    # ---------------------------------------------------------
    def connect_db(self):
        """Establish PostgreSQL connection. Returns True on success."""
        if not self.db_config:
            self.logger.warning("No db_config provided — database features disabled")
            return False
        try:
            self.db_conn = psycopg2.connect(**self.db_config)
            self.db_conn.autocommit = False
            self.logger.info("Connected to PostgreSQL")
            return True
        except Exception as e:
            self.logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False

    def disconnect(self):
        """Close the DB connection if open."""
        try:
            if self.db_conn and not self.db_conn.closed:
                self.db_conn.close()
                self.logger.info("Closed DB connection")
        except Exception as e:
            self.logger.error(f"Error closing DB connection: {e}")

    def _get_or_create_stock(self, symbol, exchange, currency, con_id=None):
        """
        Resolve a stock to its stock_id, matching by IB con_id first, then by
        symbol. Inserts a placeholder row if not found. Backfills ib_con_id on
        existing rows when we learn it. Returns the stock_id.

        The fallback matches on ``symbol`` alone: ``stocks`` is UNIQUE(symbol)
        (dedupe migration), and our rows carry a routing exchange (``SMART``)
        while Flex reports the listing exchange (``NYSE``). Matching on
        symbol+exchange missed the existing row and the placeholder INSERT then
        violated ``uq_stocks_symbol``, rolling back the whole trade batch.
        """
        if con_id and con_id in self._stock_id_cache:
            return self._stock_id_cache[con_id]

        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return None

        with self.db_conn.cursor() as cur:
            # Prefer the IB contract id — it's stable across symbol changes.
            if con_id:
                cur.execute(
                    "SELECT stock_id FROM stocks WHERE ib_con_id = %s",
                    (con_id,),
                )
                row = cur.fetchone()
                if row:
                    self._stock_id_cache[con_id] = row[0]
                    return row[0]

            cur.execute(
                "SELECT stock_id, ib_con_id FROM stocks WHERE symbol = %s",
                (symbol,),
            )
            row = cur.fetchone()
            if row:
                stock_id = row[0]
                # Backfill the con_id if we have it and the row is missing it.
                if con_id and row[1] is None:
                    cur.execute(
                        "UPDATE stocks SET ib_con_id = %s WHERE stock_id = %s",
                        (con_id, stock_id),
                    )
                    self.db_conn.commit()
                if con_id:
                    self._stock_id_cache[con_id] = stock_id
                return stock_id

            cur.execute(
                """INSERT INTO stocks (symbol, name, exchange, currency, ib_con_id)
                   VALUES (%s, %s, %s, %s, %s) RETURNING stock_id""",
                (symbol, symbol, exchange, currency, con_id),
            )
            stock_id = cur.fetchone()[0]
            self.db_conn.commit()
            self.logger.info(
                f"Created stock record: {symbol} ({exchange}) -> id {stock_id}"
            )
            if con_id:
                self._stock_id_cache[con_id] = stock_id
            return stock_id

    # ---------------------------------------------------------
    # Flex download
    # ---------------------------------------------------------
    def _download_flex_report(self):
        """
        Drive the two-step Flex Web Service exchange against ``FLEX_HOST`` and
        return a populated ``FlexReport``.

        Reimplements ib_insync's ``FlexReport.download`` so the request goes to
        the resolvable ``ndcdyn`` host (see FLEX_HOST note above) and so the
        GetStatement URL IB returns — which points back at ``gdcdyn`` — is
        rewritten to the same host. Retries the transient "Statement could not
        be generated at this time" throttle with backoff. Returns a FlexReport
        with ``root``/``data`` set, ready for ``topics()``/``df()``.
        """
        send_url = f"{FLEX_HOST}{_FLEX_SEND_PATH}?t={self.token}&q={self.query_id}&v=3"

        # Step 1: SendRequest → ReferenceCode + statement URL. The happy path
        # returns Success on the first call. IB throttles repeat requests for a
        # query with "could not be generated" and — if you keep hammering —
        # escalates to a "Too many failed attempts" token lockout that only more
        # waiting clears. So retry the soft throttle a couple of times with a
        # generous gap, but bail immediately on the lockout rather than deepen it.
        reference_code = base_url = None
        waits = _FLEX_SEND_BACKOFF
        attempts = len(waits) + 1
        for attempt in range(attempts):
            try:
                root = et.fromstring(urlopen(send_url, timeout=30).read())
                status = root.findtext("Status")
            except (URLError, TimeoutError, et.ParseError) as e:
                # Transient network/parse blip — treat like the soft throttle and retry.
                status, error_code, error_msg = None, None, f"network error: {e}"
            else:
                if status == "Success":
                    reference_code = root.findtext("ReferenceCode")
                    base_url = root.findtext("Url")
                    break
                error_code = root.findtext("ErrorCode")
                error_msg = root.findtext("ErrorMessage") or error_code or "unknown error"
                action = _fatal_flex_error(error_code, error_msg)
                if action:
                    # Not the soft throttle (expired/invalid token, bad query, or
                    # a lockout): retrying can't help and a lockout only deepens.
                    raise RuntimeError(f"Flex SendRequest refused: {error_msg} Fix: {action}.")

            if attempt == attempts - 1:
                kind = FlexThrottled if _is_soft_throttle(error_code, error_msg) else RuntimeError
                raise kind(
                    f"Flex SendRequest still failing after {attempts} attempts "
                    f"(~{sum(waits) // 60} min of retries): {error_msg}"
                )
            wait = waits[attempt]
            self.logger.warning(
                f"Flex SendRequest not ready ({error_msg}); attempt "
                f"{attempt + 1}/{attempts}, retrying in {wait}s"
            )
            time.sleep(wait)

        # IB returns a gdcdyn GetStatement URL; pin it to the resolvable host.
        base_url = base_url.replace("gdcdyn.interactivebrokers.com", "ndcdyn.interactivebrokers.com")

        # Step 2: poll GetStatement until the statement is ready.
        for _ in range(20):
            time.sleep(2)
            data = urlopen(f"{base_url}?q={reference_code}&t={self.token}").read()
            root = et.fromstring(data)
            if root.tag == "FlexQueryResponse":
                report = FlexReport()
                report.data = data
                report.root = root
                return report
            msg = (root[0].text if len(root) else root.text) or ""
            if "in progress" in msg or "generation in progress" in msg:
                continue
            raise RuntimeError(f"Flex GetStatement error: {msg}")
        raise RuntimeError("Flex GetStatement timed out waiting for the statement")

    def download_trades(self, report=None):
        """
        Download the Trades Flex report (or use ``report``, e.g. from
        ``load_report_file``) and return its ``Trade`` rows as a DataFrame (one
        row per execution). Returns None on failure or if the report has no
        Trade section. The report is kept as ``self.report`` so its other
        sections (Cash Transactions) can be read without another request.
        """
        self.last_error = None
        self.throttled = False
        self.report = None
        if report is None:
            try:
                report = self._download_flex_report()
            except Exception as e:
                self.last_error = str(e)
                self.throttled = isinstance(e, FlexThrottled)
                self.logger.error(f"Flex download failed: {e}")
                return None
        self.report = report

        topics = report.topics()
        if 'Trade' not in topics:
            self.logger.warning(
                f"No 'Trade' section in Flex report (topics: {sorted(topics)}). "
                "Check the query includes the Trades section."
            )
            return None

        df = report.df('Trade')
        if df is None or df.empty:
            self.logger.warning("Flex report contained no trades")
            return None

        self.logger.info(f"Downloaded {len(df)} trade rows from Flex")
        return df

    # ---------------------------------------------------------
    # Persistence
    # ---------------------------------------------------------
    @staticmethod
    def _parse_dt(value):
        """Parse a Flex date/time value into a datetime, tolerant of formats.

        Flex emits dates/times in whatever format the query is configured for,
        commonly ``20240115``, ``20240115;103000`` or ``2024-01-15 10:30:00``.
        """
        if value is None or value == "":
            return None
        if isinstance(value, datetime):
            return value
        text = str(value).replace(';', ' ').strip()
        ts = pd.to_datetime(text, errors='coerce')
        if pd.isna(ts):
            ts = pd.to_datetime(text, format='%Y%m%d', errors='coerce')
        return None if pd.isna(ts) else ts.to_pydatetime()

    @classmethod
    def _parse_exec_dt(cls, value):
        """Parse a Flex execution time into a tz-aware **UTC** datetime.

        Naive values are Flex wall-clock times in ``FLEX_TZ`` (US/Eastern) and
        are localised there first (DST-aware); already tz-aware values are just
        converted. Returns None when the value can't be parsed.
        """
        dt = cls._parse_dt(value)
        if dt is None:
            return None
        ts = pd.Timestamp(dt)
        if ts.tzinfo is None:
            ts = ts.tz_localize(FLEX_TZ)
        return ts.tz_convert("UTC").to_pydatetime()

    def _existing_trade_ids(self):
        """Return the set of ib_trade_id values already in the trade table."""
        with self.db_conn.cursor() as cur:
            cur.execute("SELECT ib_trade_id FROM trade WHERE ib_trade_id IS NOT NULL")
            return {row[0] for row in cur.fetchall()}

    def _save_trades_to_db(self, df):
        """
        Insert new stock trades as transaction + trade pairs.

        Skips rows whose ``tradeID`` is already stored (idempotent) and rows
        that aren't stock executions. Returns a summary dict with counts.
        """
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return None

        existing = self._existing_trade_ids()
        inserted = skipped_dup = skipped_non_stock = errors = backfilled = 0

        try:
            with self.db_conn.cursor() as cur:
                for row in df.itertuples(index=False):
                    asset_cat = str(getattr(row, 'assetCategory', '') or '').upper()
                    if asset_cat and asset_cat != 'STK':
                        skipped_non_stock += 1
                        continue

                    trade_id = str(getattr(row, 'tradeID', '') or '')
                    commission = normalise_commission(getattr(row, 'ibCommission', None))
                    commission_ccy = getattr(row, 'ibCommissionCurrency', None) or None
                    if trade_id and trade_id in existing:
                        skipped_dup += 1
                        if commission is not None:
                            # Rows stored before the query had ibCommission.
                            cur.execute(
                                """UPDATE trade SET commission = %s, commission_currency = %s
                                   WHERE ib_trade_id = %s AND commission IS NULL""",
                                (commission, commission_ccy, trade_id),
                            )
                            backfilled += cur.rowcount or 0
                        continue

                    symbol = getattr(row, 'symbol', None)
                    buy_sell = str(getattr(row, 'buySell', '') or '').upper()
                    if not symbol or buy_sell not in ('BUY', 'SELL'):
                        self.logger.warning(
                            f"Skipping unusable trade row (symbol={symbol}, "
                            f"buySell={buy_sell}, tradeID={trade_id})"
                        )
                        errors += 1
                        continue

                    con_id = getattr(row, 'conid', None)
                    con_id = int(con_id) if con_id not in (None, '') else None
                    exchange = (
                        getattr(row, 'listingExchange', None)
                        or getattr(row, 'exchange', None)
                        or 'SMART'
                    )
                    currency = getattr(row, 'currency', None) or 'USD'

                    stock_id = self._get_or_create_stock(
                        symbol, exchange, currency, con_id=con_id
                    )
                    if not stock_id:
                        errors += 1
                        continue

                    raw_dt = getattr(row, 'dateTime', None) or getattr(row, 'tradeDate', None)
                    # Stored as UTC (Flex times are US/Eastern wall-clock).
                    trade_dt = self._parse_exec_dt(raw_dt)
                    # Some Trades queries emit only dateTime (no tradeDate column);
                    # fall back to the execution's *exchange-local* date so
                    # transaction_date isn't NULL (and isn't shifted by UTC).
                    trade_date = (self._parse_dt(getattr(row, 'tradeDate', None))
                                  or self._parse_dt(raw_dt))
                    quantity = int(abs(float(getattr(row, 'quantity', 0) or 0)))
                    price = getattr(row, 'tradePrice', None)

                    # transaction (parent) → trade (stock leg)
                    cur.execute(
                        """INSERT INTO transaction (transaction_type, transaction_date)
                           VALUES (%s, %s) RETURNING transaction_id""",
                        (buy_sell.lower(),
                         trade_date.date() if trade_date else None),
                    )
                    transaction_id = cur.fetchone()[0]

                    cur.execute(
                        """INSERT INTO trade
                               (transaction_id, trade_type, stock_id, stock_quantity,
                                stock_price, trade_datetime, ib_trade_id,
                                commission, commission_currency)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                        (transaction_id, buy_sell, stock_id, quantity,
                         price, trade_dt, trade_id or None,
                         commission, commission_ccy),
                    )
                    inserted += 1
                    if trade_id:
                        existing.add(trade_id)

            self.db_conn.commit()
        except Exception as e:
            self.db_conn.rollback()
            self.logger.error(f"Error saving trades to DB (rolled back): {e}")
            return None

        summary = {
            'inserted': inserted,
            'skipped_duplicate': skipped_dup,
            'skipped_non_stock': skipped_non_stock,
            'errors': errors,
            'commission_backfilled': backfilled,
        }
        self.logger.info(f"Trade ingest summary: {summary}")
        return summary

    def _save_cash_transactions(self, cash):
        """Insert normalised cash transactions (``parse_cash_transactions``).

        Idempotent on ``(source, source_id)``: rows already stored are skipped
        by ``ON CONFLICT DO NOTHING``. Returns ``{cash_inserted, cash_skipped}``,
        or None when the save failed and was rolled back.
        """
        if cash is None or cash.empty:
            return {'cash_inserted': 0, 'cash_skipped': 0}
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return None
        inserted = skipped = 0
        try:
            with self.db_conn.cursor() as cur:
                for r in cash.itertuples(index=False):
                    stock_id = None
                    if r.symbol:
                        con_id = int(r.conid) if r.conid == r.conid and r.conid is not None else None
                        stock_id = self._get_or_create_stock(
                            r.symbol, r.listing_exchange or 'SMART', r.currency or 'USD',
                            con_id=con_id)
                    cur.execute(
                        """INSERT INTO cash_transaction
                               (stock_id, txn_type, amount, currency, pay_date, ex_date,
                                description, source, source_id)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, 'ib_flex', %s)
                           ON CONFLICT (source, source_id) DO NOTHING""",
                        (stock_id, r.txn_type, float(r.amount), r.currency, r.pay_date,
                         r.ex_date, r.description, r.source_id),
                    )
                    if cur.rowcount:
                        inserted += 1
                    else:
                        skipped += 1
            self.db_conn.commit()
        except Exception as e:
            self.db_conn.rollback()
            self.logger.error(f"Error saving cash transactions (rolled back): {e}")
            return None
        return {'cash_inserted': inserted, 'cash_skipped': skipped}

    def get_trades(self, start_date=None, end_date=None, save_to_db=True, report=None):
        """
        Download trades from Flex, optionally filter to a date window, and
        persist them.

        Args:
            start_date / end_date: optional 'YYYY-MM-DD' bounds applied to the
                trade date (the Flex query itself defines the overall period).
            save_to_db: persist to PostgreSQL when a db_config was provided.

        Returns:
            (DataFrame of trades, summary dict | None). The DataFrame is the
            filtered set of trades; the summary is the DB ingest result, or
            None when not saved.
        """
        df = self.download_trades(report)
        if df is None or df.empty:
            return None, None

        # Optional client-side date filtering on top of the query's period.
        if (start_date or end_date) and 'tradeDate' in df.columns:
            dates = df['tradeDate'].map(self._parse_dt)
            mask = pd.Series(True, index=df.index)
            if start_date:
                mask &= dates >= pd.to_datetime(start_date)
            if end_date:
                mask &= dates <= pd.to_datetime(end_date)
            df = df[mask].reset_index(drop=True)

        summary = None
        if save_to_db and self.db_config:
            if not self.db_conn or self.db_conn.closed:
                self.connect_db()
            summary = self._save_trades_to_db(df)
            if summary is not None and self.report is not None \
                    and 'CashTransaction' in self.report.topics():
                cash = parse_cash_transactions(self.report.df('CashTransaction'))
                cash_summary = self._save_cash_transactions(cash)
                if cash_summary is None:
                    summary['cash_error'] = True
                else:
                    summary.update(cash_summary)

        return df, summary

    # ---------------------------------------------------------
    # Context Manager
    # ---------------------------------------------------------
    def __enter__(self):
        if self.db_config:
            self.connect_db()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.disconnect()

    def __del__(self):
        try:
            self.disconnect()
        except Exception:
            pass


# =============================================================
# Convenience function
# =============================================================
def fetch_trades(token, query_id, start_date=None, end_date=None, db_config=None):
    """
    Quick one-shot Flex trades fetch without managing the class.

    Args:
        token:      IB Flex Web Service token.
        query_id:   Trades Flex Query id.
        start_date: optional 'YYYY-MM-DD' lower bound on trade date.
        end_date:   optional 'YYYY-MM-DD' upper bound on trade date.
        db_config:  PostgreSQL connection dict, or None to skip DB.

    Returns:
        (DataFrame, summary dict | None)
    """
    fetcher = IBTradesFetcher(token=token, query_id=query_id, db_config=db_config)
    try:
        return fetcher.get_trades(start_date, end_date)
    finally:
        fetcher.disconnect()


# =============================================================
# Example usage
# =============================================================
if __name__ == "__main__":
    from utils.logs import setup_logging
    setup_logging()
    import os
    from dotenv import load_dotenv
    from db_config import get_db_config

    load_dotenv()
    TOKEN = os.getenv('IB_FLEX_TOKEN')
    QUERY_ID = os.getenv('IB_FLEX_TRADES_QUERY_ID')
    DB_CONFIG = get_db_config()

    df, summary = fetch_trades(TOKEN, QUERY_ID, db_config=DB_CONFIG)
    if df is not None:
        print(f"\nTrades: {df.shape}")
        print(df.head())
        print(f"\nIngest: {summary}")
