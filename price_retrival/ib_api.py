"""
IB Stock Data Fetcher - Hourly Bars with PostgreSQL Integration
===============================================================
Fetches hourly OHLCV data from Interactive Brokers and stores
it in the PostgreSQL database on the Ubuntu server.

Key changes from the original 1-minute bar fetcher:
  - Bar size changed to '1 hour'
  - Chunking increased to 30 days per request (IB allows up to 365 days for hourly)
  - Added PostgreSQL integration for direct database inserts
  - Currency parameter added to support future multi-market expansion
  - Default port set to 4001 (IB Gateway) since gateway runs on the Mac
"""

import pandas as pd
from datetime import date, datetime, timedelta, timezone
from ib_insync import *
import logging
import nest_asyncio
import psycopg2

from price_retrival.ohlcv_store import read_bars, upsert_bars
from price_retrival import futures as futures_registry

# Allow nested event loops (needed if running from Jupyter/IPython)
nest_asyncio.apply()


# ---------------------------------------------------------------------------
# Bar-size-aware retrieval helpers (board item "Bar-size aware IB retrieval")
# ---------------------------------------------------------------------------
# IB caps how much history one reqHistoricalData call returns (by bar count /
# pacing). A 1-minute request packs ~60x the bars of an hourly one, so the
# per-request window must shrink as the bar size shrinks. Values are the max
# number of DAYS of history to ask for in a single chunk; the existing
# day-based chunk arithmetic is reused unchanged.
_CHUNK_DAYS = {
    '1 min': 1,
    '5 mins': 5,
    '15 mins': 10,
    '30 mins': 20,
    '1 hour': 30,
    '1 day': 365,      # IB's longest duration in days ("365 D"); used for FX daily bars
}

# Step the chunk window back by exactly one bar between requests, so successive
# chunks neither leave a gap (a fixed 1-hour step would skip 59 minutes of
# 1-minute bars) nor matter if they overlap (the upsert de-dups last-wins).
_BAR_INTERVAL = {
    '1 min': timedelta(minutes=1),
    '5 mins': timedelta(minutes=5),
    '15 mins': timedelta(minutes=15),
    '30 mins': timedelta(minutes=30),
    '1 hour': timedelta(hours=1),
    '1 day': timedelta(days=1),
}

# IB barSizeSetting strings this fetcher supports, smallest first.
SUPPORTED_BAR_SIZES = tuple(_CHUNK_DAYS)


#: The stocks.exchange value that marks an FX pair (sec_type 'CASH'): IB's FX venue.
FX_EXCHANGE = 'IDEALPRO'


def is_fx(exchange):
    """True when a stocks row's exchange marks it as an FX pair."""
    return str(exchange or '').upper() == FX_EXCHANGE


def fx_symbol(pair):
    """Normalised pair symbol (``'GBP.USD'`` / ``'gbpusd'`` -> ``'GBPUSD'``).

    The DB stores the market-convention symbol, base then quote; IB's
    ``localSymbol`` form (``GBP.USD``) is mapped in here.
    """
    sym = str(pair).replace('.', '').replace('/', '').strip().upper()
    if len(sym) != 6 or not sym.isalpha():
        raise ValueError(f"FX pair must be six letters, base then quote (e.g. GBPUSD), got {pair!r}")
    return sym


def _chunk_days(bar_size):
    """Max days of history to request per chunk for ``bar_size``.

    Raises ``ValueError`` for an unsupported size so a bad request fails loudly
    rather than sending IB a duration it will reject (or silently truncate).
    """
    try:
        return _CHUNK_DAYS[bar_size]
    except KeyError:
        raise ValueError(
            f"Unsupported bar_size {bar_size!r}; "
            f"supported: {', '.join(SUPPORTED_BAR_SIZES)}"
        )


def _bar_interval(bar_size):
    """The ``timedelta`` of one ``bar_size`` bar (chunk step-back amount)."""
    return _BAR_INTERVAL[bar_size]


def _as_utc_bound(value):
    """Normalise a fetch bound to a **tz-aware UTC** ``datetime``.

    Accepts a ``'YYYY-MM-DD'`` string, a ``date`` or a ``datetime``. Dates and
    date strings become UTC midnight; a naive ``datetime`` is taken as UTC; an
    aware one is converted. Keeping bounds aware means every ``endDateTime``
    sent to IB carries an explicit zone (IB Warning 2174: implied time zones
    are being removed from the API).
    """
    if isinstance(value, str):
        value = datetime.strptime(value, '%Y-%m-%d')
    if not isinstance(value, datetime):          # a plain date
        value = datetime(value.year, value.month, value.day)
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _fetch_log_type(bar_size):
    """``fetch_log.data_type`` label for a bar size.

    ``'1 hour'`` keeps the legacy ``'price_hourly'`` label so existing
    fetch_log queries/history stay valid; other sizes become
    ``'price_<size>'`` (e.g. ``'1 min'`` -> ``'price_1_min'``).
    """
    return 'price_hourly' if bar_size == '1 hour' else 'price_' + bar_size.replace(' ', '_')


class IBStockDataFetcher:
    """
    Fetches hourly OHLCV bar data from Interactive Brokers
    and optionally stores it directly into PostgreSQL.
    """

    def __init__(self, host='127.0.0.1', port=4001, client_id=1, db_config=None):
        """
        Args:
            host:       IB Gateway host (Mac Mini IP if running from server).
            port:       4001 = IB Gateway paper, 4000 = live.
            client_id:  Unique client ID for this connection.
            db_config:  Dict with PostgreSQL connection params, e.g.:
                        {'host': '192.168.x.x', 'port': 5432,
                         'dbname': 'stocks', 'user': 'stock_user',
                         'password': '...'}
                        If None, database features are disabled.
        """
        self.host = host
        self.port = port
        self.client_id = client_id
        self.db_config = db_config
        self.ib = None
        self.db_conn = None
        self.last_error = None          # why the last fetch returned None
        self.connection_lost = False

        self.logger = logging.getLogger(__name__)

        self._initialize_ib()

    # ---------------------------------------------------------
    # IB Connection
    # ---------------------------------------------------------
    def _initialize_ib(self):
        """Initialize IB instance with proper event loop handling."""
        try:
            get_ipython()
            self.ib = IB()
            self.ib.RaiseRequestErrors = True
        except NameError:
            self.ib = IB()

    def connect(self):
        """Connect to IB Gateway/TWS. Returns True on success."""
        try:
            if self.ib is None:
                self._initialize_ib()

            if not self.ib.isConnected():
                # readonly: otherwise ib_insync asks for the order lists, and a
                # read-only Gateway pops up a "write access" dialog and stalls.
                self.ib.connect(self.host, self.port,
                                clientId=self.client_id, timeout=10, readonly=True)
                self.logger.info(f"Connected to IB on {self.host}:{self.port}")
                self.ib.sleep(1)
                return True
            else:
                self.logger.info("Already connected to IB")
                return True
        except Exception as e:
            self.logger.error(f"Failed to connect to IB: {e}")
            try:
                if self.ib:
                    self.ib.disconnect()
            except Exception:
                pass
            return False

    def disconnect(self):
        """Disconnect from IB and close DB connection."""
        try:
            if self.ib and self.ib.isConnected():
                self.ib.disconnect()
                self.logger.info("Disconnected from IB")
        except Exception as e:
            self.logger.error(f"Error during IB disconnect: {e}")

        try:
            if self.db_conn and not self.db_conn.closed:
                self.db_conn.close()
                self.logger.info("Closed DB connection")
        except Exception as e:
            self.logger.error(f"Error closing DB connection: {e}")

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

    def _get_or_create_stock(self, symbol, exchange, currency):
        """
        Look up a stock by symbol. If it doesn't exist, insert a placeholder
        row. Returns the stock_id.

        Symbols are unique in ``stocks`` (``uq_stocks_symbol``); the exchange
        is metadata. Matching on symbol + exchange missed rows created by other
        ingesters with a real exchange (e.g. OKLO, created by the trades import
        as NYSE), then the insert hit the unique constraint (2026-12-14).
        """
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return None

        with self.db_conn.cursor() as cur:
            cur.execute(
                "SELECT stock_id FROM stocks WHERE symbol = %s",
                (symbol,)
            )
            row = cur.fetchone()
            if row:
                return row[0]

            # Insert new stock (name can be updated later). An FX pair gets
            # sec_type 'CASH' and a 'GBP/USD'-style name.
            fx = is_fx(exchange)
            cur.execute(
                """INSERT INTO stocks (symbol, name, exchange, currency, sec_type)
                   VALUES (%s, %s, %s, %s, %s) RETURNING stock_id""",
                (symbol, f"{symbol[:3]}/{symbol[3:]}" if fx else symbol, exchange,
                 currency, 'CASH' if fx else 'STK')
            )
            stock_id = cur.fetchone()[0]
            self.db_conn.commit()
            self.logger.info(f"Created stock record: {symbol} ({exchange}) -> id {stock_id}")
            return stock_id

    @staticmethod
    def _candles(df):
        """An ib-insync DataFrame as ``(ts, o, h, l, c, v)`` tuples."""
        def ts(value):
            # Daily bars arrive as plain dates (naive midnight once in a frame).
            # A naive value would be read in the DB session's zone (Europe/London)
            # and land an hour off in summer, so pin it to UTC midnight.
            value = pd.Timestamp(value)
            return value.tz_localize('UTC') if value.tzinfo is None else value

        # FX MIDPOINT bars carry volume -1 (none); price_bars.volume is NOT NULL.
        return [
            (ts(row.date), row.open, row.high, row.low, row.close, max(int(row.volume), 0))
            for row in df.itertuples()
        ]

    #: What the last ``get_hourly_bars`` did about a changed price scale, or None.
    last_rebase = None

    def _rebase_if_rescaled(self, stock_id, ticker, df, end_date, exchange,
                            currency, bar_size):
        """Replace the whole stored history when IB has rescaled it.

        Compares ``df`` with the stored bars it overlaps (``price_basis``).
        Returns False when the scales match, leaving ``df`` to be saved as
        usual. Otherwise it refetches everything from the first stored bar,
        backs the old bars up to a CSV in the log directory, writes the new
        ones in one transaction and returns True.

        Raises when the refetch is incomplete, and nothing is saved then, not
        even ``df``: saving it would hide the mismatch from the next run.
        """
        from price_retrival import price_basis
        from utils.logs import default_log_dir

        fetched = self._candles(df)
        overlap = [r[1:] for r in read_bars(self.db_conn, stock_id, bar_size,
                                            start=fetched[0][0], end=fetched[-1][0])]
        factor = price_basis.basis_factor(overlap, fetched)
        if factor is None:
            return False

        stored = [r[1:] for r in read_bars(self.db_conn, stock_id, bar_size)]
        self.logger.warning(
            f"{ticker} {bar_size}: stored prices are {factor:.4f}x IB's, so IB has rescaled "
            f"its history (a split or spin-off). Refetching all {len(stored)} bars")
        # Close the read transaction: the refetch can take minutes.
        self.db_conn.rollback()
        start = pd.Timestamp(stored[0][0]).tz_convert('UTC').date().isoformat()
        # Stored bars can run past a historical window that found the mismatch.
        last = datetime.now(timezone.utc) + timedelta(days=1)
        full = self.get_hourly_bars(ticker, start, max(end_date, last), exchange=exchange,
                                    currency=currency, save_to_db=False, bar_size=bar_size)
        if full is None or full.empty:
            raise RuntimeError(f"{ticker}: IB has rescaled its history by {factor:.4f} but the "
                               "refetch returned nothing; no bars saved")
        try:
            candles, rescaled = price_basis.rebuilt_candles(stored, self._candles(full))
        except ValueError as e:
            raise RuntimeError(f"{ticker}: IB has rescaled its history by {factor:.4f} but {e}; "
                               "no bars saved") from e
        backup = price_basis.write_backup(
            default_log_dir() / 'price_basis',
            f"{ticker}_{bar_size.replace(' ', '')}_{date.today():%Y-%m-%d}", stored)
        upsert_bars(self.db_conn, stock_id, candles, bar_size=bar_size)
        self.last_rebase = (f"IB rescaled its history by {factor:.4f} (split or spin-off): "
                            f"replaced {len(candles)} {bar_size} bars; refetch dividends too")
        self.logger.warning(f"{ticker}: {self.last_rebase}. {rescaled} bar(s) IB didn't return "
                            f"were rescaled. Old bars: {backup}")
        return True

    def _save_bars_to_db(self, stock_id, df, bar_size='1 hour'):
        """
        Upsert bars into ``price_bars`` at the given ``bar_size``.

        Thin IB adapter over the source-agnostic candle store: it converts the
        ib-insync DataFrame into ``(ts, o, h, l, c, v)`` tuples and delegates
        the actual upsert to ``ohlcv_store.upsert_bars`` so IB, futures,
        and any future non-IB source share one write path. ON CONFLICT still
        handles re-fetches gracefully.
        """
        if not self.db_conn or self.db_conn.closed:
            if not self.connect_db():
                return False

        candles = self._candles(df)

        try:
            n = upsert_bars(self.db_conn, stock_id, candles, bar_size=bar_size)
            self.logger.info(
                f"Saved {n} {bar_size} bars to database for stock_id={stock_id}"
            )
            return True
        except Exception as e:
            self.logger.error(f"Error saving bars to DB: {e}")
            return False

    def _log_fetch(self, stock_id, data_type, fetch_start, fetch_end,
                   bars_fetched, status='success', error_message=None):
        """Record a fetch operation in the fetch_log table."""
        if not self.db_conn or self.db_conn.closed:
            return

        try:
            with self.db_conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO fetch_log
                       (stock_id, data_type, fetch_start, fetch_end,
                        bars_fetched, status, error_message)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                    (stock_id, data_type, fetch_start, fetch_end,
                     bars_fetched, status, error_message)
                )
            self.db_conn.commit()
        except Exception as e:
            self.logger.error(f"Error logging fetch: {e}")
            self.db_conn.rollback()

    # ---------------------------------------------------------
    # Data Fetching
    # ---------------------------------------------------------
    def get_hourly_bars(self, ticker, start_date, end_date,
                        exchange='SMART', currency='USD',
                        save_to_db=True, bar_size='1 hour'):
        """
        Fetch OHLCV bar data for a stock at a given ``bar_size``.

        Args:
            ticker:     Stock ticker symbol (e.g. 'AAPL', 'MSFT'), or an FX
                        pair (e.g. 'GBPUSD') when ``exchange`` is 'IDEALPRO'.
            start_date: Start date as 'YYYY-MM-DD' string or datetime.
            end_date:   End date as 'YYYY-MM-DD' string or datetime.
            exchange:   IB exchange routing. Default 'SMART'. 'IDEALPRO'
                        fetches an FX pair: a ``Forex`` contract, MIDPOINT
                        bars (FX has no trades), all hours (``useRTH=False``),
                        volume stored as 0. ``currency`` is then the quote
                        currency (the pair's last three letters).
            currency:   Contract currency. Default 'USD'.
            save_to_db: If True and db_config was provided, save bars
                        directly to PostgreSQL.
            bar_size:   IB barSizeSetting — one of ``SUPPORTED_BAR_SIZES``
                        ('1 min', '5 mins', '15 mins', '30 mins', '1 hour',
                        '1 day'). Daily bars are stored at UTC midnight of
                        the bar's date.
                        Default '1 hour' (the method name is historical). The
                        per-request window shrinks for finer sizes (see
                        ``_CHUNK_DAYS``); ``useRTH=True`` is kept, so sub-hourly
                        equity bars cover regular trading hours only.

        Returns:
            pd.DataFrame with columns: date, open, high, low, close, volume.
            None when there is nothing: ``last_error`` then says why, or is
            None if IB answered and simply had no bars. ``connection_lost``
            is True when the Gateway was the problem, so trying again may work.
        """
        self.last_error, self.connection_lost = None, False
        try:
            # Validate bar size up front (loud failure beats an IB rejection).
            try:
                chunk_days = _chunk_days(bar_size)
            except ValueError as e:
                self.logger.error(str(e))
                self.last_error = str(e)
                return None

            # Ensure IB connection
            if not self.ib.isConnected():
                if not self.connect():
                    self.last_error = f"Could not connect to IB at {self.host}:{self.port}"
                    self.connection_lost = True
                    return None

            # Parse dates to tz-aware UTC bounds. IB is dropping "implied time
            # zone" support (Warning 2174: "will be removed in the next API
            # release"), so every endDateTime we send must carry an explicit
            # zone. ib_insync formats an aware datetime as 'YYYYMMDD HH:MM:SS UTC';
            # a naive one would be converted using this machine's local zone.
            start_date = _as_utc_bound(start_date)
            end_date = _as_utc_bound(end_date)

            # Create and qualify the contract
            fx = is_fx(exchange)
            if fx:
                ticker = fx_symbol(ticker)
                currency = ticker[3:]
                contract = Forex(ticker, exchange=FX_EXCHANGE)
            else:
                contract = Stock(ticker, exchange, currency)
            qualified = self.ib.qualifyContracts(contract)
            if not qualified:
                self.last_error = f"IB doesn't recognise {ticker} on {exchange}"
                if not self.ib.isConnected():
                    raise ConnectionError("Gateway connection lost")
                self.logger.error(f"Could not qualify contract for {ticker}")
                return None
            contract = qualified[0]

            # Fetch newest-first in per-bar-size chunks (finer bars -> smaller
            # window; see _CHUNK_DAYS) to stay within IB's bar-count/pacing caps.
            all_bars = []
            current_end = end_date
            step = _bar_interval(bar_size)

            while current_end > start_date:
                request_days = min(chunk_days, (current_end - start_date).days + 1)
                duration_str = f"{request_days} D"

                self.logger.info(
                    f"Fetching {ticker} {bar_size} bars: "
                    f"chunk ending {current_end.strftime('%Y%m%d %H:%M:%S')} UTC, "
                    f"duration {duration_str}"
                )

                bars = self.ib.reqHistoricalData(
                    contract,
                    endDateTime=current_end,   # tz-aware UTC -> explicit zone
                    durationStr=duration_str,
                    barSizeSetting=bar_size,
                    whatToShow='MIDPOINT' if fx else 'TRADES',
                    useRTH=not fx,
                    formatDate=1,
                    keepUpToDate=False,
                    timeout=60
                )

                if bars:
                    all_bars.extend(bars)
                    # Move the window back one bar past the earliest we received.
                    # Stay tz-aware: equity bars arrive tz-aware in the Gateway's
                    # zone; stripping tzinfo here is what forced the implied-zone
                    # requests.
                    current_end = self._to_utc(bars[0].date) - step
                elif not self.ib.isConnected():
                    # Not an empty period: stop, or the hole would be saved over
                    raise ConnectionError("Gateway connection lost")
                else:
                    # Don't truncate the backfill on an empty chunk (a holiday, or
                    # an IB "no data" response for a window ending mid-session):
                    # step the window back one full chunk and keep going toward
                    # start_date instead of breaking. Mirrors the futures path.
                    self.logger.warning(
                        f"No data for period ending {current_end}; "
                        f"stepping back {request_days}d and continuing"
                    )
                    current_end = current_end - timedelta(days=request_days)
                    self.ib.sleep(1)
                    continue

                # Rate-limit courtesy
                self.ib.sleep(1)

                if current_end <= start_date:
                    break

            if not all_bars:
                self.logger.warning(f"No data retrieved for {ticker}")
                return None

            # Build DataFrame
            df = util.df(all_bars)
            df = df[['date', 'open', 'high', 'low', 'close', 'volume']]
            df['date'] = pd.to_datetime(df['date'])

            # Filter to requested range
            mask = (df['date'].dt.date >= start_date.date()) & \
                   (df['date'].dt.date <= end_date.date())
            df = df[mask].sort_values('date').reset_index(drop=True)

            self.logger.info(f"Retrieved {len(df)} {bar_size} bars for {ticker}")

        except Exception as e:
            self.logger.error(f"Error fetching data for {ticker}: {e}")
            self.last_error = str(e) or type(e).__name__
            self.connection_lost = isinstance(e, ConnectionError) or not self.ib.isConnected()
            return None

        # Persist outside the fetch's catch-all: a failed save must surface as
        # an error, not look like "no data". (On 2026-12-14 OKLO's 8,864 bars
        # were dropped and the bulk/refresh reported "empty".)
        if save_to_db and self.db_config:
            self.last_rebase = None
            if not self.db_conn or self.db_conn.closed:
                self.connect_db()
            try:
                stock_id = self._get_or_create_stock(
                    ticker, FX_EXCHANGE if fx else contract.exchange, currency
                )
                if not stock_id:
                    raise RuntimeError(f"no stocks row for {ticker} (DB unavailable?)")
                # FX has no splits.
                rebased = not fx and not df.empty and self._rebase_if_rescaled(
                    stock_id, ticker, df, end_date, exchange, currency, bar_size)
                if not rebased and not self._save_bars_to_db(stock_id, df, bar_size=bar_size):
                    raise RuntimeError(f"saving {len(df)} {bar_size} bars for {ticker} "
                                       "to price_bars failed (see the error above)")
                self._log_fetch(
                    stock_id, _fetch_log_type(bar_size),
                    start_date, end_date,
                    len(df), 'success'
                )
            except Exception:
                if self.db_conn and not self.db_conn.closed:
                    self.db_conn.rollback()
                raise

        return df

    # ---------------------------------------------------------
    # Futures (contracts-as-stocks) — Phase A: single named contract
    # ---------------------------------------------------------
    @staticmethod
    def _to_utc(dt):
        """Normalise an IB bar timestamp to a **tz-aware UTC** datetime.

        IB returns futures bars tz-aware in exchange-local time (e.g. CME /
        Central). We keep tzinfo as UTC rather than dropping it: ``price_hourly.
        timestamp`` is ``TIMESTAMPTZ``, so a *naive* value would be reinterpreted
        in the DB session timezone (observed: ``Europe/London``) and land at the
        wrong instant (e.g. a 22:00Z bar stored as 21:00Z in summer). Passing a
        tz-aware UTC value stores the exact instant regardless of session tz, and
        ``data_models.Asset`` queries this column with UTC-aware bounds, so true
        instants are what the analysis layer compares against. A naive input is
        assumed already-UTC. (The equity path stores tz-aware exchange-local
        timestamps — ``_save_bars_to_db`` passes ``row.date`` with tzinfo intact — so
        its instants are correct; it also uses this helper for pagination so each
        ``endDateTime`` is sent with an explicit zone.)
        """
        if getattr(dt, 'tzinfo', None) is None:
            d = dt if isinstance(dt, datetime) else datetime(dt.year, dt.month, dt.day)
            return d.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def get_futures_hourly_bars(self, root, expiry, exchange=None,
                                currency=None, start_date=None, end_date=None,
                                save_to_db=True, include_expired=False,
                                bar_size='1 hour'):
        """Fetch OHLCV bars for a single named futures contract at a given
        ``bar_size`` and store them (UTC) under the contracts-as-stocks model.

        Args:
            root:       our futures root, e.g. ``'ES'`` or ``'FTSE'``; mapped to
                        IB's symbol by ``futures.market_for``.
            expiry:     IB ``lastTradeDateOrContractMonth`` — ``'YYYYMMDD'`` or
                        ``'YYYYMM'``. Required: a bare root is ambiguous and
                        fails qualification.
            exchange:   the real exchange, e.g. ``'CME'`` (never ``'SMART'``).
            currency:   contract currency. Both default to the market's own.
            start_date: ``'YYYY-MM-DD'`` (UTC) lower bound. Default: 30d before end.
            end_date:   ``'YYYY-MM-DD'`` (UTC) upper bound. Default: now (UTC).
            save_to_db: register the contract + persist candles when a DB is configured.
            bar_size:   IB barSizeSetting — one of ``SUPPORTED_BAR_SIZES``. Default
                        '1 hour'. Note the default 30-day window is large for
                        sub-hourly sizes; pass a tighter start_date for those.

        Bars arrive tz-aware in exchange-local time; every timestamp is converted
        to **UTC** before the upsert (see ``_to_utc``). Uses ``useRTH=False``
        (futures trade ~23h) and ``whatToShow='TRADES'``, with per-bar-size
        chunking (``_CHUNK_DAYS``). Registers the contract (normalised symbol,
        expiry, multiplier, ``ib_con_id``) via ``price_retrival.futures`` and
        writes candles (at ``bar_size``) through the shared ``ohlcv_store``.
        Returns the qualified ``pd.DataFrame`` (UTC ``date``) or ``None`` on error.
        """
        try:
            try:
                chunk_days = _chunk_days(bar_size)
            except ValueError as e:
                self.logger.error(str(e))
                return None

            if not self.ib.isConnected():
                if not self.connect():
                    return None

            # Default / parse the UTC window.
            end_dt = (datetime.now(timezone.utc) if end_date is None
                      else datetime.strptime(end_date, '%Y-%m-%d').replace(tzinfo=timezone.utc))
            start_dt = (end_dt - timedelta(days=30) if start_date is None
                        else datetime.strptime(start_date, '%Y-%m-%d').replace(tzinfo=timezone.utc))

            # Qualify the specific contract (root + expiry → single conId).
            # include_expired lets us backfill already-expired contracts (needed
            # for a continuous series spanning past rolls).
            market = futures_registry.market_for(root, exchange, currency)
            exchange, currency = market.exchange, market.currency
            contract = Future(market.ib_symbol, str(expiry), exchange, currency=currency,
                              tradingClass=market.trading_class or '',
                              includeExpired=include_expired)
            qualified = self.ib.qualifyContracts(contract)
            if not qualified:
                self.logger.error(
                    f"Could not qualify futures contract {root} {expiry} on {exchange} "
                    f"(a bare root is ambiguous — pass lastTradeDateOrContractMonth)"
                )
                return None
            contract = qualified[0]
            contract.lastTradeDateOrContractMonth = futures_registry.trim_expiry(
                contract.lastTradeDateOrContractMonth)

            # Fetch newest-first in per-bar-size chunks; futures = ~23h session.
            all_bars = []
            current_end = end_dt
            step = _bar_interval(bar_size)
            while current_end > start_dt:
                request_days = min(chunk_days, (current_end - start_dt).days + 1)
                duration_str = f"{request_days} D"
                self.logger.info(
                    f"Fetching {contract.localSymbol} {bar_size} bars: chunk ending "
                    f"{current_end.strftime('%Y%m%d %H:%M:%S')} UTC, duration {duration_str}"
                )
                bars = self.ib.reqHistoricalData(
                    contract,
                    endDateTime=current_end,
                    durationStr=duration_str,
                    barSizeSetting=bar_size,
                    whatToShow='TRADES',
                    useRTH=False,
                    formatDate=1,
                    keepUpToDate=False,
                    timeout=60,
                )
                if bars:
                    all_bars.extend(bars)
                    current_end = self._to_utc(bars[0].date) - step
                else:
                    # An empty chunk is not the end of history: a holiday — or IB
                    # answering "no data" (error 162) for a window ending
                    # mid-session — used to `break` and silently truncate the whole
                    # backfill at the first such day. Instead step the window back
                    # one full chunk and keep going toward start_dt, so one no-data
                    # day no longer drops every older bar.
                    self.logger.warning(
                        f"No data for period ending {current_end}; "
                        f"stepping back {request_days}d and continuing"
                    )
                    current_end = current_end - timedelta(days=request_days)
                    self.ib.sleep(1)
                    continue
                self.ib.sleep(1)

            if not all_bars:
                self.logger.warning(f"No data retrieved for {root} {expiry}")
                return None

            # Convert to tz-aware UTC candles, de-duped last-wins by timestamp.
            candles = {}
            for b in all_bars:
                ts = self._to_utc(b.date)
                candles[ts] = (ts, b.open, b.high, b.low, b.close, int(b.volume))
            candles = [candles[ts] for ts in sorted(candles)]

            df = pd.DataFrame(
                [(ts, o, h, l, c, v) for ts, o, h, l, c, v in candles],
                columns=['date', 'open', 'high', 'low', 'close', 'volume'],
            )
            self.logger.info(f"Retrieved {len(df)} {bar_size} bars for {contract.localSymbol}")

            if save_to_db and self.db_config:
                if not self.db_conn or self.db_conn.closed:
                    self.connect_db()

                fields = futures_registry.normalise_ib_future(contract, market)
                norm_symbol = fields['symbol']
                stock_id = futures_registry.register_contract(
                    self.db_conn, root_symbol=root, symbol=norm_symbol,
                    expiry=fields['expiry'], multiplier=fields['multiplier'],
                    exchange=contract.exchange or exchange, currency=currency,
                    ib_con_id=contract.conId,
                )
                n = upsert_bars(self.db_conn, stock_id, candles, bar_size=bar_size)
                self.logger.info(
                    f"Registered {norm_symbol} (stock_id={stock_id}, conId={contract.conId}) "
                    f"and saved {n} UTC {bar_size} bars"
                )
                self._log_fetch(stock_id, _fetch_log_type(bar_size),
                                start_dt, end_dt, len(df), 'success')

            return df

        except Exception as e:
            self.logger.error(f"Error fetching futures {root} {expiry}: {e}")
            return None

    # ---------------------------------------------------------
    # Futures — Phase B: term-structure registration
    # ---------------------------------------------------------
    def register_futures_term_structure(self, root, exchange=None, currency=None,
                                        include_expired=False, name=None):
        """Enumerate a futures root's live contracts and register the whole term
        structure (root + every contract) in one idempotent pass.

        Uses ``reqContractDetails(Future(root, exchange=...))`` — the clean way to
        get the full chain (one call returns every live contract with its
        ``conId`` / ``lastTradeDateOrContractMonth`` / ``multiplier``), avoiding
        the ambiguity of qualifying a bare root. Each contract is mapped by the
        pure ``futures.normalise_ib_future`` and persisted via
        ``futures.register_term_structure``. **No candles are fetched here** — this
        is the registration pass; pull bars per contract with
        ``get_futures_hourly_bars``.

        Returns a list of ``(normalised_symbol, stock_id)`` (expiry order), or
        ``None`` on connection error / ``[]`` if the root has no contracts.
        """
        try:
            if not self.ib.isConnected():
                if not self.connect():
                    return None

            market = futures_registry.market_for(root, exchange, currency)
            exchange = market.exchange
            details = self.ib.reqContractDetails(
                Future(market.ib_symbol, exchange=exchange, currency=market.currency,
                       tradingClass=market.trading_class or '',
                       includeExpired=include_expired)
            )
            if not details:
                self.logger.warning(f"No contracts found for futures root {root} on {exchange}")
                return []

            contracts = [futures_registry.normalise_ib_future(cd.contract, market)
                         for cd in details]
            self.logger.info(
                f"Enumerated {len(contracts)} {root} contracts on {exchange}: "
                f"{', '.join(sorted(c['symbol'] for c in contracts))}"
            )

            if not self.db_config:
                self.logger.warning("No db_config — term structure not persisted")
                return []
            if not self.db_conn or self.db_conn.closed:
                self.connect_db()

            results = futures_registry.register_term_structure(
                self.db_conn, root, contracts, name=name or market.name
            )
            self.logger.info(f"Registered {len(results)} {root} contracts under root")
            return results

        except Exception as e:
            self.logger.error(f"Error registering futures term structure for {root}: {e}")
            return None

    # ---------------------------------------------------------
    # Futures — Phase C: front-month selection ("fetch the active contract")
    # ---------------------------------------------------------
    def get_front_month_hourly_bars(self, root, exchange=None, currency=None,
                                    start_date=None, end_date=None, as_of=None,
                                    register=True, save_to_db=True,
                                    bar_size='1 hour'):
        """Fetch hourly bars for a root's **front-month** contract in one call.

        Ensures the term structure is registered (Phase B enumeration, unless
        ``register=False`` and the chain is already in the DB), selects the front
        contract (nearest unexpired expiry — ``futures.get_front_contract``), then
        delegates to ``get_futures_hourly_bars`` for that contract. ``as_of`` picks
        the reference date for "unexpired" (default: today UTC).

        Returns ``(front_symbol, df)``, or ``None`` if no active contract is found
        (e.g. the chain is empty or fully expired — enumerate a fresher one).
        Roll across contracts / continuous series are deferred.
        """
        try:
            if not self.db_config:
                self.logger.error("get_front_month_hourly_bars requires a DB (contract registry)")
                return None
            if not self.db_conn or self.db_conn.closed:
                self.connect_db()

            if register:
                if self.register_futures_term_structure(root, exchange, currency=currency) is None:
                    return None

            front = futures_registry.get_front_contract(self.db_conn, root, as_of=as_of)
            if not front:
                self.logger.warning(
                    f"No unexpired {root} contract found "
                    f"(as_of={as_of or 'today'}); nothing to fetch"
                )
                return None

            front_symbol, expiry = front[1], futures_registry._as_date(front[2])
            self.logger.info(f"Front-month {root} = {front_symbol} (expiry {expiry})")
            df = self.get_futures_hourly_bars(
                root, expiry.strftime('%Y%m%d'), exchange, currency=currency,
                start_date=start_date, end_date=end_date, save_to_db=save_to_db,
                bar_size=bar_size,
            )
            return (front_symbol, df)

        except Exception as e:
            self.logger.error(f"Error fetching front-month bars for {root}: {e}")
            return None

    # ---------------------------------------------------------
    # Context Manager
    # ---------------------------------------------------------
    def __enter__(self):
        self.connect()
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
def fetch_hourly_bars(ticker, start_date, end_date,
                      ib_host='127.0.0.1', ib_port=4001,
                      db_config=None):
    """
    Quick function to fetch hourly bars without managing the class.

    Args:
        ticker:     Stock symbol
        start_date: 'YYYY-MM-DD'
        end_date:   'YYYY-MM-DD'
        ib_host:    IB Gateway host (Mac Mini IP from server's perspective)
        ib_port:    4001 for paper, 4000 for live
        db_config:  PostgreSQL connection dict, or None to skip DB

    Returns:
        pd.DataFrame or None
    """
    fetcher = IBStockDataFetcher(
        host=ib_host, port=ib_port, db_config=db_config
    )
    try:
        return fetcher.get_hourly_bars(ticker, start_date, end_date)
    finally:
        fetcher.disconnect()


# =============================================================
# Example usage
# =============================================================
if __name__ == "__main__":
    from utils.logs import setup_logging
    setup_logging()
    # -- Configuration --
    # IB Gateway runs on Mac Mini; adjust IP if running from server
    IB_HOST = '127.0.0.1'  # or Mac Mini's IP if running from Ubuntu
    IB_PORT = 4001          # Gateway paper trading

    # PostgreSQL on the Ubuntu server
    from db_config import get_db_config
    DB_CONFIG = get_db_config()

    # -- Fetch and store --
    with IBStockDataFetcher(host=IB_HOST, port=IB_PORT,
                            db_config=DB_CONFIG) as fetcher:

        df = fetcher.get_hourly_bars(
            ticker='AAPL',
            start_date='2024-01-02',
            end_date='2024-03-31',
        )

        if df is not None:
            print(f"\nShape: {df.shape}")
            print(f"\nFirst rows:\n{df.head()}")
            print(f"\nLast rows:\n{df.tail()}")
