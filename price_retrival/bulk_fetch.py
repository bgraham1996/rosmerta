"""
Bulk fetch logic for Rosmerta.

Provides watchlist resolution and batch fetching for prices and fundamentals.
No CLI or display dependencies — pure data operations.
"""

import time
import logging
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta

logger = logging.getLogger(__name__)


@dataclass
class FetchResult:
    """Result of a single ticker fetch."""
    symbol: str
    status: str       # 'success', 'empty', 'error', 'skipped'
    records: int      # bars for price, periods for fundamentals
    error: str | None = None   # failure message, or the reason for empty/skipped
    source: str | None = None  # where a successful fetch's data came from (dividends)
    rebase: str | None = None  # set when a rescaled price history was replaced
    connection_lost: bool = False   # an error from the Gateway going away: worth a retry

    @property
    def note(self) -> str:
        """Text for a results table's Notes column: the error/reason, else the source."""
        if self.error:
            return self.error
        if self.rebase:
            return self.rebase
        return f"source: {self.source}" if self.source else ""


# =============================================================
# Incremental price windows
# =============================================================
# Shared by `fetch price`, `bulk price` and the scheduled refresh
# (workflows/refresh_data/update_core.py): when no start date is given, each
# ticker continues from the calendar day of its last stored bar *of that bar
# size*. Re-fetching that (possibly partial) day is safe because price_bars is
# written ON CONFLICT (stock_id, bar_size, timestamp).

# Backfill start for a ticker with no stored hourly bars.
DEFAULT_PRICE_START = '2020-01-01'

# Sub-hourly first-backfill window (days). 1-minute history is enormous and IB
# paces historical requests hard (~60 requests / 10 min), so a ticker with no
# bars at that size backfills only a recent window.
DEFAULT_LOOKBACK_DAYS = {'1 min': 10, '5 mins': 30, '15 mins': 60, '30 mins': 90}


def tomorrow(now=None):
    """Tomorrow's date as ``YYYY-MM-DD`` (UTC): the default end of a price fetch.

    IB never returns bars past the last real session, so overshooting is
    harmless and the latest complete session is captured in any timezone.
    """
    now = now or datetime.now(timezone.utc)
    return (now + timedelta(days=1)).strftime('%Y-%m-%d')


def default_start_for(bar_size, now=None):
    """Backfill start (``YYYY-MM-DD``) for a ticker with no bars of ``bar_size``.

    Hourly (and any size not in ``DEFAULT_LOOKBACK_DAYS``) backfills from
    ``DEFAULT_PRICE_START``; sub-hourly sizes only a recent window.
    """
    lookback = DEFAULT_LOOKBACK_DAYS.get(bar_size)
    if lookback is None:
        return DEFAULT_PRICE_START
    now = now or datetime.now(timezone.utc)
    return (now - timedelta(days=lookback)).strftime('%Y-%m-%d')


def start_from_last_bar(last_ts, default=DEFAULT_PRICE_START):
    """Start date (``YYYY-MM-DD``) continuing from the last stored bar.

    The calendar day of ``last_ts``, so no session falls through a gap;
    ``default`` when there is no stored bar (``last_ts`` is None).
    """
    return last_ts.strftime('%Y-%m-%d') if last_ts is not None else default


def get_last_bar_times(conn, symbols, bar_size='1 hour'):
    """``{symbol: last stored bar timestamp}`` at ``bar_size``, one query.

    Symbols with no bars of that size map to None; symbols not in ``stocks``
    are absent.
    """
    if not symbols:
        return {}
    with conn.cursor() as cur:
        cur.execute(
            """SELECT s.symbol, MAX(p.timestamp)
               FROM stocks s
               LEFT JOIN price_bars p
                 ON p.stock_id = s.stock_id AND p.bar_size = %s
               WHERE s.symbol = ANY(%s)
               GROUP BY s.symbol""",
            (bar_size, list(symbols))
        )
        return {row[0]: row[1] for row in cur.fetchall()}


def incremental_starts(conn, symbols, bar_size='1 hour', now=None):
    """``{symbol: start date}`` continuing each symbol from its last stored bar.

    Symbols with nothing stored (or not in ``stocks`` yet) get
    ``default_start_for(bar_size)``.
    """
    last = get_last_bar_times(conn, symbols, bar_size)
    fallback = default_start_for(bar_size, now)
    return {s: start_from_last_bar(last.get(s), default=fallback) for s in symbols}


def _dedupe_by_symbol(tickers):
    """Drop repeated symbols, keeping the first. Logs what was dropped."""
    seen, out = set(), []
    for t in tickers:
        if t['symbol'] in seen:
            logger.warning(f"Duplicate ticker {t['symbol']} in watchlist "
                           f"(stock_id {t.get('stock_id')}); fetching it once")
            continue
        seen.add(t['symbol'])
        out.append(t)
    return out


def get_watchlist_tickers(conn, list_name):
    """
    Fetch all active tickers for a given watchlist name.

    Returns list of dicts with stock_id, symbol, exchange, currency, one per
    symbol (a symbol listed twice is fetched once).
    Returns None if the list doesn't exist.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM watchlist_members WHERE list_name = %s",
            (list_name,)
        )
        if cur.fetchone()[0] == 0:
            return None

        cur.execute(
            """SELECT s.stock_id, s.symbol, s.exchange, s.currency
               FROM watchlist_members wm
               JOIN stocks s ON s.stock_id = wm.stock_id
               WHERE wm.list_name = %s
                 AND s.is_active = TRUE
               ORDER BY s.symbol""",
            (list_name,)
        )
        columns = ['stock_id', 'symbol', 'exchange', 'currency']
        return _dedupe_by_symbol(
            [dict(zip(columns, row)) for row in cur.fetchall()]
        )


def get_available_lists(conn):
    """Return list of (list_name, member_count) tuples."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT wm.list_name, COUNT(*) as member_count
               FROM watchlist_members wm
               JOIN stocks s ON s.stock_id = wm.stock_id
               WHERE s.is_active = TRUE
               GROUP BY wm.list_name
               ORDER BY wm.list_name"""
        )
        return cur.fetchall()


def get_last_fetch_times(conn, symbols, data_type='fundamentals'):
    """
    Query fetch_log for the most recent successful fetch per ticker.

    Does a single query for all symbols (efficient for large watchlists).

    Args:
        conn: psycopg2 connection
        symbols: list of ticker symbol strings
        data_type: fetch_log data_type to check (default: 'fundamentals')

    Returns:
        dict: {symbol: fetched_at_datetime} for tickers with a successful fetch.
              Tickers with no successful fetch are absent from the dict.
    """
    if not symbols:
        return {}

    with conn.cursor() as cur:
        cur.execute(
            """SELECT s.symbol, MAX(fl.fetched_at) as last_fetch
               FROM fetch_log fl
               JOIN stocks s ON s.stock_id = fl.stock_id
               WHERE s.symbol = ANY(%s)
                 AND fl.data_type = %s
                 AND fl.status = 'success'
               GROUP BY s.symbol""",
            (symbols, data_type)
        )
        return {row[0]: row[1] for row in cur.fetchall()}


def routing_for(ticker_info, default='SMART'):
    """IB exchange to request a watchlist row through: ``IDEALPRO`` for an FX
    pair (its stored exchange), else ``default``. Equity rows keep SMART
    routing whatever venue they're stored under."""
    stored = str(ticker_info.get('exchange') or '').upper()
    return 'IDEALPRO' if stored == 'IDEALPRO' else default


def bulk_fetch_prices(
    tickers,
    start,
    end,
    db_config,
    ib_host='127.0.0.1',
    ib_port=4001,
    exchange='SMART',
    delay=2,
    bar_size='1 hour',
    on_ticker_start=None,
    on_ticker_complete=None,
    starts=None,
):
    """
    Fetch price bars at ``bar_size`` for a list of tickers.

    Args:
        tickers: list of dicts with 'symbol', 'exchange', 'currency' keys
        start: start date string (YYYY-MM-DD) for every ticker, or None when
            ``starts`` gives one per ticker
        end: end date string (YYYY-MM-DD); None means ``tomorrow()``
        starts: optional ``{symbol: start}`` (e.g. from ``incremental_starts``)
            that overrides ``start`` per ticker
        db_config: database config dict
        ib_host: IB Gateway host
        ib_port: IB Gateway port
        exchange: IB exchange routing
        delay: seconds between tickers
        bar_size: IB barSizeSetting (default '1 hour'); see IBStockDataFetcher
        on_ticker_start: optional callback(index, symbol) called before each fetch
        on_ticker_complete: optional callback(index, result) called after each fetch

    Returns:
        list of FetchResult
    """
    starts = starts or {}
    missing = [t['symbol'] for t in tickers
               if starts.get(t['symbol'], start) is None]
    if missing:
        raise ValueError(f"No start date for: {', '.join(missing)}")
    end = end or tomorrow()

    results = []

    for i, ticker_info in enumerate(tickers):
        symbol = ticker_info['symbol']
        currency = ticker_info['currency']

        if on_ticker_start:
            on_ticker_start(i, symbol)

        result = _fetch_single_ticker(
            symbol=symbol,
            currency=currency,
            start=starts.get(symbol, start),
            end=end,
            db_config=db_config,
            ib_host=ib_host,
            ib_port=ib_port,
            exchange=routing_for(ticker_info, exchange),
            bar_size=bar_size,
        )
        results.append(result)

        if on_ticker_complete:
            on_ticker_complete(i, result)

        # Delay between tickers to avoid IB rate limits
        if i < len(tickers) - 1:
            time.sleep(delay)

    return results


def _fetch_single_ticker(symbol, currency, start, end, db_config,
                         ib_host, ib_port, exchange, bar_size='1 hour'):
    """Fetch a single ticker with its own IB connection. Returns FetchResult."""
    from price_retrival.ib_api import IBStockDataFetcher

    fetcher = None
    try:
        with IBStockDataFetcher(
            host=ib_host,
            port=ib_port,
            db_config=db_config,
        ) as fetcher:
            df = fetcher.get_hourly_bars(
                ticker=symbol,
                start_date=start,
                end_date=end,
                exchange=exchange,
                currency=currency,
                save_to_db=True,
                bar_size=bar_size,
            )

        if df is not None and not df.empty:
            return FetchResult(symbol=symbol, status='success', records=len(df),
                               rebase=fetcher.last_rebase)
        # 'empty' means IB answered and had nothing. A failure isn't that.
        if df is None and fetcher.last_error:
            return FetchResult(symbol=symbol, status='error', records=0,
                               error=fetcher.last_error, connection_lost=fetcher.connection_lost)
        return FetchResult(symbol=symbol, status='empty', records=0,
                           error='No data returned')

    except Exception as e:
        logger.error(f"Failed to fetch {symbol}: {e}")
        return FetchResult(symbol=symbol, status='error', records=0, error=str(e),
                           connection_lost=getattr(fetcher, 'connection_lost', False))


# =============================================================
# Bulk Fundamentals Fetch
# =============================================================

def bulk_fetch_fundamentals(
    tickers,
    db_config,
    user_agent,
    start=None,
    end=None,
    max_age_days=30,
    force=False,
    on_ticker_start=None,
    on_ticker_complete=None,
    replace=False,
):
    """
    Fetch fundamental data from SEC EDGAR for a list of tickers.

    ``replace`` deletes each ticker's stored EDGAR rows before saving its
    re-fetched set (one transaction per ticker; full history only, and it
    implies ``force``). A ticker that fetches nothing keeps its rows.

    Uses a single EdgarFundamentalsFetcher instance for the whole batch
    since EDGAR is HTTP-based (no persistent connection like IB Gateway).

    Supports incremental fetching: tickers with a successful fetch within
    `max_age_days` are skipped unless `force` is True.

    Args:
        tickers: list of dicts with 'symbol' key (from get_watchlist_tickers)
        db_config: database config dict
        user_agent: SEC-required user agent string
        start: start date string (YYYY-MM-DD) or None for all available
        end: end date string (YYYY-MM-DD) or None for up to present
        max_age_days: skip tickers fetched within this many days (default 30)
        force: if True, fetch all tickers regardless of freshness
        on_ticker_start: optional callback(index, symbol) called before each fetch
        on_ticker_complete: optional callback(index, result) called after each fetch

    Returns:
        list of FetchResult
    """
    from price_retrival.edgar_api import EdgarFundamentalsFetcher
    import psycopg2

    results = []
    if replace:
        if start or end:
            raise ValueError("replace needs a full-history fetch (no start/end)")
        force = True

    # --- Freshness check (single upfront query) ---
    skip_symbols = set()
    if not force and max_age_days > 0:
        try:
            conn = psycopg2.connect(**db_config)
            try:
                symbols = [t['symbol'] for t in tickers]
                last_fetches = get_last_fetch_times(
                    conn, symbols, data_type='fundamentals'
                )
                cutoff = datetime.now(timezone.utc) - timedelta(days=max_age_days)
                for symbol, fetched_at in last_fetches.items():
                    if fetched_at >= cutoff:
                        skip_symbols.add(symbol)
                        days_ago = (datetime.now(timezone.utc) - fetched_at).days
                        logger.info(
                            f"Skipping {symbol} — last fetched {days_ago} day(s) ago "
                            f"(within {max_age_days}-day window)"
                        )
            finally:
                conn.close()
        except Exception as e:
            logger.warning(
                f"Could not check fetch freshness: {e}. "
                "Proceeding with full fetch."
            )

    # --- Fetch loop ---
    with EdgarFundamentalsFetcher(
        db_config=db_config,
        user_agent=user_agent,
    ) as fetcher:
        for i, ticker_info in enumerate(tickers):
            symbol = ticker_info['symbol']

            if on_ticker_start:
                on_ticker_start(i, symbol)

            # Skip if fresh
            if symbol in skip_symbols:
                result = FetchResult(
                    symbol=symbol, status='skipped', records=0,
                    error=f'Fetched within last {max_age_days} days'
                )
                results.append(result)
                if on_ticker_complete:
                    on_ticker_complete(i, result)
                continue

            try:
                records = fetcher.get_fundamentals(
                    ticker=symbol,
                    start_date=start,
                    end_date=end,
                    save_to_db=True,
                    replace=replace,
                )

                if records and fetcher.last_save_ok is False:
                    # Records came back but the DB save failed and was rolled
                    # back — nothing stored. Don't count it as a success.
                    result = FetchResult(
                        symbol=symbol, status='error', records=0,
                        error=f'Fetched {len(records)} periods but the DB save '
                              f'failed (rolled back); see log'
                    )
                elif records:
                    result = FetchResult(
                        symbol=symbol, status='success', records=len(records)
                    )
                else:
                    result = FetchResult(
                        symbol=symbol, status='empty', records=0,
                        error='No fundamental data found'
                    )

            except Exception as e:
                logger.error(f"Failed to fetch fundamentals for {symbol}: {e}")
                result = FetchResult(
                    symbol=symbol, status='error', records=0, error=str(e)
                )

            results.append(result)

            if on_ticker_complete:
                on_ticker_complete(i, result)

    return results


# =============================================================
# Bulk Dividends Fetch
# =============================================================
# Append this to price_retrival/bulk_fetch.py — sits alongside
# bulk_fetch_prices and bulk_fetch_fundamentals.
# =============================================================

def bulk_fetch_dividends(
    tickers,
    db_config,
    start=None,
    end=None,
    exchange='SMART',
    ib_host='127.0.0.1',
    ib_port=4001,
    delay=1,
    on_ticker_start=None,
    on_ticker_complete=None,
):
    """
    Fetch dividend records from IB (derived from adjusted prices) for a
    list of tickers.

    No freshness check: the history is small, re-fetching is cheap (~2 s a
    ticker) and each fetch replaces the ticker's earlier derived rows.

    Args:
        tickers: list of dicts with 'symbol', 'exchange', 'currency'
        db_config: PostgreSQL connection dict
        start: start date string (YYYY-MM-DD) or None
        end: end date string (YYYY-MM-DD) or None
        exchange: default IB exchange routing
        ib_host: IB Gateway host
        ib_port: IB Gateway port
        delay: seconds between tickers
        on_ticker_start: optional callback(index, symbol)
        on_ticker_complete: optional callback(index, result)

    Returns:
        list of FetchResult (``source`` holds the source used on success,
        e.g. 'ib_adjusted'; ``error`` holds the message on failure)
    """
    from price_retrival.dividends_api import get_dividends

    results = []

    for i, ticker_info in enumerate(tickers):
        symbol = ticker_info['symbol']
        currency = ticker_info.get('currency', 'USD')
        ticker_exchange = ticker_info.get('exchange', exchange)

        if on_ticker_start:
            on_ticker_start(i, symbol)

        try:
            records, source = get_dividends(
                ticker=symbol,
                db_config=db_config,
                start_date=start,
                end_date=end,
                exchange=ticker_exchange,
                currency=currency,
                ib_host=ib_host,
                ib_port=ib_port,
                save_to_db=True,
            )

            if records:
                result = FetchResult(
                    symbol=symbol,
                    status='success',
                    records=len(records),
                    source=source,
                )
            else:
                result = FetchResult(
                    symbol=symbol, status='empty', records=0,
                    error='No dividend data found'
                )

        except Exception as e:
            logger.error(f"Failed to fetch dividends for {symbol}: {e}")
            result = FetchResult(
                symbol=symbol, status='error', records=0, error=str(e)
            )

        results.append(result)

        if on_ticker_complete:
            on_ticker_complete(i, result)

        if i < len(tickers) - 1:
            time.sleep(delay)

    return results
