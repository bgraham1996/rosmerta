"""Incremental price fetching and watchlist dedupe (``price_retrival.bulk_fetch``).

No IB and no DB: a tiny fake connection answers the one query each helper
makes, and the per-ticker IB fetch is replaced with a recorder.
"""
from datetime import datetime, timezone

import pytest

from price_retrival import bulk_fetch as bf


def _ts(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


class _Cursor:
    def __init__(self, rows, log):
        self.rows, self.log = rows, log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append((sql, params))

    def fetchall(self):
        return self.rows

    def fetchone(self):
        return self.rows[0]


class _Conn:
    """Returns ``rows`` for every query; records (sql, params) in ``log``."""
    def __init__(self, rows):
        self.rows, self.log = rows, []

    def cursor(self):
        return _Cursor(self.rows, self.log)


# ------------------------------------------------------------ windows
def test_get_last_bar_times_scopes_to_bar_size_and_symbols():
    conn = _Conn([('AAPL', _ts('2026-12-14 20:00')), ('NEW', None)])
    out = bf.get_last_bar_times(conn, ['AAPL', 'NEW'], bar_size='5 mins')
    assert out == {'AAPL': _ts('2026-12-14 20:00'), 'NEW': None}
    sql, params = conn.log[0]
    assert 'price_bars' in sql and params == ('5 mins', ['AAPL', 'NEW'])


def test_get_last_bar_times_no_symbols_skips_query():
    conn = _Conn([])
    assert bf.get_last_bar_times(conn, []) == {}
    assert conn.log == []


def test_incremental_starts_continue_from_last_bar_day():
    # Already have AAPL up to 14 Dec 20:00 -> request from 14 Dec (that day's
    # bars are re-upserted, nothing earlier is requested again).
    conn = _Conn([('AAPL', _ts('2026-12-14 20:00')), ('NEW', None)])
    starts = bf.incremental_starts(conn, ['AAPL', 'NEW', 'UNKNOWN'])
    assert starts == {'AAPL': '2026-12-14',
                      'NEW': bf.DEFAULT_PRICE_START,       # in stocks, no bars
                      'UNKNOWN': bf.DEFAULT_PRICE_START}   # not in stocks yet


def test_incremental_starts_subhourly_backfill_is_bounded():
    conn = _Conn([('AAPL', None)])
    now = _ts('2026-12-15 12:00')
    assert bf.incremental_starts(conn, ['AAPL'], '1 min', now=now) == {'AAPL': '2026-12-05'}


def test_tomorrow_and_defaults():
    assert bf.tomorrow(_ts('2026-12-31 23:30')) == '2027-01-01'
    assert bf.default_start_for('1 hour') == bf.DEFAULT_PRICE_START
    assert bf.start_from_last_bar(None, default='2019-01-01') == '2019-01-01'


# ------------------------------------------------------------ bulk prices
@pytest.fixture
def recorded(monkeypatch):
    calls = []

    def fake_fetch(symbol, currency, start, end, **kw):
        calls.append((symbol, start, end))
        return bf.FetchResult(symbol=symbol, status='success', records=1)

    monkeypatch.setattr(bf, '_fetch_single_ticker', fake_fetch)
    monkeypatch.setattr(bf.time, 'sleep', lambda s: None)
    return calls


TICKERS = [{'symbol': 'AAPL', 'currency': 'USD'}, {'symbol': 'MSFT', 'currency': 'USD'}]


def test_bulk_prices_uses_per_ticker_starts(recorded):
    bf.bulk_fetch_prices(TICKERS, None, '2026-12-16', db_config={},
                         starts={'AAPL': '2026-12-14', 'MSFT': '2026-11-12'})
    assert recorded == [('AAPL', '2026-12-14', '2026-12-16'),
                        ('MSFT', '2026-11-12', '2026-12-16')]


def test_bulk_prices_explicit_start_unchanged_and_end_defaults(recorded, monkeypatch):
    monkeypatch.setattr(bf, 'tomorrow', lambda now=None: '2026-12-16')
    bf.bulk_fetch_prices(TICKERS, '2025-01-01', None, db_config={})
    assert recorded == [('AAPL', '2025-01-01', '2026-12-16'),
                        ('MSFT', '2025-01-01', '2026-12-16')]


def test_bulk_prices_without_any_start_raises(recorded):
    with pytest.raises(ValueError, match='MSFT'):
        bf.bulk_fetch_prices(TICKERS, None, '2026-12-16', db_config={},
                             starts={'AAPL': '2026-12-14'})
    assert recorded == []


# ------------------------------------------------------------ dedupe
def test_watchlist_tickers_dedupe_by_symbol():
    rows = [(1, 'PFE', 'NYSE', 'USD'), (2, 'PFE', 'SMART', 'USD'), (3, 'ABT', 'NYSE', 'USD')]

    class Conn(_Conn):
        def cursor(self):
            c = _Cursor(self.rows, self.log)
            c.fetchone = lambda: (3,)        # the list exists
            return c

    out = bf.get_watchlist_tickers(Conn(rows), 'core')
    assert [(t['stock_id'], t['symbol']) for t in out] == [(1, 'PFE'), (3, 'ABT')]
