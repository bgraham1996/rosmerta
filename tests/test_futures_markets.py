"""Futures markets beyond ES (design futures-analysis.md D10): naming, sizes and hours.

IB's answers are the ones it gave on 2026-12-29.
"""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from click.testing import CliRunner

import price_retrival.ib_api as ib_api
from main import cli
from price_retrival import futures, ohlcv_store
from utils.bars import bars_per_day, session_date
from workflows.refresh_data import update_futures


def _ib(symbol, expiry, multiplier, exchange, currency, con_id=1, **kw):
    return SimpleNamespace(symbol=symbol, lastTradeDateOrContractMonth=expiry, conId=con_id,
                           multiplier=multiplier, exchange=exchange, currency=currency,
                           localSymbol=symbol, **kw)


FTSE = _ib('Z', '20270319 10:15:00 GB', '1000', 'ICEEU', 'GBP')
FESX = _ib('ESTX50', '20270319', '10', 'EUREX', 'EUR')


def test_our_names_and_real_multipliers_are_stored():
    ftse = futures.normalise_ib_future(FTSE, futures.market_for('FTSE'))
    assert (ftse['root'], ftse['symbol'], ftse['expiry'], ftse['multiplier']) == \
        ('FTSE', 'FTSEH27', date(2027, 3, 19), 10.0)
    fesx = futures.normalise_ib_future(FESX, futures.market_for('FESX'))
    assert (fesx['symbol'], fesx['multiplier'], fesx['currency']) == ('FESXH27', 10.0, 'EUR')


def test_market_for():
    assert futures.market_for('YM').exchange == 'CBOT'
    other = futures.market_for('RTY')
    assert (other.ib_symbol, other.exchange, other.currency) == ('RTY', 'CME', 'USD')
    assert futures.market_for('CL', 'NYMEX').exchange == 'NYMEX'
    with pytest.raises(ValueError, match='FTSE trades on ICEEU, not CME'):
        futures.market_for('FTSE', 'CME')
    with pytest.raises(ValueError, match='FESX trades in EUR, not USD'):
        futures.market_for('FESX', currency='USD')


@pytest.mark.parametrize('raw', ['20270319 10:15:00 GB', '20270319', 20270319])
def test_trim_expiry(raw):
    assert futures.trim_expiry(raw) == '20270319'


# ------------------------------------------------------------------- hours
@pytest.mark.parametrize('exchange,counts', [
    ('CME', [1380, 276, 92, 46, 23]), ('CBOT', [1380, 276, 92, 46, 23]),
    ('EUREX', [1190, 238, 80, 41, 21]), ('ICEEU', [1200, 240, 80, 40, 20])])
def test_bars_per_day_by_exchange(exchange, counts):
    sizes = ('1min', '5min', '15min', '30min', 'hourly')
    assert [bars_per_day(s, 'CONTFUT', exchange) for s in sizes] == counts


def test_exchange_only_matters_for_futures():
    assert bars_per_day('hourly', 'STK', 'EUREX') == 8 and bars_per_day('hourly', 'FUT') == 23


@pytest.mark.parametrize('zone,opens,closes', [('Europe/Berlin', '01:15', '22:04'),
                                               ('Europe/Berlin', '02:15', '22:04'),
                                               ('Europe/London', '01:00', '20:59')])
def test_european_sessions_stay_on_their_own_day(zone, opens, closes):
    """Every day of a year, so the weeks when only one side has changed its clocks too."""
    for d in pd.date_range('2026-01-01', '2026-12-31'):
        for t in (opens, closes):
            local = datetime.fromisoformat(f'{d.date()} {t}').replace(tzinfo=ZoneInfo(zone))
            assert session_date(local.astimezone(timezone.utc), 'FUT') == d.date()


# ---------------------------------------------------------- the IB requests
class _IB:
    def __init__(self, contract):
        self.contract, self.asked, self.bars_for = contract, [], []

    def isConnected(self):
        return True

    def sleep(self, s):
        pass

    def disconnect(self):
        pass

    def reqContractDetails(self, c):
        self.asked.append(c)
        return [SimpleNamespace(contract=self.contract)]

    def qualifyContracts(self, c):
        self.asked.append(c)
        return [self.contract]

    def reqHistoricalData(self, c, endDateTime, **kw):
        self.bars_for.append(c.lastTradeDateOrContractMonth)
        start = endDateTime - timedelta(days=30)
        return [SimpleNamespace(date=start, open=1, high=2, low=1, close=2, volume=5)]


@pytest.fixture
def fetcher(db, monkeypatch):
    def make(contract):
        f = ib_api.IBStockDataFetcher.__new__(ib_api.IBStockDataFetcher)
        f.ib, f.db_config = _IB(contract), {'x': 1}
        f.db_conn = db.conn()
        f.db_conn.closed, f.db_conn.close = False, lambda: None
        f.logger = ib_api.logging.getLogger('test')
        f._log_fetch = lambda *a, **k: None
        return f
    monkeypatch.setattr(ohlcv_store, '_execute_values',
                        lambda cur, sql, records: db.apply_price_upsert(records))
    return make


def test_ftse_is_asked_for_as_z_and_stored_as_ftse(db, fetcher):
    f = fetcher(SimpleNamespace(**vars(FTSE)))
    df = f.get_futures_hourly_bars('FTSE', '20270319', start_date='2026-12-01',
                                   end_date='2026-12-29')
    assert len(df) == 1
    asked = f.ib.asked[0]
    assert (asked.symbol, asked.exchange, asked.currency) == ('Z', 'ICEEU', 'GBP')
    assert f.ib.bars_for == ['20270319']                       # IB refuses the form with a time
    assert set(db.stocks) - {'ACME'} == {'FTSE', 'FTSEH27'}               # never 'Z'
    row = db.stock_rows[db.stocks['FTSEH27'][0]]
    assert (row['multiplier'], row['expiry']) == (10.0, date(2027, 3, 19))


def test_registering_fesx_asks_for_one_size(db, fetcher):
    f = fetcher(FESX)
    assert [s for s, _ in f.register_futures_term_structure('FESX')] == ['FESXH27']
    asked = f.ib.asked[0]
    assert (asked.symbol, asked.tradingClass, asked.exchange) == ('ESTX50', 'FESX', 'EUREX')
    assert db.stocks['FESX'][1] == 'Euro Stoxx 50'


def test_a_series_takes_its_markets_currency():
    class Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql, params=()): seen.append(params)
        def fetchone(self): return (7,)
    seen = []
    futures.register_continuous(SimpleNamespace(cursor=Cur, commit=lambda: None), 'FESX', 'FESX.c1')
    assert seen[-1][:4] == ('FESX.c1', 'FESX.c1', 'EUREX', 'EUR')


def test_cli_uses_the_known_market(monkeypatch):
    calls = []

    class Stub:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def get_futures_hourly_bars(self, root, expiry, exchange, **kw):
            calls.append((root, exchange, kw['currency']))
    monkeypatch.setattr(ib_api, 'IBStockDataFetcher', Stub)
    args = ['futures', 'fetch', 'ftse', '--expiry', '20270319', '--no-db']
    CliRunner().invoke(cli, args)
    CliRunner().invoke(cli, ['futures', 'fetch', 'rty', '--expiry', '20270319', '--no-db'])
    assert calls == [('FTSE', 'ICEEU', 'GBP'), ('RTY', 'CME', 'USD')]
    bad = CliRunner().invoke(cli, args + ['--exchange', 'CME'])
    assert bad.exit_code == 2 and 'trades on ICEEU' in bad.output and len(calls) == 2


def test_first_download_reaches_back_as_asked(db, monkeypatch):
    kids = [(i, f'NQ{i}', date(2025, 3, 21) + timedelta(days=91 * i), 20, i) for i in range(12)]
    monkeypatch.setattr(futures, 'get_child_contracts', lambda conn, root: kids)
    monkeypatch.setattr(futures, 'get_front_contract', lambda conn, root: kids[9])
    monkeypatch.setattr(update_futures, '_last_bars', lambda *a, **k: {})
    monkeypatch.setattr(update_futures, 'build_and_store_continuous', lambda conn, root: None)
    monkeypatch.setattr(update_futures.time, 'sleep', lambda s: None)
    seen = []
    stub = SimpleNamespace(register_futures_term_structure=lambda *a, **k: kids,
                           get_futures_hourly_bars=lambda root, exp, exch, **k: seen.append(
                               (exp, k['start_date'])))
    out = update_futures._refresh_root(stub, None, 'NQ', None, None, date(2027, 6, 30),
                                       history=8, lookback=130)
    assert [s for s, *_ in out['fetched']] == [f'NQ{i}' for i in range(1, 10)]
    first = kids[1][2]
    assert seen[0] == (first.strftime('%Y%m%d'), str(first - timedelta(days=130)))
