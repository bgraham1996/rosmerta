"""Exchange rates: the FX fetch path in ``ib_api``, routing, the refresh's FX
bar sizes, and the ``data_models.fx`` read helper. Network- and DB-free."""
from datetime import date, datetime, timezone

import numpy as np
import pandas as pd
import pytest
from ib_insync import BarData

from data_models import fx
from price_retrival import ib_api
from price_retrival.bulk_fetch import routing_for
from price_retrival.ib_api import IBStockDataFetcher, fx_symbol, is_fx


# ------------------------------------------------------------------ symbols
@pytest.mark.parametrize('raw, sym', [('GBPUSD', 'GBPUSD'), ('gbp.usd', 'GBPUSD'),
                                      ('EUR/GBP', 'EURGBP')])
def test_fx_symbol(raw, sym):
    assert fx_symbol(raw) == sym


@pytest.mark.parametrize('bad', ['GBPUS', 'GBP1SD', 'AAPL'])
def test_fx_symbol_rejects(bad):
    with pytest.raises(ValueError):
        fx_symbol(bad)


def test_is_fx_and_routing():
    assert is_fx('IDEALPRO') and is_fx('idealpro') and not is_fx('SMART') and not is_fx(None)
    assert routing_for({'exchange': 'IDEALPRO'}) == 'IDEALPRO'
    assert routing_for({'exchange': 'NYSE'}) == 'SMART'               # equities keep SMART
    assert routing_for({}, 'SMART') == 'SMART'


# ------------------------------------------------------------- fetch path
class RecordingIB:
    def __init__(self, scripted):
        self.scripted, self.requests, self.contracts = scripted, [], []

    def isConnected(self):
        return True

    def qualifyContracts(self, contract):
        self.contracts.append(contract)
        return [contract]

    def reqHistoricalData(self, contract, **kw):
        self.requests.append(kw)
        i = len(self.requests) - 1
        return self.scripted[i] if i < len(self.scripted) else []

    def sleep(self, *_):
        pass

    def disconnect(self):
        pass


def _bar(when, volume=-1):
    return BarData(date=when, open=1.27, high=1.28, low=1.26, close=1.275, volume=volume)


def test_fx_request_is_forex_midpoint_all_hours():
    f = IBStockDataFetcher(db_config=None)
    f.ib = RecordingIB([[_bar(datetime(2026, 11, 12, 20, tzinfo=timezone.utc))]])
    df = f.get_hourly_bars('gbp.usd', '2026-11-11', '2026-11-13', exchange='IDEALPRO',
                           save_to_db=False)
    c = f.ib.contracts[0]
    assert c.secType == 'CASH' and c.symbol == 'GBP' and c.currency == 'USD'
    assert c.exchange == 'IDEALPRO'
    kw = f.ib.requests[0]
    assert kw['whatToShow'] == 'MIDPOINT' and kw['useRTH'] is False
    assert len(df) == 1


def test_stock_request_unchanged():
    f = IBStockDataFetcher(db_config=None)
    f.ib = RecordingIB([[_bar(datetime(2026, 11, 12, 20, tzinfo=timezone.utc), 100)]])
    f.get_hourly_bars('AAPL', '2026-11-11', '2026-11-13', save_to_db=False)
    assert f.ib.contracts[0].secType == 'STK'
    assert f.ib.requests[0]['whatToShow'] == 'TRADES' and f.ib.requests[0]['useRTH'] is True


def test_daily_chunks_and_step():
    f = IBStockDataFetcher(db_config=None)
    f.ib = RecordingIB([[_bar(date(2025, 6, 2)), _bar(date(2026, 11, 12))]])
    f.get_hourly_bars('EURUSD', '2025-01-01', '2026-11-13', exchange='IDEALPRO',
                      save_to_db=False, bar_size='1 day')
    assert f.ib.requests[0]['durationStr'] == '365 D'
    assert f.ib.requests[1]['endDateTime'] == datetime(2025, 6, 1, tzinfo=timezone.utc)


def test_saved_candles_pin_dates_to_utc_and_zero_volume(monkeypatch):
    captured = {}

    def fake_upsert(conn, stock_id, candles, bar_size):
        captured['candles'], captured['bar_size'] = list(candles), bar_size
        return len(captured['candles'])

    monkeypatch.setattr(ib_api, 'upsert_bars', fake_upsert)
    f = IBStockDataFetcher(db_config={'x': 1})

    class Conn:
        closed = False

    f.db_conn = Conn()
    df = pd.DataFrame({'date': pd.to_datetime(['2026-07-01']), 'open': [1.0], 'high': [1.0],
                       'low': [1.0], 'close': [1.0], 'volume': [-1]})
    assert f._save_bars_to_db(7, df, bar_size='1 day')
    ts, *_, vol = captured['candles'][0]
    assert ts == pd.Timestamp('2026-07-01', tz='UTC') and vol == 0
    assert captured['bar_size'] == '1 day'


# ---------------------------------------------------------------- refresh
def test_refresh_fetches_fx_hourly_and_daily(monkeypatch):
    from workflows.refresh_data import scheduled as sr
    from workflows.refresh_data import update_core
    calls = []
    monkeypatch.setattr(update_core, 'main',
                        lambda stock_list, bar_size='1 hour': calls.append((stock_list, bar_size))
                        or [])
    sr.step_prices(lists=('core', 'fx'))
    assert calls == [('core', '1 hour'), ('fx', '1 hour'), ('fx', '1 day')]
    assert 'fx' in sr.DEFAULT_LISTS


# ---------------------------------------------------------------- fx_rate
@pytest.fixture
def closes():
    idx = pd.date_range('2026-01-01', periods=4, freq='D', tz='UTC')
    return pd.DataFrame({'GBPUSD': [1.25, 1.30, np.nan, 1.20],
                         'EURUSD': [1.10, 1.08, 1.05, 1.00]}, index=idx)


def test_direct_inverse_cross_identity(closes):
    assert fx.fx_rate(closes, 'GBP', 'USD').tolist()[:2] == [1.25, 1.30]
    inv = fx.fx_rate(closes, 'usd', 'gbp')
    assert inv.name == 'USDGBP' and inv.iloc[0] == pytest.approx(1 / 1.25)
    cross = fx.fx_rate(closes, 'EUR', 'GBP')                   # EUR→USD→GBP
    assert cross.iloc[0] == pytest.approx(1.10 / 1.25)
    assert np.isnan(cross.iloc[2])                              # missing leg stays NaN
    assert (fx.fx_rate(closes, 'USD', 'USD') == 1.0).all()
    with pytest.raises(KeyError):
        fx.fx_rate(closes, 'USD', 'JPY')


def test_stored_pair_wins_over_cross(closes):
    closes = closes.assign(EURGBP=0.9)
    assert (fx.fx_rate(closes, 'EUR', 'GBP') == 0.9).all()


def test_convert_uses_rate_in_force(closes):
    amounts = pd.Series([100.0, 100.0, 100.0],
                        index=pd.to_datetime(['2025-12-31 00:00', '2026-01-02 15:00',
                                              '2026-01-03 09:00']))
    out = fx.convert(amounts, closes, 'GBP', 'USD')
    assert np.isnan(out.iloc[0])                                # before the first rate
    assert out.iloc[1] == pytest.approx(130.0)
    assert out.iloc[2] == pytest.approx(130.0)                  # 01-03 is NaN, 01-02 held


def test_load_fx_closes():
    class Cur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params):
            self.params = params

        def fetchall(self):
            return [('GBPUSD', datetime(2026, 1, 1, tzinfo=timezone.utc), 1.25),
                    ('EURUSD', datetime(2026, 1, 1, tzinfo=timezone.utc), 1.1)]

    class Conn:
        def cursor(self):
            return Cur()

    wide = fx.load_fx_closes(Conn())
    assert list(wide.columns) == ['EURUSD', 'GBPUSD'] and wide.iloc[0]['GBPUSD'] == 1.25
