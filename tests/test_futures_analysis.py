"""``Asset`` / ``Market`` on futures and FX (design futures-analysis.md D3-D5)."""
import logging
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from data_models import Asset, Market
from price_models.price_stats import daily_closes_from_bars
from utils.bars import bars_per_day

START, END = '2026-01-01 00:00:00', '2026-12-31 00:00:00'
# Friday, the Sunday evening open (17:00 Chicago = 23:00 UTC in winter), Monday,
# and Monday evening, which already belongs to Tuesday.
FRI, SUN, MON, MON_EVE = (datetime(2026, 1, *d, tzinfo=timezone.utc)
                          for d in ((9, 20), (11, 23), (12, 20), (12, 23)))


def _bars(stock_id, times, bar_size='1 hour', first=100.0):
    return [(stock_id, t, bar_size, *[first + i] * 4, 10) for i, t in enumerate(times)]


@pytest.fixture
def fut(db):
    db.stocks.update({'ES': (900, 'ES', 'FUTROOT'), 'ES.c1': (901, 'ES.c1', 'CONTFUT'),
                      'ESH26': (902, 'ESH26', 'FUT'), 'GBPUSD': (903, 'GBPUSD', 'CASH')})
    return db


def _asset(db, ticker, timeframe='hourly'):
    a = Asset(db.conn(), ticker, START, END, timeframe)
    a.get_prices(db.conn())
    return a


def test_a_root_says_what_to_use_instead(fut):
    with pytest.raises(ValueError, match=r'ES is a futures root.*ES\.c1'):
        Asset(fut.conn(), 'ES', START, END)


@pytest.mark.parametrize('ticker', ['ES.c1', 'ESH26'])
@pytest.mark.parametrize('timeframe,size', [('hourly', '1 hour'), ('1min', '1 min')])
def test_daily_closes_follow_the_futures_session(fut, ticker, timeframe, size):
    sid = fut.stocks[ticker][0]
    fut.prices[sid] = _bars(sid, [FRI, SUN, MON, MON_EVE], size)
    closes = _asset(fut, ticker, timeframe).get_daily_closes()
    assert [d.strftime('%a') for d in closes.index] == ['Fri', 'Mon', 'Tue']
    assert closes.tolist() == [100.0, 102.0, 103.0]


def test_daily_timeframe_closes_match_the_hourly_ones(fut):
    fut.prices[901] = _bars(901, [FRI, SUN, MON, MON_EVE])
    pd.testing.assert_series_equal(_asset(fut, 'ES.c1', 'daily').get_daily_closes(),
                                   _asset(fut, 'ES.c1').get_daily_closes(), check_freq=False)


def test_stock_closes_are_the_same_by_session_or_utc_day():
    times = [datetime(2026, m, 12, h, tzinfo=timezone.utc) for m in (1, 7) for h in (14, 17, 20)]
    bars = pd.DataFrame({'timestamp': times, 'close': range(6)})
    pd.testing.assert_series_equal(daily_closes_from_bars(bars, 'STK'),
                                   daily_closes_from_bars(bars))


def test_bars_per_day():
    assert [bars_per_day(t) for t in ('1min', 'minute', '5min', '15min', '30min', 'hourly')] == \
        [480, 480, 96, 32, 16, 8]                                # unchanged for stocks
    assert [bars_per_day(t, 'CONTFUT') for t in ('1min', '5min', '15min', '30min', 'hourly')] == \
        [1380, 276, 92, 46, 23]
    assert bars_per_day('hourly', 'CASH') == 24
    assert {bars_per_day('daily', t) for t in ('STK', 'FUT', 'CASH')} == {1}
    assert bars_per_day('weekly', 'FUT') == 1 / 5 and bars_per_day('monthly', 'FUT') is None


def test_offset_growth_looks_one_futures_session_ahead(fut):
    fut.prices[901] = _bars(901, [SUN + timedelta(hours=i) for i in range(30)])
    gain = _asset(fut, 'ES.c1').get_offset_growth(fut.conn(), days=1)['gain_1d']
    assert gain.iloc[0] == pytest.approx(123 / 100 - 1)          # 23 bars on
    assert gain.notna().sum() == 30 - 23


def test_empty_load_names_the_sizes_that_are_stored(fut, caplog):
    fut.prices[901] = _bars(901, [FRI, MON], '1 min')
    with caplog.at_level(logging.WARNING, logger='data_models'):
        assert _asset(fut, 'ES.c1', 'daily')._prices_cache.empty
        assert "no '1 hour' bars" in caplog.text and 'stored sizes: 1 min' in caplog.text
        caplog.clear()
        assert not _asset(fut, 'ES.c1', '1min')._prices_cache.empty
        assert caplog.text == ''


def test_market_puts_stocks_and_futures_on_the_same_days(fut):
    fut.stocks['ACME'] = (904, 'ACME', 'STK')
    fut.prices[901] = _bars(901, [FRI, SUN, MON])
    fut.prices[904] = _bars(904, [FRI, MON], first=50.0)
    fut.watchlists['mixed'] = ['ACME', 'ES.c1']
    m = Market(fut.conn(), START, END, 'mixed', 'daily')
    m.seed_assets(fut.conn())
    m.populate_assets(fut.conn())
    panel = m.get_panel(fut.conn(), 'close')
    assert panel['ACME'].tolist() == [50.0, 51.0] and panel['ES.c1'].tolist() == [100.0, 102.0]
