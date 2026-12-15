"""Goals-oriented price stats (``price_stats``) and the ``Asset`` / ``Market``
wrappers.

DB-free: hand-built daily series with known answers, plus the shared
``FakeDB`` for the analysis-class wrappers.
"""
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from price_models import price_stats as ps
from data_models import Asset, Market


def _series(values, start='2023-01-02'):
    return pd.Series(values, index=pd.bdate_range(start, periods=len(values)), dtype=float)


def _growth(n, g, start='2023-01-02', base=100.0):
    return _series(base * (1 + g) ** np.arange(n), start)


# ----------------------------------------------------------- single stock
def test_52_week_figures():
    c = _series([100.0] * 300 + [90.0] * 100 + [150.0] * 100 + [120.0] * 50)
    r = ps.stock_stats(c, symbol='X')
    assert (r['high_52w'], r['low_52w'], r['last']) == (150.0, 90.0, 120.0)
    assert r['pct_from_52w_high'] == pytest.approx(120 / 150 - 1)
    assert r['pct_above_52w_low'] == pytest.approx(120 / 90 - 1)
    assert r['range_position_52w'] == pytest.approx(0.5)
    assert r['drawdown_from_high'] == pytest.approx(-0.2)
    assert r['max_drawdown_1y'] == pytest.approx(-0.2)


def test_short_history_has_no_52_week_figures():
    r = ps.stock_stats(_growth(200, 0.001))
    assert np.isnan(r['high_52w']) and r['history_days'] < ps.MIN_52W_DAYS
    assert r['above_200d'] is True and not np.isnan(r['vol_1m'])


def test_year_to_date():
    idx = pd.bdate_range('2024-11-01', '2025-03-31')
    c = pd.Series(100.0, index=idx)
    c.loc['2025-01-01':] = 110.0                       # bdate_range includes 1 Jan
    c.loc['2025-02-03'] = 130.0
    r = ps.stock_stats(c)
    assert r['ytd_return'] == pytest.approx(0.10)
    assert (r['ytd_high'], r['ytd_low']) == (130.0, 110.0)
    # no close within 10 days before 1 Jan -> no YTD return
    assert np.isnan(ps.stock_stats(c.loc['2025-01-15':])['ytd_return'])


def test_typical_moves_volatility_and_20_day_moves():
    c = _growth(600, 0.002)                         # steady +0.2% a day
    r = ps.stock_stats(c)
    week = 1.002 ** 5 - 1
    assert r['avg_weekly_move'] == pytest.approx(week, rel=0.05)
    assert r['up_weeks_share'] == 1.0
    assert r['vol_1y'] == pytest.approx(0.0, abs=1e-9)
    assert r['move_20d_median'] == pytest.approx(1.002 ** 20 - 1)
    assert r['move_20d_positive'] == 1.0
    assert r['above_200d'] is True

    sign = np.where(np.arange(600) % 2 == 0, 1.0, -1.0)
    zig = _series(100 * np.exp(np.cumsum(0.01 * sign)))   # ±1% log moves
    z = ps.stock_stats(zig)
    assert z['vol_3m'] == pytest.approx(0.01 * np.sqrt(252), rel=0.02)


def test_vol_percentile_spots_a_calm_patch():
    rng = np.random.default_rng(0)
    r = np.concatenate([rng.normal(0, 0.02, 1100), rng.normal(0, 0.004, 100)])
    s = ps.stock_stats(_series(100 * np.exp(np.cumsum(r)), '2020-01-01'))
    assert s['vol_3m_percentile'] < 0.1


def test_as_of_cuts_the_series():
    c = _growth(600, 0.002)
    r = ps.stock_stats(c, as_of=c.index[399])
    assert r['as_of'] == c.index[399] and r['last'] == pytest.approx(c.iloc[399])


def test_empty_series():
    r = ps.stock_stats(pd.Series(dtype=float), symbol='E')
    assert r['symbol'] == 'E' and np.isnan(r['last'])


# --------------------------------------------------------- table & breadth
def test_stats_table_ranks_and_breadth():
    up = _growth(600, 0.002)
    down = _growth(600, -0.001)
    flat = pd.Series(100.0, index=up.index)
    flat.iloc[-1] = 99.0
    t = ps.stats_table(pd.DataFrame({'UP': up, 'DOWN': down, 'FLAT': flat}))
    t = t.set_index('symbol')
    assert t.loc['UP', 'ytd_return_rank'] == 1.0
    assert t.loc['DOWN', 'ytd_return_rank'] == pytest.approx(1 / 3)
    b = ps.breadth(t.reset_index())
    assert b['n'] == 3
    assert b['near_52w_high'] == pytest.approx(2 / 3)       # UP at its high, FLAT −1%
    assert b['above_200d'] == pytest.approx(1 / 3)
    assert b['up_ytd'] == pytest.approx(1 / 3)


def test_with_dividend_stats():
    t = pd.DataFrame({'symbol': ['A', 'B']})
    m = pd.DataFrame({'symbol': ['A'], 'ttm_yield': [0.03], 'frequency': ['quarterly'],
                      'other': [1]})
    out = ps.with_dividend_stats(t, m)
    assert out.loc[0, 'ttm_yield'] == 0.03 and np.isnan(out.loc[1, 'ttm_yield'])
    assert 'other' not in out.columns


def test_daily_closes_from_bars():
    ts = [datetime(2024, 1, 2, h, tzinfo=timezone.utc) for h in (14, 15, 20)] + \
         [datetime(2024, 1, 3, 15, tzinfo=timezone.utc)]
    bars = pd.DataFrame({'timestamp': ts, 'close': [1.0, 2.0, 3.0, 4.0]})
    d = ps.daily_closes_from_bars(bars)
    assert d.tolist() == [3.0, 4.0]
    assert list(d.index) == [pd.Timestamp('2024-01-02'), pd.Timestamp('2024-01-03')]


# ------------------------------------------------- Asset / Market wrappers
@pytest.fixture
def two_year_db(db):
    """ACME and BETA with one hourly bar per business day for two years."""
    days = pd.bdate_range('2023-01-02', '2024-12-31')
    for sid, sym, g in ((1, 'ACME', 0.001), (2, 'BETA', -0.0005)):
        db.stocks[sym] = (sid, sym)
        px = 100 * (1 + g) ** np.arange(len(days))
        db.prices[sid] = [(sid, d.to_pydatetime().replace(hour=20, tzinfo=timezone.utc),
                           p, p, p, p, 1000.0) for d, p in zip(days, px)]
    db.watchlists['core'] = ['ACME', 'BETA']
    return db


def test_asset_get_price_stats(two_year_db):
    conn = two_year_db.conn()
    a = Asset(conn, 'ACME', '2023-01-01 00:00:00', '2025-01-01 00:00:00')
    with pytest.raises(ValueError):
        a.get_price_stats()                       # prices not loaded yet
    a.get_prices(conn)
    s = a.get_price_stats()
    assert s['symbol'] == 'ACME' and s['last'] == pytest.approx(100 * 1.001 ** 521)
    assert s['pct_from_52w_high'] == pytest.approx(0.0) and s['above_200d'] is True
    weekly = Asset(conn, 'ACME', '2023-01-01 00:00:00', '2025-01-01 00:00:00', 'weekly')
    weekly.get_prices(conn)
    with pytest.raises(ValueError):
        weekly.get_price_stats()


def test_market_get_stats_table(two_year_db):
    conn = two_year_db.conn()
    m = Market(conn, '2023-01-01 00:00:00', '2025-01-01 00:00:00', stock_list='core')
    m.seed_assets(conn)
    m.populate_assets(conn)
    t = m.get_stats_table().set_index('symbol')
    assert t.loc['ACME', 'ytd_return'] > 0 > t.loc['BETA', 'ytd_return']
    assert t.loc['ACME', 'ytd_return_rank'] == 1.0
    assert m.get_stats_table().attrs['breadth']['up_ytd'] == pytest.approx(0.5)
