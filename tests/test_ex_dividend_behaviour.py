"""Ex-date event study (``dividend_analysis``) and its dashboard tab.

DB-free, on synthetic closes where the right answer is known.
"""
import numpy as np
import pandas as pd
import pytest

import dividend_analysis as da
from dashboards.figures import dividends as figs
from dashboards.views import dividend_returns as dr


def _closes(prices, start='2024-01-01', symbol='TEST'):
    days = pd.bdate_range(start, periods=len(prices))
    return pd.DataFrame({'symbol': symbol, 'date': days, 'close': np.asarray(prices, float)})


def _divs(rows, symbol='TEST'):
    df = pd.DataFrame([{'symbol': symbol, 'ex_date': pd.Timestamp(d), 'amount': a,
                        'dividend_type': t, 'frequency': 'quarterly'} for d, a, t in rows],
                      columns=['symbol', 'ex_date', 'amount', 'dividend_type', 'frequency'])
    df['ex_date'] = pd.to_datetime(df['ex_date'])
    return df


def _drop_series(n=60, ex_i=20, price=100.0, div=1.0, recover_after=3):
    """Flat price that drops by exactly ``div`` on day ex_i and climbs back
    over ``recover_after`` days."""
    p = np.full(n, price)
    p[ex_i:] = price - div
    for j in range(recover_after):
        p[ex_i + j] = price - div * (1 - j / recover_after)
    p[ex_i + recover_after:] = price
    return p


def test_exact_dividend_drop_gives_ratio_one_and_recovery():
    c = _closes(_drop_series())
    ex = c['date'].iloc[20]
    ev = da.ex_date_events(_divs([(ex, 1.0, 'regular')]), c)
    assert len(ev) == 1
    e = ev.iloc[0]
    assert e['drop_ratio'] == pytest.approx(1.0)
    assert e['p0'] == pytest.approx(-0.01)
    assert e['p-1'] == 0.0
    assert e['recovery_days'] == 3
    assert e['yield'] == pytest.approx(0.01)
    # Buy 1 day before at 100, sell day 10 at 100, +1 dividend.
    assert e['buy_1d'] == pytest.approx(0.01)
    assert e['buy_1d_ex_div'] == pytest.approx(0.0)


def test_not_recovered_and_specials_ignored():
    p = np.full(60, 100.0)
    p[20:] = 98.0
    c = _closes(p)
    divs = _divs([(c['date'].iloc[20], 1.0, 'regular'), (c['date'].iloc[40], 5.0, 'special')])
    ev = da.ex_date_events(divs, c)
    assert len(ev) == 1
    assert ev['drop_ratio'].iloc[0] == pytest.approx(2.0)
    assert pd.isna(ev['recovery_days'].iloc[0])


def test_ex_date_on_a_non_trading_day_snaps_forward():
    c = _closes(_drop_series())
    # An ex-date between the day-19 and day-20 closes snaps to day 20.
    between = c['date'].iloc[19] + pd.Timedelta(hours=1)
    ev = da.ex_date_events(_divs([(between, 1.0, 'regular')]), c)
    assert len(ev) == 1
    assert ev['drop_ratio'].iloc[0] == pytest.approx(1.0)


def test_events_skipped_near_data_edges_or_gaps():
    c = _closes(_drop_series())
    near_start = c['date'].iloc[3]
    near_end = c['date'].iloc[55]
    after_end = c['date'].iloc[-1] + pd.Timedelta(days=30)
    ev = da.ex_date_events(_divs([(near_start, 1.0, 'regular'), (near_end, 1.0, 'regular'),
                                  (after_end, 1.0, 'regular')]), c)
    assert ev.empty
    # A gap: no close within 4 days after the ex-date.
    gap = c[(c['date'] < '2024-01-29') | (c['date'] > '2024-02-09')]
    ev = da.ex_date_events(_divs([(pd.Timestamp('2024-01-30'), 1.0, 'regular')]), gap)
    assert ev.empty


def test_market_adjustment_cancels_a_uniform_move():
    # Both stocks fall 3% on day 20; only TEST pays a dividend.
    p = np.full(60, 100.0)
    p[20:] = 97.0
    a, b = _closes(p, symbol='TEST'), _closes(p, symbol='MKT')
    data = da.DividendData('wl', pd.DataFrame({'symbol': ['TEST', 'MKT']}),
                           _divs([(a['date'].iloc[20], 1.0, 'regular')]),
                           pd.concat([a, b], ignore_index=True), pd.DataFrame())
    raw = da.watchlist_events(data)
    adj = da.watchlist_events(data, adjust_market=True)
    assert raw['p0'].iloc[0] == pytest.approx(-0.03)
    assert adj['p0'].iloc[0] == pytest.approx(0.0, abs=1e-12)
    assert adj['drop_ratio'].iloc[0] == pytest.approx(0.0, abs=1e-9)


def test_market_index_equal_weight():
    a = _closes([100, 110, 110], symbol='A')
    b = _closes([50, 50, 55], symbol='B')
    idx = da.market_index(pd.concat([a, b], ignore_index=True))
    # Day 1: (+10% + 0%) / 2 = +5%; day 2: (0% + 10%) / 2 = +5%.
    assert list(idx) == pytest.approx([1.0, 1.05, 1.05 * 1.05])


def _two_stock_events():
    rows = []
    for sym, drops in (('AAA', [1.0, 1.0, 1.0]), ('BBB', [0.5, 0.5, 0.5])):
        p = np.full(200, 100.0)
        divs = []
        for i, ex_i in enumerate((30, 90, 150)):
            p[ex_i:ex_i + 5] = 100 - drops[i]
            divs.append((ex_i, 1.0))
        c = _closes(p, symbol=sym)
        rows.append((c, _divs([(c['date'].iloc[i], a, 'regular') for i, a in divs], symbol=sym)))
    closes = pd.concat([r[0] for r in rows], ignore_index=True)
    divs = pd.concat([r[1] for r in rows], ignore_index=True)
    return da.DividendData('wl', pd.DataFrame({'symbol': ['AAA', 'BBB']}), divs, closes,
                           pd.DataFrame())


def test_summaries():
    data = _two_stock_events()
    ev = da.watchlist_events(data)
    assert len(ev) == 6
    path = da.event_path_summary(ev)
    assert list(path.index) == list(range(-5, 11))
    assert path.loc[0, 'median'] == pytest.approx(-0.0075)
    assert path.loc[-1, 'mean'] == 0.0
    s = da.event_stock_summary(ev).set_index('symbol')
    assert list(s.columns) == da.EVENT_SUMMARY_COLUMNS[1:]
    assert s.loc['AAA', 'median_drop_ratio'] == pytest.approx(1.0)
    assert s.loc['BBB', 'median_drop_ratio'] == pytest.approx(0.5)
    assert s.loc['AAA', 'recovered_share'] == 1.0 and s.loc['AAA', 'median_recovery_days'] == 5
    assert s.loc['AAA', 'buy_1d_hit_rate'] == 1.0                  # flat price + dividend
    assert da.event_stock_summary(ev.iloc[0:0]).empty
    assert da.event_path_summary(ev.iloc[0:0]).empty


def test_ex_date_view_data_and_overlay():
    data = _two_stock_events()
    view = dr.ex_date_view_data(data, adjust=False, ticker='AAA')
    assert '6 ex-dates across 2 stocks' in view['status'] and 'Overlay AAA: 3 events' in view['status']
    assert view['stock_path'].loc[0, 'median'] == pytest.approx(-0.01)
    assert len(view['rows']) == 2 and view['rows'][0]['symbol'] == 'AAA'
    labels = dict(view['headline'])
    assert labels['Events'] == '6 / 2 stocks'
    assert labels['Median day-0 drop'] == '0.75× dividend'
    # Overlay ticker from outside the watchlist (its own data).
    other = _two_stock_events()
    other = da.DividendData('ZZZ', other.members, other.dividends[other.dividends.symbol == 'BBB'],
                            other.closes[other.closes.symbol == 'BBB'], pd.DataFrame())
    view2 = dr.ex_date_view_data(data, adjust=True, ticker='BBB', stock_data=other)
    assert view2['stock_path'] is not None
    none = dr.ex_date_view_data(data, adjust=False, ticker='NOPE')
    assert none['stock_path'] is None and 'NOPE: no events to overlay' in none['status']


def test_event_figure_and_columns():
    data = _two_stock_events()
    view = dr.ex_date_view_data(data, adjust=False, ticker='AAA')
    fig = figs.event_path_figure(view['path'], view['stock_path'], 'AAA', view['median_yield'], False)
    names = [t.name for t in fig.data]
    assert 'Watchlist median' in names and 'AAA median' in names
    assert not figs.event_path_figure(pd.DataFrame(), None, None, None, False).data
    fields = {c['field'] for c in dr.event_column_defs()}
    assert fields <= set(da.EVENT_SUMMARY_COLUMNS)
