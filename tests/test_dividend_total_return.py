"""Total-return split: ``dividend_analysis`` maths and the Total return tab.

DB-free, with synthetic closes where the answer is known.
"""
import numpy as np
import pandas as pd
import pytest

import dividend_analysis as da
from dashboards.figures import dividends as figs
from dashboards.views import dividend_returns as dr


def _closes(symbol, start, end, price=100.0, slope=0.0):
    days = pd.bdate_range(start, end)
    return pd.DataFrame({'symbol': symbol, 'date': days,
                         'close': price + slope * np.arange(len(days))})


def _divs(symbol, rows):
    df = pd.DataFrame([{'symbol': symbol, 'ex_date': pd.Timestamp(d), 'amount': a,
                        'dividend_type': t, 'frequency': 'quarterly'} for d, a, t in rows],
                      columns=['symbol', 'ex_date', 'amount', 'dividend_type', 'frequency'])
    df['ex_date'] = pd.to_datetime(df['ex_date'])
    return df


Q = [('2024-03-15', 1.0, 'regular'), ('2024-06-14', 1.0, 'regular'),
     ('2024-09-13', 1.0, 'regular'), ('2024-12-13', 1.0, 'regular')]


def test_flat_price_with_4pct_dividends():
    r = da.total_return_split(_divs('X', Q), _closes('X', '2024-01-01', '2024-12-31'),
                              '2024-01-01', '2024-12-31')
    assert r['price_return'] == pytest.approx(0.0)
    assert r['dividend_return'] == pytest.approx(0.04)
    assert r['total_return'] == pytest.approx(0.04)
    # Reinvesting at a flat 100: (1.01)^4 - 1.
    assert r['total_return_reinvested'] == pytest.approx(1.01 ** 4 - 1)
    assert r['total_return_reinvested'] >= r['total_return']
    assert r['dividends'] == 4 and r['dividend_share'] == pytest.approx(1.0)
    assert not r['late_start']


def test_specials_count_and_window_edges():
    divs = _divs('X', Q + [('2024-07-01', 5.0, 'special'), ('2023-12-15', 9.0, 'regular')])
    r = da.total_return_split(divs, _closes('X', '2024-01-01', '2024-12-31'),
                              '2024-01-01', '2024-12-31')
    assert r['dividends'] == 5 and r['dividend_return'] == pytest.approx(0.09)


def test_no_ex_dates_means_zero_dividend_return():
    c = _closes('X', '2024-01-01', '2024-03-01', price=100, slope=0.5)
    r = da.total_return_split(_divs('X', Q), c, '2024-01-01', '2024-03-01')
    assert r['dividend_return'] == 0 and r['dividends'] == 0
    assert r['total_return_reinvested'] == pytest.approx(r['price_return'])
    assert r['price_return'] > 0


def test_late_start_and_too_short():
    c = _closes('NEW', '2024-06-03', '2024-12-31')
    r = da.total_return_split(_divs('NEW', Q), c, '2024-01-01', '2024-12-31')
    assert r['late_start'] and r['start_date'].isoformat() == '2024-06-03'
    assert da.total_return_split(_divs('X', Q), c.iloc[:1], '2024-01-01', '2024-12-31') is None


def _data():
    closes = pd.concat([_closes('FLAT', '2020-01-01', '2024-12-31'),
                        _closes('GROW', '2020-01-01', '2024-12-31', price=50, slope=0.05),
                        _closes('NOPAY', '2020-01-01', '2024-12-31', price=10, slope=0.01)],
                       ignore_index=True)
    divs = pd.concat([_divs('FLAT', Q), _divs('GROW', [('2024-06-14', 0.5, 'regular')])],
                     ignore_index=True)
    return da.DividendData('wl', pd.DataFrame({'symbol': ['FLAT', 'GROW', 'NOPAY']}),
                           divs, closes, pd.DataFrame())


def test_watchlist_total_returns_sorted_and_payers_only():
    df = da.watchlist_total_returns(_data(), '2024-01-01', '2024-12-31')
    assert list(df.columns) == da.TOTAL_RETURN_COLUMNS
    assert set(df['symbol']) == {'FLAT', 'GROW'}
    assert df['total_return_reinvested'].is_monotonic_decreasing
    with_all = da.watchlist_total_returns(_data(), '2024-01-01', '2024-12-31',
                                          include_non_payers=True)
    assert 'NOPAY' in set(with_all['symbol'])


def test_window_dates():
    as_of, earliest = pd.Timestamp('2026-11-12'), pd.Timestamp('2020-01-02')
    assert dr.window_dates('1y', as_of, earliest) == (pd.Timestamp('2025-11-12'), as_of)
    assert dr.window_dates('since_2020', as_of, earliest) == (earliest, as_of)
    assert dr.window_dates('custom', as_of, earliest, '2019-01-01', '2030-01-01') == (earliest, as_of)
    assert dr.window_dates('custom', as_of, earliest, '2022-01-03', None) == (
        pd.Timestamp('2022-01-03'), as_of)


def test_total_return_view_data_and_figure():
    view = dr.total_return_view_data(_data(), pd.Timestamp('2024-01-01'), pd.Timestamp('2024-12-31'))
    h = dict(view['headline'])
    assert h['Stocks'] == '2'
    assert h['Dividends ≥ half the move'] == '1 of 2'
    assert '2024-01-01 → 2024-12-31' in view['status']
    assert view['rows'][0]['start_date'] == '2024-01-01'
    fig = figs.total_return_figure(view['df'], highlight='FLAT')
    assert [t.name for t in fig.data] == ['Price', 'Dividends', 'Total, reinvested']
    assert fig.layout.barmode == 'relative' and len(fig.layout.shapes) >= 1
    assert not figs.total_return_figure(view['df'].iloc[0:0]).data
    empty = dr.total_return_view_data(_data(), pd.Timestamp('2030-01-01'), pd.Timestamp('2031-01-01'))
    assert empty['headline'] == [] and 'No stocks' in empty['status']


def test_columns_and_callback_registered():
    fields = {c['field'] for c in dr.total_return_column_defs()}
    assert fields <= set(da.TOTAL_RETURN_COLUMNS)
    from dashboards.app import create_app
    assert 'dividend_returns--tr-grid.rowData' in ' '.join(create_app().callback_map)
