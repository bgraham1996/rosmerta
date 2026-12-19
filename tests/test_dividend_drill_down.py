"""Dividend Returns view: the Stock (drill-down) tab.

DB-free: calendar totals and the single-stock loader in ``dividend_analysis``,
the pure ``stock_view_data`` / ``headline_items`` helpers, and the figure
builders (they must build for normal, special-paying and empty stocks).
"""
from datetime import date
from decimal import Decimal

import pandas as pd
import pytest

import dividend_analysis as da
from dashboards.figures import dividends as figs
from dashboards.views import dividend_returns as dr


def _divs(rows, frequency='quarterly', symbol='TEST'):
    df = pd.DataFrame(
        [{'symbol': symbol, 'ex_date': pd.Timestamp(r[0]), 'amount': float(r[1]),
          'dividend_type': r[2] if len(r) > 2 else 'regular', 'frequency': frequency}
         for r in rows],
        columns=['symbol', 'ex_date', 'amount', 'dividend_type', 'frequency'])
    df['ex_date'] = pd.to_datetime(df['ex_date'])
    return df


def _quarterly(y0, y1, amount, symbol='TEST'):
    return [(f'{y}-{m:02d}-15', amount(y)) for y in range(y0, y1 + 1) for m in (3, 6, 9, 12)]


def _data(divs, symbol='TEST', name='Test Co', price=50.0):
    days = pd.bdate_range('2020-01-01', '2026-11-12')
    return da.DividendData(
        list_name=symbol,
        members=pd.DataFrame({'symbol': [symbol], 'name': [name], 'country': [None],
                              'currency': ['USD']}),
        dividends=divs,
        closes=pd.DataFrame({'symbol': symbol, 'date': days, 'close': price}),
        fundamentals=pd.DataFrame(columns=['symbol', 'period_end', 'period_type', 'fiscal_year',
                                           'eps_diluted', 'free_cash_flow', 'shares_outstanding']),
    )


# ── calendar_totals ─────────────────────────────────────────────────────
def test_calendar_totals_partial_years_growth_and_specials():
    rows = [('2016-12-15', 0.5)] + _quarterly(2017, 2025, lambda y: 0.5 if y < 2020 else 0.6)
    rows += [('2026-03-15', 0.6), ('2018-07-01', 2.0, 'special')]
    t = da.calendar_totals(_divs(rows), '2026-06-01').set_index('year')
    assert list(t.index) == list(range(2016, 2027))
    assert t.loc[2016, 'partial'] and t.loc[2026, 'partial'] and not t.loc[2020, 'partial']
    assert t.loc[2017, 'growth'] is None                 # previous year partial
    assert t.loc[2018, 'special'] == pytest.approx(2.0)
    assert t.loc[2018, 'regular'] == pytest.approx(2.0)  # special kept separate
    assert t.loc[2020, 'growth'] == pytest.approx(0.2)
    assert t.loc[2026, 'growth'] is None
    assert t.loc[2025, 'payments'] == 4


def test_calendar_totals_runs_to_current_year_for_stopped_payer():
    t = da.calendar_totals(_divs(_quarterly(2018, 2020, lambda y: 1.0)), '2023-05-01')
    assert t['year'].max() == 2023 and t.set_index('year').loc[2022, 'regular'] == 0.0
    assert da.calendar_totals(_divs([]), '2023-05-01').empty


# ── single-stock loader ─────────────────────────────────────────────────
class _Cursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        assert params == ('KO',)
        self.conn.calls += 1
        if 'FROM dividends' in sql:
            self.rows = [('KO', date(2025, 12, 1), Decimal('0.51'), 'regular', 'quarterly')]
        elif 'FROM price_bars' in sql:
            assert "AT TIME ZONE 'America/New_York'" in sql
            self.rows = [('KO', date(2025, 12, 1), Decimal('70.1'))]
        elif 'FROM fundamentals' in sql:
            self.rows = []
        else:
            self.rows = [('KO', 'Coca-Cola', None, 'USD')]

    def fetchall(self):
        return self.rows


class _Conn:
    calls = 0

    def cursor(self):
        return _Cursor(self)


def test_load_stock_data_and_cache():
    da.clear_cache()
    conn = _Conn()
    data = da.load_stock_data(conn, 'KO')
    assert conn.calls == 4 and data.list_name == 'KO'
    assert data.dividends['amount'].iloc[0] == pytest.approx(0.51)
    assert data.closes['date'].iloc[0] == pd.Timestamp('2025-12-01')
    assert da.load_stock_data(conn, 'KO') is data and conn.calls == 4
    da.clear_cache()


# ── view helpers ────────────────────────────────────────────────────────
def test_stock_view_data_and_headline():
    divs = _divs(_quarterly(2017, 2026, lambda y: 0.5)[:-1] + [('2019-07-01', 3.0, 'special')])
    view = dr.stock_view_data(_data(divs), 'TEST')
    assert view['metrics']['forward_yield'] == pytest.approx(0.04)
    labels = dict(view['headline'])
    assert labels['Fwd yield'] == '4.00%'
    assert labels['Last close'] == '$50.00'
    assert labels['GAAP payout'] == '—'
    assert '39 regular + 1 special payments since 2017-03-15' in view['status']
    assert 'Test Co' in view['status']
    assert not view['totals'].empty and not view['yield_history'].empty


def test_headline_marks_stopped_and_variable():
    base = {'last_close': 10.0, 'no_cut_streak': 0, 'growth_streak': 0}
    assert dict(dr.headline_items({**base, 'stopped': True}))['Fwd yield'] == 'stopped'
    var = dict(dr.headline_items({**base, 'forward_yield': 0.05, 'variable': True}))
    assert var['Fwd yield'] == '5.00% (TTM, variable)'
    assert dict(dr.headline_items({**base, 'cagr_max': 0.1, 'cagr_max_years': 8}))['Growth max (8y)'] == '10.0%'


def test_stock_view_data_no_dividends():
    view = dr.stock_view_data(_data(_divs([])), 'AMZN')
    assert 'no dividends on record' in view['status']
    assert view['headline'] == [] and view['yield_history'].empty


# ── figures ─────────────────────────────────────────────────────────────
def test_figures_build_for_normal_special_and_empty():
    divs = _divs(_quarterly(2019, 2025, lambda y: 0.5) + [('2021-07-01', 3.0, 'special')])
    data = _data(divs)
    view = dr.stock_view_data(data, 'TEST')
    pay = figs.payment_history_figure(divs, view['totals'], 'TEST')
    names = {t.name for t in pay.data}
    assert {'Regular', 'Special', 'Regular total', 'Special total'} <= names
    totals_bar = next(t for t in pay.data if t.name == 'Regular total')
    assert 'partial' in totals_bar.text
    yld = figs.yield_history_figure(view['yield_history'], view['metrics'], 'TEST')
    assert len(yld.data) == 1 and len(yld.layout.shapes) == 2
    price = figs.price_with_ex_dates_figure(data.closes, divs, 'TEST')
    assert {t.name for t in price.data} == {'Close', 'Ex-date (regular)', 'Ex-date (special)'}
    empty = figs.payment_history_figure(_divs([]), pd.DataFrame(), 'X')
    assert not empty.data and empty.layout.annotations
    assert not figs.yield_history_figure(pd.Series(dtype=float), {}, 'X').data
    assert not figs.price_with_ex_dates_figure(data.closes.iloc[0:0], divs, 'X').data


def test_layout_has_stock_tab_components():
    layout = dr.DividendReturnsView().layout()
    ids = set()

    def walk(node):
        cid = getattr(node, 'id', None)
        if cid:
            ids.add(cid)
        children = getattr(node, 'children', None)
        for child in children if isinstance(children, list) else [children]:
            if child is not None and not isinstance(child, str):
                walk(child)
    walk(layout)
    assert {'dividend_returns--ticker', 'dividend_returns--payments-chart',
            'dividend_returns--yield-chart', 'dividend_returns--price-chart',
            'dividend_returns--headline'} <= ids


def test_resolve_symbol_still_reexported_from_deep_dive():
    from dashboards.symbols import resolve_symbol
    from dashboards.views.asset_deep_dive import _resolve_symbol
    assert _resolve_symbol is resolve_symbol
