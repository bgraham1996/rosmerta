"""Income projector: ``dividend_analysis`` income maths and the Income tab.

DB-free. The headline default is $1,000 per ticker.
"""
from datetime import date

import pandas as pd
import pytest

import dividend_analysis as da
from dashboards.figures import dividends as figs
from dashboards.views import dividend_returns as dr


def _metrics(rows):
    base = {c: None for c in da.METRIC_COLUMNS}
    return pd.DataFrame([{**base, 'payments': 20, 'stopped': False, 'variable': False, **r}
                         for r in rows], columns=da.METRIC_COLUMNS)


def _divs(symbol, dates, amount=1.0):
    df = pd.DataFrame({'symbol': symbol, 'ex_date': pd.to_datetime(dates), 'amount': amount,
                       'dividend_type': 'regular', 'frequency': 'quarterly'})
    return df


M = _metrics([
    {'symbol': 'FOUR', 'last_close': 100.0, 'forward_dividend': 4.0, 'forward_yield': 0.04,
     'ttm_dividend': 3.9, 'cagr_5y': 0.05},
    {'symbol': 'FAST', 'last_close': 50.0, 'forward_dividend': 1.0, 'forward_yield': 0.02,
     'cagr_5y': 0.40, 'cagr_max': 0.30},
    {'symbol': 'VAR', 'last_close': 20.0, 'forward_dividend': 1.0, 'forward_yield': 0.05,
     'variable': True, 'cagr_max': -0.5},
    {'symbol': 'STOP', 'last_close': 10.0, 'forward_dividend': None, 'forward_yield': None,
     'ttm_dividend': 0.0, 'stopped': True},
    {'symbol': 'TTM', 'last_close': 10.0, 'forward_dividend': None, 'ttm_dividend': 0.5},
])


def test_default_is_1000_and_4pct_pays_40():
    pos = da.income_positions(M, {'FOUR': None})
    r = pos.iloc[0]
    assert da.DEFAULT_INVESTMENT == 1000.0
    assert r['amount'] == 1000.0 and r['shares'] == pytest.approx(10.0)
    assert r['annual_income'] == pytest.approx(40.0)
    assert r['monthly_income'] == pytest.approx(40.0 / 12)
    assert r['yield_on_cost'] == pytest.approx(0.04)
    assert (r['growth'], r['growth_source']) == (0.05, '5y')


def test_positions_notes_growth_cap_and_fallbacks():
    pos = da.income_positions(M, {s: 1000 for s in ['FAST', 'VAR', 'STOP', 'TTM', 'NOPE']})
    p = pos.set_index('symbol')
    assert list(pos['symbol']) == ['FAST', 'VAR', 'STOP', 'TTM', 'NOPE']   # order kept
    assert p.loc['FAST', 'growth'] == da.GROWTH_CAP and 'capped' in p.loc['FAST', 'growth_source']
    assert p.loc['VAR', 'growth'] == -da.GROWTH_CAP and p.loc['VAR', 'note'] == 'variable: TTM used'
    assert p.loc['STOP', 'annual_income'] == 0.0 and p.loc['STOP', 'note'] == 'stopped paying'
    assert p.loc['STOP', 'growth_source'] == 'stopped'
    assert p.loc['TTM', 'annual_income'] == pytest.approx(50.0) and 'TTM' in p.loc['TTM', 'note']
    assert p.loc['NOPE', 'note'] == 'not in watchlist' and p.loc['NOPE', 'annual_income'] == 0


def test_payment_calendar_quarterly_sums_to_annual_income():
    pos = da.income_positions(M, {'FOUR': 1000})
    divs = {'FOUR': _divs('FOUR', ['2025-03-01', '2025-06-01', '2025-09-01', '2025-12-01'])}
    cal = da.payment_calendar(pos, divs, '2025-12-10')
    assert len(cal) == 4
    assert cal['amount'].sum() == pytest.approx(40.0)
    assert cal['month'].min() == pd.Timestamp('2026-03-01')
    assert da.payment_calendar(pos, {}, '2025-12-10').empty           # no history -> no dates


def test_projected_ex_dates():
    d = _divs('X', ['2025-01-01', '2025-04-02', '2025-07-02', '2025-10-01'])
    dates = da.projected_ex_dates(d, '2025-10-15', months=12)
    assert len(dates) == 4 and dates[0] > date(2025, 10, 15)
    assert da.projected_ex_dates(d.iloc[:1], '2025-10-15') == []
    # 90-day gaps would fit five payments into a year; a quarterly payer gets four.
    tight = _divs('X', ['2025-01-01', '2025-04-01', '2025-06-30', '2025-09-28'])
    # Next estimate 2025-12-27; 2025-12-27 + 4 × 90 days = 2026-12-22, inside the year.
    assert len(da.projected_ex_dates(tight, '2025-12-26')) == 4
    # Without a frequency: every gap inside the window.
    free = tight.assign(frequency=None)
    assert len(da.projected_ex_dates(free, '2025-12-26')) == 5


def test_project_income_growth_and_reinvest():
    pos = da.income_positions(M, {'FOUR': 1000})
    plain = da.project_income(pos, years=3)
    assert list(plain['income'].round(4)) == [40.0, 42.0, 44.1]
    assert list(plain['value'].round(2)) == [1000.0, 1050.0, 1102.5]
    re = da.project_income(pos, years=3, reinvest=True)
    # Constant 4% yield: shares grow 4% a year on top of 5% dividend growth.
    assert re['income'].iloc[0] == pytest.approx(40.0)
    assert re['income'].iloc[1] == pytest.approx(40 * 1.05 * 1.04)
    assert (re['income'] >= plain['income']).all()
    assert da.project_income(da.income_positions(M, {'NOPE': 1}), 3).empty


def test_merge_amounts_defaults_edits_and_reset():
    rows = [{'symbol': 'A', 'amount': 2500}, {'symbol': 'B', 'amount': 'bad'}]
    assert dr.merge_amounts(['A', 'B', 'C'], rows, 1000) == {'A': 2500.0, 'B': 1000.0, 'C': 1000.0}
    assert dr.merge_amounts(['A', 'C'], rows, 500, reset=True) == {'A': 500.0, 'C': 500.0}
    assert dr.merge_amounts(['A'], None, None) == {'A': 1000.0}
    assert dr.merge_amounts(['A'], [{'symbol': 'A', 'amount': -5}], 1000) == {'A': 1000.0}


def test_default_tickers_and_options():
    m = M.copy()
    m['no_cut_streak'] = [8, 5, 8, 0, 8]
    assert dr.default_income_tickers(m, n=2) == ['FOUR', 'FAST']     # VAR/STOP/TTM excluded
    m.loc[m['symbol'] == 'FOUR', 'no_cut_streak'] = 0                 # a recent cutter
    assert dr.default_income_tickers(m, n=2) == ['FAST']
    opts = {o['value']: o['label'] for o in dr.income_ticker_options(M)}
    assert opts['FOUR'] == 'FOUR · 4.00%' and opts['STOP'] == 'STOP · stopped'


def test_income_view_data_and_figures():
    divs = {'FOUR': _divs('FOUR', ['2025-03-01', '2025-06-01', '2025-09-01', '2025-12-01'])}
    view = dr.income_view_data(M, divs, {'FOUR': 1000, 'FAST': 1000}, 1000, 10, '2025-12-10')
    h = dict(view['headline'])
    assert h['Invested'] == '$2,000 in 2'
    assert h['Annual income'] == '$60.00'
    assert h['Yield on cost'] == '3.00%'
    assert 'Year 10 income: spent / reinvested' in h
    assert view['rows'][0]['growth_label'] == '+5.0% (5y)'
    cal = figs.payment_calendar_figure(view['calendar'])
    assert 'FOUR' in {t.name for t in cal.data}
    proj = figs.income_projection_figure(view['plain'], view['reinvested'])
    assert {'Income (spent)', 'Income (reinvested)'} <= {t.name for t in proj.data}
    assert not figs.payment_calendar_figure(dr.pd_empty_calendar()).data
    assert not figs.income_projection_figure(view['plain'].iloc[0:0], view['plain'].iloc[0:0]).data


def test_income_columns_and_layout():
    fields = {c['field'] for c in dr.income_column_defs()}
    assert fields <= set(da.INCOME_COLUMNS) | {'growth_label'}
    amount = next(c for c in dr.income_column_defs() if c['field'] == 'amount')
    assert amount['editable'] is True
    layout = dr.DividendReturnsView().layout()
    found = []

    def walk(node):
        if getattr(node, 'id', None) == 'dividend_returns--income-default':
            found.append(node.value)
        children = getattr(node, 'children', None)
        for c in children if isinstance(children, list) else [children]:
            if c is not None and not isinstance(c, str):
                walk(c)
    walk(layout)
    assert found == [1000.0]


def test_app_registers_income_callbacks():
    from dashboards.app import create_app
    outputs = ' '.join(create_app().callback_map)
    assert 'dividend_returns--income-grid.rowData' in outputs
    assert 'dividend_returns--income-tickers.value' in outputs
