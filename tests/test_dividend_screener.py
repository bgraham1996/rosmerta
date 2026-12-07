"""Dividend Returns view: screener row shaping, filtering and registration.

DB-free. The view module must import and build its layout without touching
Postgres (no import-time queries anywhere in ``dashboards.views``).
"""
from datetime import date

import pandas as pd
import pytest

import dividend_analysis as da
from dashboards.views import dividend_returns as dr


def _metrics():
    base = {c: None for c in da.METRIC_COLUMNS}
    rows = [
        {**base, 'symbol': 'KO', 'name': 'Coke', 'forward_yield': 0.03, 'ttm_yield': 0.029,
         'no_cut_streak': 8, 'payout_ratio': 0.6, 'payments': 40, 'stopped': False,
         'variable': False, 'specials_5y': 0, 'next_ex_date_est': date(2026, 12, 17),
         'cagr_5y': float('nan')},
        {**base, 'symbol': 'PFE', 'forward_yield': 0.06, 'ttm_yield': 0.06, 'no_cut_streak': 8,
         'payout_ratio': 2.4, 'payments': 40, 'stopped': False, 'variable': False,
         'specials_5y': 0},
        {**base, 'symbol': 'SQM', 'forward_yield': 0.045, 'ttm_yield': 0.045,
         'no_cut_streak': 0, 'payments': 30, 'stopped': False, 'variable': True,
         'specials_5y': 2},
        {**base, 'symbol': 'INTC', 'forward_yield': None, 'ttm_yield': 0.0, 'no_cut_streak': 0,
         'payments': 30, 'stopped': True, 'variable': False, 'specials_5y': 0},
        {**base, 'symbol': 'AMZN', 'ttm_yield': 0.0, 'no_cut_streak': 0, 'payments': 0,
         'stopped': True, 'variable': False, 'specials_5y': 0},
    ]
    return pd.DataFrame(rows, columns=da.METRIC_COLUMNS)


def test_metrics_to_rows_is_json_safe_and_flags():
    rows = {r['symbol']: r for r in dr.metrics_to_rows(_metrics())}
    assert rows['KO']['cagr_5y'] is None                     # NaN -> None
    assert rows['KO']['next_ex_date_est'] == '2026-12-17'    # date -> ISO
    assert rows['KO']['flags'] == ''
    assert rows['SQM']['flags'] == 'variable, 2 specials'
    assert rows['INTC']['flags'] == 'stopped'
    assert rows['AMZN']['flags'] == 'no dividends'
    assert all(not hasattr(v, 'item') for r in rows.values() for v in r.values())


def test_filter_defaults_hide_stopped_and_non_payers():
    rows = dr.metrics_to_rows(_metrics())
    assert [r['symbol'] for r in dr.filter_rows(rows)] == ['KO', 'PFE', 'SQM']
    shown = dr.filter_rows(rows, show=[dr.SHOW_STOPPED, dr.SHOW_NON_PAYERS])
    assert {r['symbol'] for r in shown} == {'KO', 'PFE', 'SQM', 'INTC', 'AMZN'}


def test_filter_min_yield_streak_and_payout():
    rows = dr.metrics_to_rows(_metrics())
    assert [r['symbol'] for r in dr.filter_rows(rows, min_yield_pct=4)] == ['PFE', 'SQM']
    assert [r['symbol'] for r in dr.filter_rows(rows, min_streak=5)] == ['KO', 'PFE']
    assert [r['symbol'] for r in dr.filter_rows(rows, show=[dr.HIDE_HIGH_PAYOUT])] == ['KO', 'SQM']


def test_freshness_text():
    data = da.DividendData(
        list_name='x', members=pd.DataFrame(),
        dividends=pd.DataFrame({'ex_date': pd.to_datetime(['2026-11-16'])}),
        closes=pd.DataFrame({'date': pd.to_datetime(['2026-11-12'])}),
        fundamentals=pd.DataFrame())
    text = dr.freshness_text(data, pd.Timestamp('2026-11-12'))
    assert 'prices to 2026-11-12' in text and 'latest ex-date 2026-11-16' in text
    assert 'estimates' in text


def test_view_registers_and_builds_layout_without_db():
    from dashboards.registry import get_registered_views
    views = get_registered_views()
    assert views['dividend_returns'] is dr.DividendReturnsView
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
    assert {'dividend_returns--grid', 'dividend_returns--watchlist',
            'dividend_returns--selected-symbol'} <= ids


def test_column_fields_exist_in_metrics():
    fields = {c['field'] for c in dr.column_defs() if 'field' in c}
    assert fields <= set(da.METRIC_COLUMNS) | {'flags'}


def test_app_builds_with_all_callbacks():
    from dashboards.app import create_app
    app = create_app()
    outputs = ' '.join(app.callback_map)
    assert 'dividend_returns--grid.rowData' in outputs
