"""Market vs Asset view: row shaping, stock-tab data, figures and layout.

DB-free: a synthetic six-stock watchlist (one industry group) with
fundamentals and a SPY benchmark. The view module must import and build its
layout without touching Postgres.
"""
import json

import numpy as np
import pandas as pd
import pytest

from price_models import market_comparison as mc
from dashboards.figures import market_vs_asset as figs
from dashboards.views import market_vs_asset as mva

pytestmark = pytest.mark.usefixtures('unit_scale_shares')
COLS = mc.FUNDAMENTAL_COLUMNS


def _company(sym, q_ni):
    rows = []
    bal = dict(total_equity=500.0, total_debt=100.0, cash_and_equivalents=50.0,
               shares_outstanding=100.0)
    for y in (2021, 2022, 2023, 2024):
        for i, md in enumerate(['03-31', '06-30', '09-30', '12-31'], 1):
            rec = {c: np.nan for c in COLS}
            rec.update(symbol=sym, period_end=pd.Timestamp(f'{y}-{md}'), period_type=f'Q{i}',
                       fiscal_year=y, revenue=100.0, net_income=q_ni,
                       free_cash_flow=5.0 if i == 1 else np.nan, **bal)
            rows.append(rec)
        rec = {c: np.nan for c in COLS}
        rec.update(symbol=sym, period_end=pd.Timestamp(f'{y}-12-31'), period_type='FY',
                   fiscal_year=y, revenue=400.0, net_income=4 * q_ni, free_cash_flow=24.0, **bal)
        rows.append(rec)
    return rows


@pytest.fixture
def data():
    n = 1000
    idx = pd.bdate_range('2021-06-01', periods=n)
    rng = np.random.default_rng(9)
    mkt = rng.normal(0.0003, 0.01, n)
    syms = [f'S{k}' for k in range(1, 7)]
    closes, fund = [], []
    for k, s in enumerate(syms, 1):
        px = 10 * k * np.cumprod(1 + 0.8 * mkt + rng.normal(0, 0.008, n))
        closes += [(s, d, p) for d, p in zip(idx, px)]
        fund += _company(s, q_ni=5.0 + k)
    return mc.ComparisonData(
        list_name='core',
        members=pd.DataFrame({'symbol': syms, 'name': [f'Name {s}' for s in syms]}),
        closes=pd.DataFrame(closes, columns=['symbol', 'date', 'close']),
        benchmark_closes=pd.DataFrame([('SPY', d, p) for d, p in
                                       zip(idx, 400 * np.cumprod(1 + mkt))],
                                      columns=['symbol', 'date', 'close']),
        tags=pd.DataFrame([(s, 'industry', 'pharma') for s in syms],
                          columns=['symbol', 'category', 'tag']),
        fundamentals=pd.DataFrame(fund, columns=COLS))


@pytest.fixture
def table(data):
    return mva.screener_table(data, 'SPY', n_sims=200)


def test_screener_table_joins_every_part(data, table):
    assert len(table) == 6 and table['symbol'].tolist() == sorted(table['symbol'])
    for col in ('name', 'excess_1y', 'beta', 'pe', 'pe_vs_peers', 'fv_mid', 'upside',
                'band_position', '3m_width', 'stretch_50', 'market_share_3m', 'peer_group'):
        assert col in table.columns, col
    assert table['peer_group'].eq('pharma').all()
    assert table['beta'].notna().all() and table['pe'].notna().all()
    rows = mva.table_to_rows(table)
    json.dumps(rows)                                   # JSON-safe for AG Grid
    fields = {c['field'] for c in mva.column_defs() if 'field' in c}
    assert fields <= set(table.columns)


def test_headline_items(table):
    row = table.iloc[0].to_dict()
    items = dict(mva.headline_items(row, 'SPY'))
    assert items['Last close'].startswith('$')
    assert 'Excess 1y vs SPY' in items
    assert 'vs peers' in items['P/E']
    assert items['3m range (10–90)'].count('$') == 2
    blank = dict(mva.headline_items({}, 'universe'))
    assert blank['Fair value (mid)'] == '—' and 'Excess 1y vs Watchlist' in blank


def test_comparison_levels_rebased(data):
    end = data.prices.index.max()
    lv = mva.comparison_levels(data, 'S1', end - pd.DateOffset(years=1), end)
    assert set(lv.columns) == {'stock', 'SPY', 'universe', 'peers'}
    first = lv.iloc[0]
    r = mc.stock_vs_benchmarks(data, 'S1').loc[lv.index[0]]
    assert first['stock'] == pytest.approx(100 * (1 + r['stock']))


def test_stock_view_data_and_figures(data, table):
    v = mva.stock_view_data(data, table, 'S3', 'SPY', 1, n_sims=200)
    assert v['headline'] and "peers: industry 'pharma' (5 others)" in v['status']
    assert v['peer_label'] == 'Peer median'
    assert v['fair_value'].index.min() > data.prices.index.max() - pd.DateOffset(years=1)
    assert set(v['multiples']) == {'pe', 'ps', 'pfcf'}
    assert len(figs.relative_performance_figure(v['levels'], v['rs'], 'S3', 'SPY').data) >= 5
    fv_fig = figs.fair_value_figure(v['fair_value'], v['cone'], 'S3')
    assert any(t.name == 'S3' for t in fv_fig.data)
    assert len(figs.multiple_history_figure(v['multiples']['pe'], 'P/E', 'S3').data) == 2
    # empty inputs give an annotated blank, not an exception
    assert not figs.relative_performance_figure(pd.DataFrame(), pd.Series(dtype=float),
                                                'X', 'SPY').data
    assert not figs.fair_value_figure(pd.DataFrame({'price': []}), None, 'X').data
    assert not figs.multiple_history_figure(pd.DataFrame({'stock': []}), 'P/E', 'X').data


def test_peer_rows(data, table):
    rows, note = mva.peer_rows(table, data, 'S2')
    assert rows[0]['symbol'] == 'S2' and len(rows) == 6
    assert "industry 'pharma'" in note and 'leave the stock out' in note
    assert mva.peer_rows(table, data, 'ZZ') == ([], 'ZZ is not in this watchlist.')


def test_stats_view_data(data):
    divs = pd.DataFrame({'symbol': ['S1'], 'ttm_yield': [0.04], 'cagr_5y': [0.05],
                         'frequency': ['quarterly']})
    v = mva.stats_view_data(data, divs)
    assert len(v['rows']) == 6 and v['rows'][0]['name'].startswith('Name ')
    json.dumps(v['rows'])
    labels = [k for k, _ in v['headline']]
    assert labels[0] == 'Stocks' and 'Above 200d avg' in labels
    s1 = next(r for r in v['rows'] if r['symbol'] == 'S1')
    assert s1['ttm_yield'] == 0.04 and s1['high_52w'] is not None
    fields = {c['field'] for c in mva.stats_column_defs() if 'field' in c}
    assert fields <= set(v['table'].columns)


def test_view_registered_and_layout_builds_without_db():
    from dashboards.registry import get_registered_views
    assert get_registered_views()['market_vs_asset'] is mva.MarketVsAssetView
    layout = mva.MarketVsAssetView().layout()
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
    assert {'market_vs_asset--grid', 'market_vs_asset--benchmark', 'market_vs_asset--ticker',
            'market_vs_asset--performance-chart', 'market_vs_asset--fair-value-chart',
            'market_vs_asset--multiple-chart', 'market_vs_asset--peers-grid',
            'market_vs_asset--stats-grid', 'market_vs_asset--stats-headline',
            'market_vs_asset--score-grid', 'market_vs_asset--score-chart',
            'market_vs_asset--weight-value', 'market_vs_asset--score-backtest-run'} <= ids


def test_app_builds_with_the_view():
    from dashboards.app import create_app
    app = create_app()
    assert any('market_vs_asset--grid' in k for k in app.callback_map)
    assert any('market_vs_asset--score-grid' in k for k in app.callback_map)


# ---------------------------------------------------------------- score tab
def test_score_lists_and_weights():
    assert mva.score_lists('core', True) == ['core', 'holdings']
    assert mva.score_lists('core', False) == ['core']
    assert mva.score_lists('holdings', True) == ['holdings']
    assert mva.score_weights(1, 1, 1) == {'value': 1.0, 'momentum': 1.0, 'growth': 1.0}
    assert mva.score_weights(2, None, '') == {'value': 2.0, 'momentum': 0.0, 'growth': 0.0}
    with pytest.raises(ValueError):
        mva.score_weights(0, 0, 0)
    with pytest.raises(ValueError):
        mva.score_weights(-1, 1, 1)


def test_score_view_data_rows_headline_and_figure(data):
    data.members['lists'] = ['core'] * 5 + ['core, holdings']
    v = mva.score_view_data(data)
    json.dumps(v['rows'])                              # JSON-safe for AG Grid
    fields = {c['field'] for c in mva.score_column_defs() if 'field' in c}
    assert fields <= set(v['table'].columns) | {'held'}
    assert v['table']['score'].notna().all()
    head = dict(v['headline'])
    assert head['Scored'] == '6 of 6'
    assert head['Holdings ranked'].startswith('S6 #')
    assert head['Weights'] == 'Value 33% / Momentum 33% / Growth 33%'
    assert 'Unscored (0): none' in v['status']
    fig = figs.score_contribution_figure(v['table'], top=4)
    assert [tr.name for tr in fig.data] == ['Value', 'Momentum', 'Growth']
    assert len(fig.data[0].y) == 4
    assert any(label.endswith('●') for label in fig.data[0].y) == \
        bool(v['table'].head(4)['held'].any())
    # the bars add up to each stock's score
    top = v['table'].head(4)
    totals = sum(np.array(tr.x) for tr in fig.data)[::-1]
    np.testing.assert_allclose(totals, top['score'])


def test_score_view_tilted_weights_and_empty_figure(data):
    v = mva.score_view_data(data, {'value': 1, 'momentum': 0, 'growth': 0})
    t = v['table']
    np.testing.assert_allclose(t['value_points'], t['score'])
    assert dict(v['headline'])['Holdings ranked'] == '—'
    empty = figs.score_contribution_figure(t.assign(score=np.nan))
    assert empty.layout.annotations                       # the "no stocks" message


def test_backtest_rows_format():
    res = pd.DataFrame([{'signal': 'momentum_score', 'horizon_bars': 63, 'dates': 75,
                         'mean_ic': 0.0571, 'ic_t_stat': 2.574, 'ic_positive_share': 0.613,
                         'mean_spread': 0.051},
                        {'signal': 'score', 'horizon_bars': 21, 'dates': 0,
                         'mean_ic': np.nan, 'ic_t_stat': np.nan,
                         'ic_positive_share': np.nan, 'mean_spread': np.nan}])
    rows = mva.backtest_rows(res)
    assert rows[0] == {'Signal': 'momentum', 'Horizon': '63 bars', 'Dates': '75',
                       'Mean IC': '0.057', 'IC t-stat': '2.57', 'IC > 0': '61%',
                       'Top − bottom': '+5.1%'}
    assert rows[1]['Mean IC'] == '—' and rows[1]['Top − bottom'] == '—'
