"""Sector moves view: row shaping, headline, figures and layout.

DB-free: the synthetic data from ``test_sector_moves``. The view module must
import and build its layout without touching Postgres.
"""
import json

import pandas as pd
import pytest

from dashboards.figures import sector_moves as figs
from dashboards.views import sector_moves as view
from test_sector_moves import AS_OF, data  # noqa: F401  (fixture)


def test_sector_lists():
    assert view.sector_lists('core', True) == ['core', 'holdings']
    assert view.sector_lists('core', False) == ['core']
    assert view.sector_lists('holdings', True) == ['holdings']


def test_view_data_rows_are_json_safe(data):  # noqa: F811
    v = view.sector_view_data(data, '1m', 'equal')
    json.dumps(v['rows'])
    assert {r['sector'] for r in v['rows']} == set(v['table']['sector'])
    assert all(isinstance(r['small'], bool) for r in v['rows'])
    assert 'add up' in v['status']
    assert list(v['matrix'].columns) == ['1d', '1w', '1m', '3m', 'ytd', '1y']


def test_headline(data):  # noqa: F811
    v = view.sector_view_data(data, '1m', 'equal')
    items = dict(v['headline'])
    assert items['Universe 1m'] == f"{v['table'].attrs['universe_return'] * 100:+.2f}%"
    assert items['SPY 1m'] != '—'                        # SPY is in the fixture
    assert items['Top sector'].startswith('Energy')       # E1 grows fastest
    assert items['As of'] == f'{AS_OF:%Y-%m-%d}'
    med = dict(view.sector_view_data(data, '1m', 'median')['headline'])
    assert med['Top sector'].endswith('%')                # a return, not points
    assert 'contributions' in view.sector_view_data(data, '1m', 'median')['status']


def test_member_rows_filter(data):  # noqa: F811
    v = view.sector_view_data(data, '1w', 'equal')
    tech = view.member_rows(v['moves'], 'technology')
    assert {r['symbol'] for r in tech} == {'T1', 'T2', 'T3'}
    assert len(view.member_rows(v['moves'], None)) == len(v['moves'])
    json.dumps(tech)


def test_line_levels(data):  # noqa: F811
    ours = view.line_levels(data, 'ours', 'equal', 1)
    assert 'universe' in ours.columns
    assert ours.index.min() >= AS_OF - pd.DateOffset(years=1)
    etfs = view.line_levels(data, 'etfs', 'equal', 1)
    assert set(etfs.columns) == {'technology', 'market'}


def test_figures(data):  # noqa: F811
    v = view.sector_view_data(data, '3m', 'equal')
    hm = figs.period_heatmap_figure(v['matrix'])
    assert hm.data[0].y[-1] == 'Universe'                 # universe row last
    cf = figs.contribution_figure(v['table'], '3m', 'equal')
    assert 'universe' in cf.layout.title.text
    assert any(lbl.endswith('*') for lbl in cf.data[0].y)  # energy / untagged are small
    med = view.sector_view_data(data, '3m', 'median')
    assert 'Median' in figs.contribution_figure(med['table'], '3m', 'median').layout.title.text
    lines = figs.sector_lines_figure(view.line_levels(data, 'ours', 'equal', 1), 'ours',
                                     highlight='technology')
    assert len(lines.data) == 5
    empty = figs.sector_lines_figure(pd.DataFrame(), 'etfs')
    assert 'benchmarks' in empty.layout.annotations[0].text


def test_sector_label():
    assert figs.sector_label('consumer_staples') == 'Consumer staples'
    assert figs.sector_label('market') == 'Market (SPY)'


def test_layout_builds_without_db():
    from dashboards.registry import get_registered_views
    v = get_registered_views()['sector_moves']()
    assert v.label == 'Sector Moves'
    layout = v.layout()
    assert 'sector_moves--grid' in str(layout)
