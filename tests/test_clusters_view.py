"""Clusters view and ``clustering.report``: tables, figures and layout. DB-free,
over the synthetic universe in ``feature_sources``."""
import json

import pytest
from dash import Dash

from dashboards.figures import clusters as figs
from dashboards.views import clusters as view
from feature_sources import long_source
from price_models import clustering as cl


@pytest.fixture(scope='module')
def source():
    s = long_source()
    s.comparison.members['lists'] = ['core, holdings'] + ['core'] * 6
    return s


@pytest.fixture(scope='module', params=['moves', 'behaviour'])
def report(source, request):
    # LONE has no history problem in either mode; behaviour needs a day all have features
    s = source if request.param == 'moves' else source.cut('2023-03-17')
    return cl.report(s, request.param, k=2)


def test_report_tables_agree_with_the_labels(report):
    labels = report['labels']
    assert report['k'] == 2 and report['clusters']['stocks'].sum() == len(labels)
    assert set(report['members']['symbol']) == set(labels.index) == set(report['corr'].columns)
    assert set(report['map'].index) == set(labels.index)
    m = report['members'].set_index('symbol')
    assert (m['cluster'] == labels.reindex(m.index)).all()
    assert m['cluster'].is_monotonic_increasing                     # heatmap order
    assert report['clusters']['held'].sum() == 1 and m.loc['P1', 'held']
    assert 0 < report['map'].attrs['explained'] <= 1 + 1e-9
    assert (report['silhouette'] is None) == (report['mode'] == 'moves')


def test_fit_is_the_mean_correlation_with_the_rest_of_the_cluster(report):
    m = report['members'].set_index('symbol')
    c = m['cluster'].value_counts().idxmax()
    names = m.index[m['cluster'] == c]
    s = names[0]
    assert m.loc[s, 'fit'] == pytest.approx(report['corr'].loc[s, names[1:]].mean())


def test_unknown_mode(source):
    with pytest.raises(ValueError, match='mode'):
        cl.report(source, 'colour')


def test_rows_are_json_safe_and_filter(report):
    json.dumps(view.cluster_rows(report))
    everyone = view.member_rows(report, None)
    json.dumps(everyone)
    assert len(everyone) == len(report['labels'])
    assert 'P1 ●' in {r['ticker'] for r in everyone}
    assert {r['cluster'] for r in view.member_rows(report, 2)} == {2}


def test_headline_and_status(report):
    items = dict(view.headline_items(report))
    assert items['Clusters'] == '2' and items['Same cluster'][0] in '+-'
    assert ('Separation' in items) == (report['mode'] == 'behaviour')
    assert 'NEW' in view.status_text(report)


def test_selection_is_dropped_when_the_grouping_shrinks():
    assert view.selected_cluster([]) is None and view.selected_cluster(None) is None
    assert view.selected_cluster([{'cluster': 7}], 8) == 7
    assert view.selected_cluster([{'cluster': 7}], 3) is None
    assert view.parse_k('auto') is None and view.parse_k(6) == 6


def test_figures(report):
    n = len(report['labels'])
    heat = figs.correlation_figure(report['corr'], report['labels'], 1)
    assert len(heat.data[0].z) == n
    assert [s.type for s in heat.layout.shapes].count('rect') == 1  # the selected cluster
    assert '<b>1</b>' in heat.layout.xaxis.ticktext
    plain = figs.map_figure(report['map'], report['members'])
    assert sum(len(t.x) for t in plain.data) == n and len(plain.layout.annotations) == 2
    picked = figs.map_figure(report['map'], report['members'], 1)
    assert sum(len(t.x) for t in picked.data) == n
    assert any('cluster 1' in t.name.lower() for t in picked.data)


def test_map_names_do_not_overlap():
    import pandas as pd
    xy = pd.DataFrame({'x': [0, .01, 1, 1], 'y': [0, .01, 0, 1.0]}, index=list('abcd'))
    assert figs.uncrowded(xy) == {'a', 'c', 'd'}              # b sits on a, which came first
    assert figs.uncrowded(xy.loc[list('bacd')]) == {'b', 'c', 'd'}


def test_layout_and_callbacks_need_no_database(monkeypatch):
    v = view.ClustersView()
    app = Dash(__name__, suppress_callback_exceptions=True)
    app.layout = v.layout()
    v.register_callbacks(app)
    assert len(app.callback_map) == 2
