"""Every dashboard table must use forms dash-ag-grid 35 understands.

It ignores the wrong ones silently: a ``function(params) {…}`` formatter shows the
raw number, an ``ag-theme-…`` class leaves a white table, and a renderer passed
as code shows nothing.
"""

import re
import shutil
import subprocess
from pathlib import Path

import dash_ag_grid as dag
import pytest

import dashboards
import dashboards.views  # noqa: F401  (registers the views)
from dashboards import grids as g
from dashboards.registry import get_registered_views
from dashboards.views import portfolio

RENDERERS = Path(dashboards.__file__).parent / 'assets' / 'dashAgGridComponentFunctions.js'


@pytest.fixture(autouse=True)
def no_db(monkeypatch):
    def refuse(**kw):
        raise ConnectionError('no database in tests')
    monkeypatch.setattr('psycopg2.connect', refuse)


def all_grids():
    return [(key, c) for key, cls in get_registered_views().items()
            for c in cls().layout()._traverse() if isinstance(c, dag.AgGrid)]


def test_every_grid_is_themed():
    found = all_grids()
    assert {k for k, _ in found} >= {'watchlist_overview', 'dividend_returns', 'market_vs_asset',
                                     'portfolio', 'sector_moves', 'clusters'}
    for key, grid in found:
        assert grid.dashGridOptions['theme'] == g.THEME, (key, grid.id)
        assert 'ag-theme' not in (getattr(grid, 'className', None) or ''), (key, grid.id)


def test_row_selection_uses_the_current_form():
    """The old 'single' string is deprecated. Every grid whose selection is read has one."""
    chosen = {str(grid.id): grid.dashGridOptions['rowSelection'] for _, grid in all_grids()
              if 'rowSelection' in grid.dashGridOptions}
    assert len(chosen) >= 7
    assert all(v == g.SELECT_ROW for v in chosen.values()), chosen


def test_true_false_columns_show_words():
    """With type detection on, AG Grid draws a checkbox and skips the formatter."""
    from dashboards.views import market_vs_asset as mva
    flags = [c for c in mva.stats_column_defs() + portfolio.dividend_column_defs()
             if c['field'] in ('above_200d', 'closed')]
    assert [c['cellDataType'] for c in flags] == [False, False]


def test_score_table_keeps_the_ranked_order():
    # AG Grid sorts blanks first, which put the unscored stocks above #1.
    from dashboards.views import market_vs_asset as mva
    assert not [c for c in mva.score_column_defs() if 'sort' in c]


def test_formatters_are_expressions_and_renderers_exist():
    defined = set(re.findall(r'^dagcomponentfuncs\.(\w+) = function', RENDERERS.read_text(), re.M))
    # The base-currency columns arrive by callback, so they aren't in the layout.
    columns = [c for _, grid in all_grids() for c in grid.columnDefs]
    columns += portfolio.holdings_column_defs('GBP') + portfolio.closed_column_defs('GBP')
    for c in columns:
        formatter = c.get('valueFormatter', {'function': ''})['function']
        assert not re.search(r'\bfunction\b|=>|\breturn\b|;', formatter), c
        assert c.get('cellRenderer') in defined | {None}, c


@pytest.mark.skipif(not shutil.which('node'), reason='needs node')
def test_expressions_are_valid_javascript():
    names = [v for k, v in vars(g).items() if k.isupper() and isinstance(v, str)
             and 'params' in v] + [portfolio.dividend_column_defs()[-1]['valueFormatter']['function']]
    assert len(names) > 15
    code = ''.join(f'new Function("params", "d3", {("return " + n)!r});' for n in names)
    subprocess.run(['node', '-e', code], check=True, capture_output=True)
