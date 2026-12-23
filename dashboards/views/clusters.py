"""Clusters: which stocks move together, and which are in a similar state now.

Over ``price_models/clustering.report`` for core + holdings, one page:

- controls: grouping (move together / behave alike) and the number of clusters;
- a headline strip: how much better than sectors the groups are at saying which
  stocks move together;
- the correlation heatmap in cluster order, and a two-dimensional map;
- the cluster table; clicking a row selects that cluster everywhere;
- the members of the selected cluster (or all), with how well each one fits.

Nothing touches the DB at import time.
"""
from __future__ import annotations

import time

import dash_ag_grid as dag
from dash import Dash, Input, Output, dcc, html

from dashboards.base import View
from dashboards.registry import register_view
from dashboards.theme import (
    ACCENT,
    BORDER,
    SURFACE,
    SURFACE_ALT,
    TEXT,
    TEXT_DIM,
    TEXT_MUTED,
    WARN,
)
from dashboards.views.dividend_returns import (
    _CHECK_LABEL,
    _HEADLINE_ROW,
    _clean,
    _connect,
    _num_col,
    _stat,
    _style_if,
)
from price_models.clustering import MODES

#: 'Auto' is 8 for `moves` (a choice) and the best silhouette for `behaviour`.
K_OPTIONS = ['auto', 4, 6, 8, 10, 12]
CACHE_SECONDS = 15 * 60

# dash-ag-grid takes an expression here; a `function(params) {…}` body is ignored.
_CORR = "params.value == null ? '—' : d3.format('+.2f')(params.value)"
#: AG Grid 33+ themes are objects: the old `ag-theme-…-dark` class does nothing.
_GRID_THEME = {'function': f"themeAlpine.withParams({{backgroundColor: '{SURFACE}', "
                           f"foregroundColor: '{TEXT}', headerBackgroundColor: '{SURFACE_ALT}', "
                           f"borderColor: '{BORDER}', selectedRowBackgroundColor: '{BORDER}', "
                           f"browserColorScheme: 'dark'}})"}


# ── Pure helpers (unit-tested) ──────────────────────────────────────────
def parse_k(value) -> int | None:
    return None if value in (None, 'auto') else int(value)


def headline_items(r: dict) -> list[tuple[str, str]]:
    from price_models.clustering import strength
    co = r['comovement']
    items = [('Same cluster', f"{co['same_cluster']:+.2f}"),
             ('Same sector', f"{co['same_sector']:+.2f}"),
             ('Different clusters', f"{co['different_cluster']:+.2f}"),
             ('Clusters', str(r['k']))]
    if r['silhouette'] is not None:
        items.append(('Separation', f"{r['silhouette']:.2f} "
                                    f"({strength(r['silhouette']).split(':')[0]})"))
    return items + [('As of', f"{r['as_of']:%Y-%m-%d}")]


def status_text(r: dict) -> str:
    text = (f"{len(r['labels'])} stocks. The first three figures are average correlations of "
            f"weekly returns beyond the market's, over {r['weeks']} weeks. ")
    text += ('Several holdings in one cluster are partly the same bet.' if r['mode'] == 'moves'
             else 'A snapshot: these groups change within weeks, so use Move together for '
                  'diversification.')
    if r['dropped']:
        text += f" Left out (too little history): {', '.join(r['dropped'])}."
    return text


def _rows(df) -> list[dict]:
    return [{k: _clean(v) for k, v in rec.items()} for rec in df.to_dict('records')]


def cluster_rows(r: dict) -> list[dict]:
    """The table's rows; ``key`` is its row id, which AG Grid needs as text."""
    return _rows(r['clusters'].assign(key=r['clusters']['cluster'].astype(str)))


def member_rows(r: dict, cluster: int | None) -> list[dict]:
    df = r['members']
    if cluster is not None:
        df = df[df['cluster'] == cluster]
    df = df.assign(sector=df['sector'].fillna('untagged').str.replace('_', ' '))
    return _rows(df.assign(ticker=df['symbol'] + df['held'].map({True: ' ●', False: ''})))


def selected_cluster(rows, k: int | None = None) -> int | None:
    """The clicked cluster, dropped when the current grouping has no such number."""
    c = rows[0]['cluster'] if rows else None
    return None if c is None or (k is not None and c > k) else int(c)


def cluster_column_defs() -> list[dict]:
    return [
        {'field': 'cluster', 'headerName': '#', 'width': 65, 'pinned': 'left'},
        {'field': 'stocks', 'headerName': 'Stocks', 'width': 90, 'type': 'numericColumn'},
        {'field': 'held', 'headerName': 'Held', 'width': 80, 'type': 'numericColumn',
         'cellStyle': _style_if('params.value > 1', WARN),
         'headerTooltip': 'Your holdings in the cluster. Amber: more than one'},
        _num_col('together', 'Move together', _CORR, width=160,
                 headerTooltip="Average correlation between members, beyond the market's"),
        {'field': 'note', 'headerName': 'What they share', 'width': 330, 'tooltipField': 'note'},
        {'field': 'members', 'headerName': 'Members', 'flex': 1, 'minWidth': 300,
         'tooltipField': 'members'},
    ]


def member_column_defs() -> list[dict]:
    return [
        {'field': 'ticker', 'headerName': 'Ticker', 'width': 105, 'pinned': 'left', 'filter': True},
        {'field': 'cluster', 'headerName': 'Cluster', 'width': 100, 'type': 'numericColumn'},
        {'field': 'sector', 'headerName': 'Sector', 'width': 210, 'filter': True},
        _num_col('fit', 'Fit', _CORR, width=100, sort='desc',
                 headerTooltip='Average correlation with the rest of its cluster. '
                               'Near zero: it could as well sit elsewhere'),
    ]


# ── DB access (only inside callbacks) ───────────────────────────────────
_CACHE: dict = {}          # 'source' -> (loaded at, source); (mode, k) -> report


def _source():
    hit = _CACHE.get('source')
    if hit and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    from features import load_source
    from features.registry import DEFAULT_UNIVERSE
    conn = _connect()
    try:
        source = load_source(conn, DEFAULT_UNIVERSE)
        source.daily        # read now: the connection closes here
    finally:
        conn.close()
    _CACHE.clear()
    _CACHE['source'] = (time.monotonic(), source)
    return source


def _report(mode: str, k: int | None) -> dict:
    from price_models import clustering
    source = _source()
    if (mode, k) not in _CACHE:
        _CACHE[(mode, k)] = clustering.report(source, mode, k=k)
    return _CACHE[(mode, k)]


@register_view('clusters')
class ClustersView(View):
    label = 'Clusters'

    def layout(self) -> html.Div:
        def radio(name, options, value):
            return dcc.RadioItems(id=self.cid(name), options=options, value=value, inline=True,
                                  labelStyle=_CHECK_LABEL, inputStyle={'marginRight': '0.35rem'})

        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={'displayModeBar': False}),
                                        type='default', color=ACCENT),
                            className='panel', style={'marginBottom': '1rem'})

        def grid(name, cols, height, row_id):
            return dag.AgGrid(
                id=self.cid(name), columnDefs=cols, rowData=[], getRowId=row_id,
                defaultColDef={'resizable': True, 'sortable': True},
                dashGridOptions={'theme': _GRID_THEME, 'rowHeight': 34, 'headerHeight': 36, 'animateRows': False,
                                 'rowSelection': 'single', 'tooltipShowDelay': 300,
                                 'suppressCellFocus': True},
                style={'height': height, 'width': '100%'})

        return html.Div([
            html.Div([
                html.Div([html.Label('Group stocks that'),
                          radio('mode', [{'label': v, 'value': m} for m, v in MODES.items()],
                                'moves')], className='control-group'),
                html.Div([html.Label('Clusters'),
                          radio('k', [{'label': str(k).capitalize(), 'value': k}
                                      for k in K_OPTIONS], 'auto')], className='control-group'),
            ], className='controls-row', style={'flexWrap': 'wrap'}),
            html.Div(id=self.cid('status'),
                     style={'marginBottom': '0.75rem', 'color': TEXT_MUTED}),
            html.Div(id=self.cid('headline'), style=_HEADLINE_ROW),
            html.Div(grid('grid', cluster_column_defs(), '330px', 'params.data.key'),
                     className='panel', style={'marginBottom': '1rem'}),
            html.Div([
                html.Div(graph('heatmap'), style={'flex': '1 1 520px', 'minWidth': 0}),
                html.Div(graph('map'), style={'flex': '1 1 520px', 'minWidth': 0}),
            ], style={'display': 'flex', 'gap': '1rem', 'flexWrap': 'wrap'}),
            html.Div(id=self.cid('members-title'),
                     style={'margin': '0.5rem 0', 'color': TEXT_MUTED}),
            html.Div(grid('members', member_column_defs(), '420px', 'params.data.symbol'),
                     className='panel'),
            html.Div('● = held. Clusters are numbered by size, so a number can mean a different '
                     'group after the data or the settings change.',
                     style={'marginTop': '0.75rem', 'color': TEXT_DIM, 'fontSize': '12px'}),
        ])

    def register_callbacks(self, app: Dash) -> None:
        @app.callback(
            Output(self.cid('grid'), 'rowData'),
            Output(self.cid('grid'), 'selectedRows'),
            Output(self.cid('headline'), 'children'),
            Output(self.cid('status'), 'children'),
            Input(self.cid('mode'), 'value'),
            Input(self.cid('k'), 'value'),
        )
        def _load_page(mode, k):
            try:
                r = _report(mode, parse_k(k))
            except Exception as exc:
                return [], [], [], f'Error: {exc}'
            return cluster_rows(r), [], [_stat(a, b) for a, b in headline_items(r)], status_text(r)

        @app.callback(
            Output(self.cid('heatmap'), 'figure'),
            Output(self.cid('map'), 'figure'),
            Output(self.cid('members'), 'rowData'),
            Output(self.cid('members-title'), 'children'),
            Input(self.cid('grid'), 'selectedRows'),
            Input(self.cid('mode'), 'value'),
            Input(self.cid('k'), 'value'),
        )
        def _detail(rows, mode, k):
            from dashboards.figures import clusters as figs
            try:
                r = _report(mode, parse_k(k))
            except Exception:
                return figs.empty_figure(), figs.empty_figure(), [], ''
            c = selected_cluster(rows, r['k'])
            title = (f'Members of cluster {c}' if c is not None
                     else 'Members of every cluster (click a cluster above to pick one out)')
            return (figs.correlation_figure(r['corr'], r['labels'], c),
                    figs.map_figure(r['map'], r['members'], c), member_rows(r, c), title)
