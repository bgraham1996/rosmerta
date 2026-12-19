"""Sector moves: which sectors moved, by how much, and how much of the move each explains.

One page under a controls row (watchlist + "include holdings", period,
weighting):

- a headline strip: the universe's move, SPY over the same window, the biggest
  and smallest contributors, and breadth;
- a sector × period heatmap and a contribution bar chart for the chosen period;
- the sector table (return, weight, contribution, breadth, best / worst member,
  the SPDR ETF and our gap to it); clicking a row drills into that sector;
- rebased daily lines, our sectors or the SPDR ETFs, over 1 / 3 / 5 years;
- the drill-down: the selected sector's members with their return, weight and
  contribution.

All maths lives in ``price_models/sector_moves``; this module shapes rows and
lays them out. Nothing touches the DB at import time, so the dashboard still
starts when Postgres is down.
"""
from __future__ import annotations

import math
from typing import Optional

import dash_ag_grid as dag
from dash import Dash, Input, Output, dcc, html

from dashboards.base import View
from dashboards.registry import register_view
from dashboards.theme import ACCENT, NEGATIVE, TEXT_DIM, TEXT_MUTED, WARN
from dashboards.views.dividend_returns import (
    _CHECK_LABEL,
    _HEADLINE_ROW,
    _PCT1,
    _TEXT,
    _clean,
    _connect,
    _num_col,
    _stat,
    _style_if,
    _watchlist_names,
)

DEFAULT_WATCHLIST = 'core'
HOLDINGS_LIST = 'holdings'
DEFAULT_PERIOD = '1m'
DEFAULT_METHOD = 'equal'
METHOD_LABELS = {'equal': 'Equal weight', 'cap': 'Cap weight', 'median': 'Median (no contributions)'}
LINE_WINDOWS = {'1y': 1, '3y': 3, '5y': 5}
DEFAULT_LINE_WINDOW = '1y'
LINE_KINDS = {'ours': 'Our sectors', 'etfs': 'SPDR sector ETFs'}

_PP2 = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    const v = params.value * 100;
    return (v >= 0 ? '+' : '') + v.toFixed(2) + ' pp';
}
"""
_SIGNED1 = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    const v = params.value * 100;
    return (v >= 0 ? '+' : '') + v.toFixed(1) + '%';
}
"""


# ── Pure helpers (unit-tested) ──────────────────────────────────────────
def sector_lists(list_name: str, include_holdings: bool) -> list[str]:
    """Watchlists the page covers together (the watchlist, plus holdings)."""
    lists = [list_name]
    if include_holdings and list_name != HOLDINGS_LIST:
        lists.append(HOLDINGS_LIST)
    return lists


def _pct(v, digits=1, signed=True) -> str:
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return '—'
    return f'{v * 100:{"+" if signed else ""}.{digits}f}%'


def _rows(df) -> list[dict]:
    return [{k: _clean(v) for k, v in rec.items()} for rec in df.to_dict('records')]


def _spy_return(data, period: str, as_of) -> float:
    from price_models import market_comparison as mc
    from price_models import sector_moves as sm
    prices = data.benchmark_prices
    if 'SPY' not in prices.columns:
        return float('nan')
    r = mc.daily_returns(prices[['SPY']])['SPY'].loc[:as_of]
    return mc.window_return(r, sm.period_start(period, as_of, data.prices.index), as_of)


def headline_items(table, moves, spy_return: float, method: str) -> list[tuple[str, str]]:
    """The strip above the charts."""
    import pandas as pd
    period = table.attrs.get('period', '')
    items = [(f'Universe {period}', _pct(table.attrs.get('universe_return'), 2)),
             (f'SPY {period}', _pct(spy_return, 2))]
    have = moves.dropna(subset=['return'])
    if not have.empty:
        items.append(('Breadth', f'{(have["return"] > 0).mean() * 100:.0f}% up '
                                 f'({len(have)} stocks)'))
    key = 'return' if method == 'median' else 'contribution'
    ranked = table.dropna(subset=[key])
    if not ranked.empty:
        from dashboards.figures.sector_moves import sector_label
        top, bottom = ranked.iloc[0], ranked.iloc[-1]
        unit = (lambda v: _pct(v, 1)) if method == 'median' else (
            lambda v: f'{v * 100:+.2f} pp')
        items.append(('Top sector', f'{sector_label(top["sector"])} {unit(top[key])}'))
        items.append(('Bottom sector', f'{sector_label(bottom["sector"])} {unit(bottom[key])}'))
    as_of = table.attrs.get('as_of')
    if as_of is not None and not pd.isna(as_of):
        items.append(('As of', f'{pd.Timestamp(as_of):%Y-%m-%d}'))
    return items


def sector_view_data(data, period: str = DEFAULT_PERIOD, method: str = DEFAULT_METHOD) -> dict:
    """Everything the page shows for one (period, method), except the lines."""
    from price_models import sector_moves as sm
    table = sm.sector_table(data, period, method)
    moves = sm.member_moves(data, period, method, table.attrs['as_of'])
    matrix = sm.sector_period_matrix(data, method, table.attrs['as_of'])
    spy = _spy_return(data, period, table.attrs['as_of'])
    rows = _rows(table.assign(small=table['small'].astype(bool)))
    status = (f'{len(moves)} stocks in {len(table)} sectors, {period} to '
              f'{table.attrs["as_of"]:%Y-%m-%d} (from the close of {table.attrs["start"]:%Y-%m-%d}). '
              + ('Medians don\'t add up, so there are no contributions.' if method == 'median'
                 else 'Weights are fixed at the period start, so contributions add up to the '
                      'universe move.')
              + ' Click a sector for its members.')
    return {'table': table, 'moves': moves, 'matrix': matrix, 'rows': rows,
            'headline': headline_items(table, moves, spy, method), 'status': status}


def member_rows(moves, sector: Optional[str]) -> list[dict]:
    """Drill-down rows for one sector (all members when ``sector`` is None)."""
    df = moves if sector is None else moves[moves['sector'] == sector]
    return _rows(df)


def line_levels(data, kind: str = 'ours', method: str = DEFAULT_METHOD, years: int = 1):
    """Rebased daily lines over the last ``years``."""
    import pandas as pd
    from price_models import sector_moves as sm
    end = data.prices.index.max()
    start = end - pd.DateOffset(years=years)
    return sm.sector_index_lines(data, method,
                                 start=start, end=end, etfs=(kind == 'etfs'))


def column_defs() -> list[dict]:
    negative = _style_if('params.value !== null && params.value < 0', NEGATIVE)
    return [
        {'field': 'sector', 'headerName': 'Sector', 'pinned': 'left', 'width': 190,
         'filter': True},
        {'field': 'members', 'headerName': 'Members', 'width': 100, 'type': 'numericColumn',
         'cellStyle': _style_if('params.data.small', WARN),
         'headerTooltip': 'Amber: fewer than 3 members, so read its figures with care'},
        {'field': 'n_weighted', 'headerName': 'Weighted', 'width': 100,
         'type': 'numericColumn',
         'headerTooltip': 'Members carrying a weight (cap weight: those with a known '
                          'market cap; foreign filers have none)'},
        _num_col('return', 'Return', _SIGNED1, width=105, cellStyle=negative),
        _num_col('weight', 'Weight', _PCT1, width=100),
        _num_col('contribution', 'Contribution', _PP2, width=125, cellStyle=negative,
                 sort='desc',
                 headerTooltip='Weight × return: percentage points of the universe move'),
        _num_col('breadth', 'Up', _PCT1.replace('toFixed(1)', 'toFixed(0)'), width=85,
                 headerTooltip='Share of members that went up'),
        {'field': 'best', 'headerName': 'Best', 'width': 90,
         'valueFormatter': {'function': _TEXT}},
        _num_col('best_return', 'Best ret', _SIGNED1, width=100, cellStyle=negative),
        {'field': 'worst', 'headerName': 'Worst', 'width': 90,
         'valueFormatter': {'function': _TEXT}},
        _num_col('worst_return', 'Worst ret', _SIGNED1, width=105, cellStyle=negative),
        {'field': 'etf', 'headerName': 'ETF', 'width': 80, 'valueFormatter': {'function': _TEXT}},
        _num_col('etf_return', 'ETF ret', _SIGNED1, width=100, cellStyle=negative),
        _num_col('vs_etf', 'Ours − ETF', _SIGNED1, width=115, cellStyle=negative,
                 headerTooltip='Our sector return minus its SPDR ETF over the same window'),
    ]


def member_column_defs() -> list[dict]:
    negative = _style_if('params.value !== null && params.value < 0', NEGATIVE)
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 95,
         'filter': True},
        {'field': 'name', 'headerName': 'Name', 'width': 200, 'filter': True,
         'tooltipField': 'name', 'valueFormatter': {'function': _TEXT}},
        {'field': 'sector', 'headerName': 'Sector', 'width': 170, 'filter': True},
        _num_col('return', 'Return', _SIGNED1, width=105, cellStyle=negative, sort='desc'),
        _num_col('weight', 'Weight', _PCT1.replace('toFixed(1)', 'toFixed(2)'), width=100),
        _num_col('contribution', 'Contribution', _PP2, width=125, cellStyle=negative),
    ]


# ── DB access (only inside callbacks) ───────────────────────────────────
#: (lists, period, method) -> (data object, view dict); reused while the data cache holds.
_VIEWS: dict = {}


def _load(lists: list[str]):
    from price_models import valuation_score as vs
    conn = _connect()
    try:
        return vs.load_universe(conn, lists)
    finally:
        conn.close()


def _load_view(lists: list[str], period: str, method: str):
    data = _load(lists)
    key = (tuple(lists), period, method)
    cached = _VIEWS.get(key)
    if cached is not None and cached[0] is data:
        return data, cached[1]
    view = sector_view_data(data, period, method)
    _VIEWS[key] = (data, view)
    return data, view


@register_view('sector_moves')
class SectorMovesView(View):
    label = 'Sector Moves'

    def layout(self) -> html.Div:
        def radio(name, options, value):
            return dcc.RadioItems(id=self.cid(name), options=options, value=value, inline=True,
                                  labelStyle=_CHECK_LABEL, inputStyle={'marginRight': '0.35rem'})

        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={'displayModeBar': False}),
                                        type='default', color=ACCENT),
                            className='panel', style={'marginBottom': '1rem'})

        def grid(name, cols, height):
            return dag.AgGrid(
                id=self.cid(name), columnDefs=cols, rowData=[],
                getRowId='params.data.sector' if name == 'grid' else 'params.data.symbol',
                defaultColDef={'resizable': True, 'sortable': True},
                dashGridOptions={'rowHeight': 34, 'headerHeight': 36, 'animateRows': False,
                                 'rowSelection': 'single', 'tooltipShowDelay': 300,
                                 'suppressCellFocus': True},
                style={'height': height, 'width': '100%'}, className='ag-theme-alpine-dark')

        from dashboards.figures.sector_moves import PERIOD_LABELS
        return html.Div([
            dcc.Store(id=self.cid('init'), data=True),
            dcc.Store(id=self.cid('selected-sector')),
            html.Div([
                html.Div([
                    html.Label('Watchlist'),
                    dcc.Dropdown(id=self.cid('watchlist'), options=[], value=None,
                                 clearable=False, style={'width': '200px'}),
                ], className='control-group'),
                html.Div([
                    html.Label('Universe'),
                    dcc.Checklist(id=self.cid('holdings'),
                                  options=[{'label': 'Include holdings', 'value': 'on'}],
                                  value=['on'], labelStyle=_CHECK_LABEL,
                                  inputStyle={'marginRight': '0.35rem'}),
                ], className='control-group'),
                html.Div([
                    html.Label('Period'),
                    radio('period', [{'label': v, 'value': k} for k, v in PERIOD_LABELS.items()],
                          DEFAULT_PERIOD),
                ], className='control-group'),
                html.Div([
                    html.Label('Weighting'),
                    radio('method', [{'label': v, 'value': k} for k, v in METHOD_LABELS.items()],
                          DEFAULT_METHOD),
                ], className='control-group'),
            ], className='controls-row', style={'flexWrap': 'wrap'}),
            html.Div(id=self.cid('status'),
                     style={'marginBottom': '0.75rem', 'color': TEXT_MUTED}),
            html.Div(id=self.cid('headline'), style=_HEADLINE_ROW),
            html.Div([
                html.Div(graph('heatmap'), style={'flex': '1 1 520px', 'minWidth': 0}),
                html.Div(graph('contribution'), style={'flex': '1 1 420px', 'minWidth': 0}),
            ], style={'display': 'flex', 'gap': '1rem', 'flexWrap': 'wrap'}),
            html.Div(dcc.Loading(grid('grid', column_defs(), '420px'), type='default',
                                 color=ACCENT),
                     className='panel', style={'marginBottom': '1rem'}),
            html.Div([
                html.Div([html.Label('Lines'),
                          radio('line-kind', [{'label': v, 'value': k}
                                              for k, v in LINE_KINDS.items()], 'ours')],
                         className='control-group'),
                html.Div([html.Label('Window'),
                          radio('line-window', [{'label': k, 'value': k} for k in LINE_WINDOWS],
                                DEFAULT_LINE_WINDOW)],
                         className='control-group'),
            ], className='controls-row'),
            graph('lines'),
            html.Div(id=self.cid('members-title'),
                     style={'margin': '0.5rem 0', 'color': TEXT_MUTED}),
            html.Div(grid('members', member_column_defs(), '420px'), className='panel'),
            html.Div('Sector = the stock\'s `sector` tag (alphabetically first if several); '
                     'untagged stocks are listed as untagged. ETFs come from the benchmarks '
                     'watchlist.',
                     style={'marginTop': '0.75rem', 'color': TEXT_DIM, 'fontSize': '12px'}),
        ])

    def register_callbacks(self, app: Dash) -> None:
        @app.callback(
            Output(self.cid('watchlist'), 'options'),
            Output(self.cid('watchlist'), 'value'),
            Input(self.cid('init'), 'data'),
        )
        def _init(_):
            try:
                conn = _connect()
                try:
                    names = _watchlist_names(conn)
                finally:
                    conn.close()
            except Exception:
                return [], None
            names = [n for n in names if n not in ('benchmarks', 'fx')]
            value = DEFAULT_WATCHLIST if DEFAULT_WATCHLIST in names else (names[0] if names else None)
            return [{'label': n, 'value': n} for n in names], value

        @app.callback(
            Output(self.cid('grid'), 'rowData'),
            Output(self.cid('headline'), 'children'),
            Output(self.cid('heatmap'), 'figure'),
            Output(self.cid('contribution'), 'figure'),
            Output(self.cid('status'), 'children'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('holdings'), 'value'),
            Input(self.cid('period'), 'value'),
            Input(self.cid('method'), 'value'),
        )
        def _load_page(list_name, holdings, period, method):
            from dashboards.figures import sector_moves as figs
            blank = figs.empty_figure()
            if not list_name:
                return [], [], blank, blank, 'No watchlist (is the database reachable?).'
            lists = sector_lists(list_name, bool(holdings))
            try:
                _, view = _load_view(lists, period, method)
            except Exception as exc:
                return [], [], blank, blank, f'Error loading {" + ".join(lists)}: {exc}'
            return (view['rows'], [_stat(k, v) for k, v in view['headline']],
                    figs.period_heatmap_figure(view['matrix']),
                    figs.contribution_figure(view['table'], period, method),
                    f'{" + ".join(lists)}: {view["status"]}')

        @app.callback(
            Output(self.cid('selected-sector'), 'data'),
            Input(self.cid('grid'), 'selectedRows'),
            prevent_initial_call=True,
        )
        def _select(rows):
            return rows[0]['sector'] if rows else None

        @app.callback(
            Output(self.cid('members'), 'rowData'),
            Output(self.cid('members-title'), 'children'),
            Input(self.cid('selected-sector'), 'data'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('holdings'), 'value'),
            Input(self.cid('period'), 'value'),
            Input(self.cid('method'), 'value'),
        )
        def _members(sector, list_name, holdings, period, method):
            from dashboards.figures.sector_moves import sector_label
            if not list_name:
                return [], ''
            try:
                _, view = _load_view(sector_lists(list_name, bool(holdings)), period, method)
            except Exception as exc:
                return [], f'Error: {exc}'
            title = (f'Members: {sector_label(sector)}' if sector
                     else 'Members: every sector (click a sector above to filter)')
            return member_rows(view['moves'], sector), title

        @app.callback(
            Output(self.cid('lines'), 'figure'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('holdings'), 'value'),
            Input(self.cid('method'), 'value'),
            Input(self.cid('line-kind'), 'value'),
            Input(self.cid('line-window'), 'value'),
            Input(self.cid('selected-sector'), 'data'),
        )
        def _lines(list_name, holdings, method, kind, window, sector):
            from dashboards.figures import sector_moves as figs
            if not list_name:
                return figs.empty_figure()
            try:
                data = _load(sector_lists(list_name, bool(holdings)))
                levels = line_levels(data, kind, method, LINE_WINDOWS.get(window, 1))
            except Exception as exc:
                return figs.empty_figure(f'Error: {exc}')
            return figs.sector_lines_figure(levels, kind, highlight=sector)
