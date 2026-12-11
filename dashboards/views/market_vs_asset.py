"""Market vs Asset: measure each stock against the market and its peers.

Tabs under one shared controls row (watchlist, benchmark):

- **Screener**: an AG Grid with one row per stock combining the relative
  metrics (excess return, relative strength, beta/alpha, capture), the
  valuation multiples vs peers, the fair-value band and the expected range /
  stretch from trend. Clicking a row opens the Stock tab on that ticker.
- **Stock**: a stat strip, the stock rebased against SPY / XLV / universe /
  peers with its relative-strength line, price with the fair-value band and
  the 3-month expected-range cone, and a chosen multiple against its peer
  median.
- **Peers**: the stock's peer group side by side (which group was used and
  why).

All maths lives in ``market_comparison``, ``fair_value`` and ``price_ranges``;
this module only shapes rows and lays them out. Nothing touches the DB at
import time, so the dashboard still starts when Postgres is down.
"""
from __future__ import annotations

from typing import Optional

import dash_ag_grid as dag
from dash import Dash, Input, Output, State, dcc, html

from dashboards.base import View
from dashboards.registry import register_view
from dashboards.theme import ACCENT, NEGATIVE, POSITIVE, TEXT_DIM, TEXT_MUTED, WARN
from dashboards.views.dividend_returns import (
    _CHECK_LABEL,
    _HEADLINE_ROW,
    _PCT1,
    _PRICE,
    _RATIO,
    _TAB_SELECTED,
    _TAB_STYLE,
    _TEXT,
    _clean,
    _connect,
    _num_col,
    _stat,
    _style_if,
    _watchlist_names,
)

DEFAULT_WATCHLIST = 'core'
DEFAULT_BENCHMARK = 'SPY'
#: Benchmark choices: value → label.
BENCHMARKS = {'SPY': 'SPY (S&P 500)', 'XLV': 'XLV (health care)',
              'universe': 'Watchlist average', 'peers': 'Peer group'}
#: Stock-tab chart windows (years back from the latest close).
WINDOWS = {'1y': 1, '3y': 3, '5y': 5}
DEFAULT_WINDOW = '3y'
#: Multiples offered on the Stock tab.
MULTIPLE_LABELS = {'pe': 'P/E', 'ps': 'P/S', 'pfcf': 'P/FCF'}

#: Screener columns pulled from each analysis table.
_REL = ['excess_3m', 'excess_1y', 'rs_percentile_1y', 'beta', 'alpha', 'up_capture',
        'down_capture']
_MULT = ['peer_level', 'peer_group', 'market_cap', 'pe', 'pe_vs_peers', 'ps', 'pfcf',
         'pe_5y_percentile']
_FV = ['price', 'fv_low', 'fv_mid', 'fv_high', 'upside', 'band_position', 'n_methods']
_RNG = ['3m_p10', '3m_p50', '3m_p90', '3m_width', 'stretch_50', 'stretch_50_percentile',
        'stretch_200_percentile', 'market_share_3m', 'calibration_3m']


# ── Pure helpers (unit-tested) ──────────────────────────────────────────
def screener_table(data, benchmark: str = DEFAULT_BENCHMARK, n_sims: int = 1000):
    """One row per stock: relative metrics vs ``benchmark``, multiples, fair
    value and ranges, joined on symbol (pure; no DB)."""
    import pandas as pd

    import fair_value as fv
    import market_comparison as mc
    import price_ranges as pr

    rel = mc.relative_metrics(data, benchmark=benchmark)[['symbol'] + _REL]
    mult = mc.multiples_snapshot(data)[['symbol'] + _MULT]
    fvs = fv.fair_value_snapshot(data)[['symbol'] + _FV]
    rng = pr.range_snapshot(data, benchmark=benchmark, n_sims=n_sims)[['symbol'] + _RNG]
    table = fvs.merge(rel, on='symbol', how='outer').merge(mult, on='symbol', how='outer') \
               .merge(rng, on='symbol', how='outer')
    names = data.members[['symbol', 'name']] if 'name' in data.members else \
        pd.DataFrame({'symbol': table['symbol'], 'name': None})
    return names.merge(table, on='symbol', how='right').sort_values('symbol', ignore_index=True)


def table_to_rows(table) -> list[dict]:
    """DataFrame → JSON-safe AG Grid rows."""
    return [{k: _clean(v) for k, v in rec.items()} for rec in table.to_dict('records')]


def _fmt_pct(v, digits=1, signed=False):
    if v is None:
        return '—'
    return f'{v * 100:+.{digits}f}%' if signed else f'{v * 100:.{digits}f}%'


def _fmt_num(v, digits=2, prefix=''):
    return '—' if v is None else f'{prefix}{v:,.{digits}f}'


def headline_items(row: dict, benchmark: str) -> list[tuple[str, str]]:
    """The Stock tab's stat strip, as (label, display value) pairs."""
    r = {k: _clean(v) for k, v in row.items()}
    bench = BENCHMARKS.get(benchmark, benchmark).split(' ')[0]
    fv_mid = r.get('fv_mid')
    fair = '—' if fv_mid is None else (f"${fv_mid:,.2f} ({_fmt_pct(r.get('upside'), 0, True)})")
    rng = ('—' if r.get('3m_p10') is None
           else f"${r['3m_p10']:,.2f} – ${r['3m_p90']:,.2f}")
    stretch = ('—' if r.get('stretch_50') is None
               else f"{r['stretch_50']:+.1f}σ ({_fmt_pct(r.get('stretch_50_percentile'), 0)} pctl)")
    pe = r.get('pe')
    pe_txt = '—' if pe is None else (f'{pe:.1f}' + (
        f" ({_fmt_pct(r.get('pe_vs_peers'), 0, True)} vs peers)"
        if r.get('pe_vs_peers') is not None else ''))
    return [
        ('Last close', _fmt_num(r.get('price'), prefix='$')),
        (f'Excess 1y vs {bench}', _fmt_pct(r.get('excess_1y'), 1, True)),
        ('Beta / alpha', f"{_fmt_num(r.get('beta'))} / {_fmt_pct(r.get('alpha'), 1, True)}"),
        ('Rel. strength pctl 1y', _fmt_pct(r.get('rs_percentile_1y'), 0)),
        ('P/E', pe_txt),
        ('Fair value (mid)', fair),
        ('3m range (10–90)', rng),
        ('Stretch vs 50d', stretch),
    ]


def comparison_levels(data, symbol: str, start, end):
    """Each comparison series rebased to 100 over ``(start, end]``:
    ``stock``, any benchmark ETFs, ``universe`` and ``peers`` (both ex stock)."""
    import pandas as pd

    import market_comparison as mc

    sv = mc.stock_vs_benchmarks(data, symbol)
    sv = sv.loc[(sv.index > pd.Timestamp(start)) & (sv.index <= pd.Timestamp(end))]
    out = {}
    for col in sv.columns:
        r = sv[col]
        if r.dropna().empty:
            continue
        out[col] = (1.0 + r.fillna(0.0)).cumprod() * 100.0
        first = r.first_valid_index()
        out[col] = out[col].where(out[col].index >= first)
    return pd.DataFrame(out, index=sv.index)


def stock_view_data(data, table, symbol: str, benchmark: str, years: int,
                    n_sims: int = 1000) -> dict:
    """Everything the Stock tab renders for one stock (pure; no DB)."""
    import pandas as pd

    import fair_value as fv
    import market_comparison as mc
    import price_ranges as pr

    end = data.prices.index.max()
    start = end - pd.DateOffset(years=years)
    row = table.loc[table['symbol'] == symbol]
    row = row.iloc[0].to_dict() if not row.empty else {}
    bench = mc.benchmark_series(data, symbol, benchmark)
    history = fv.fair_value_history(data, symbol)
    multiples = {m: mc.multiple_history(data, symbol, m) for m in MULTIPLE_LABELS}
    window = lambda df: df.loc[(df.index > start) & (df.index <= end)]  # noqa: E731
    groups = mc.resolve_peer_groups(data.tags, data.prices.columns).set_index('symbol')
    g = groups.loc[symbol] if symbol in groups.index else None
    status = f'{symbol}' + (f" — {row.get('name')}" if row.get('name') not in (None, symbol) else '')
    status += f' · as of {end:%Y-%m-%d} · {years}y window'
    if g is not None:
        status += (f" · peers: {g['level']} '{g['group']}' ({len(g['peers'])} others)"
                   if g['level'] != 'universe'
                   else ' · no industry/sector group of 5+, so peers = the whole watchlist '
                        '(fair value uses its own history only)')
    universe_peers = g is None or g['level'] == 'universe'
    return {
        'row': row,
        'peer_label': 'Watchlist median' if universe_peers else 'Peer median',
        'headline': headline_items(row, benchmark) if row else [],
        'levels': comparison_levels(data, symbol, start, end),
        'rs': mc.relative_strength(data.returns[symbol], bench, start=start, end=end),
        'fair_value': window(history[['price', 'low', 'mid', 'high']]),
        'cone': pr.range_cone(data, symbol, '3m', n_sims=n_sims),
        'multiples': {m: window(df) for m, df in multiples.items()},
        'status': status,
    }


def peer_rows(table, data, symbol: str) -> tuple[list[dict], str]:
    """The stock's peer group as grid rows (the stock first) and a note."""
    import market_comparison as mc

    groups = mc.resolve_peer_groups(data.tags, data.prices.columns).set_index('symbol')
    if symbol not in groups.index:
        return [], f'{symbol} is not in this watchlist.'
    g = groups.loc[symbol]
    members = [symbol] + list(g['peers'])
    sub = table[table['symbol'].isin(members)].copy()
    sub['is_stock'] = sub['symbol'] == symbol
    sub = sub.sort_values(['is_stock', 'symbol'], ascending=[False, True])
    if g['level'] == 'universe':
        note = (f'{symbol} has no industry or sector group with 5+ members in this watchlist, '
                'so its peer averages use the whole watchlist (shown below).')
    else:
        note = (f"{symbol}'s peers: {g['level']} '{g['group']}' — {len(g['peers'])} other "
                f"stocks (groups need 5+ members; an industry is preferred over a sector). "
                'Peer medians always leave the stock out.')
    return table_to_rows(sub.drop(columns='is_stock')), note


def freshness_text(data) -> str:
    parts = []
    if not data.prices.empty:
        parts.append(f'prices to {data.prices.index.max():%Y-%m-%d}')
    if not data.benchmark_prices.empty:
        parts.append(f'benchmarks to {data.benchmark_prices.index.max():%Y-%m-%d}')
    parts.append('fundamentals count from period end + 45 days (75 for annual)')
    parts.append('the fair-value backtest found no timing edge: read it as context')
    return ' · '.join(parts)


# ── Grid columns ────────────────────────────────────────────────────────
_SIGNED_PCT1 = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    const v = params.value * 100;
    return (v > 0 ? '+' : '') + v.toFixed(1) + '%';
}
"""
_PCT0 = _PCT1.replace('toFixed(1)', 'toFixed(0)')
_SIGMA = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return (params.value > 0 ? '+' : '') + params.value.toFixed(1) + 'σ';
}
"""
_MULT_FMT = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return params.value.toFixed(1);
}
"""
_CAP = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return '$' + (params.value / 1e9).toFixed(1) + 'B';
}
"""


def column_defs() -> list[dict]:
    signed = _style_if('params.value !== null && params.value < 0', NEGATIVE)
    cheap = {'styleConditions': [
        {'condition': "params.value === 'below'", 'style': {'color': POSITIVE}},
        {'condition': "params.value === 'above'", 'style': {'color': WARN}}]}
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 90, 'filter': True},
        {'field': 'name', 'headerName': 'Name', 'width': 170, 'filter': True,
         'tooltipField': 'name', 'valueFormatter': {'function': _TEXT}},
        _num_col('price', 'Last', _PRICE, width=85),
        _num_col('excess_3m', 'Excess 3m', _SIGNED_PCT1, width=100, cellStyle=signed,
                 headerTooltip='3-month return minus the benchmark\'s'),
        _num_col('excess_1y', 'Excess 1y', _SIGNED_PCT1, width=100, cellStyle=signed,
                 sort='desc'),
        _num_col('rs_percentile_1y', 'RS pctl', _PCT0, width=90,
                 headerTooltip='Where the relative-strength line sits in its own last year '
                               '(100% = at its 1-year high)'),
        _num_col('beta', 'Beta', _RATIO.replace("'×'", "''"), width=80),
        _num_col('alpha', 'Alpha', _SIGNED_PCT1, width=90, cellStyle=signed,
                 headerTooltip='Annualised, from 2 years of weekly returns'),
        _num_col('up_capture', 'Up cap', _RATIO.replace("'×'", "''"), width=85),
        _num_col('down_capture', 'Down cap', _RATIO.replace("'×'", "''"), width=95,
                 headerTooltip='Below 1 = falls less than the benchmark in its down weeks'),
        _num_col('pe', 'P/E', _MULT_FMT, width=80),
        _num_col('pe_vs_peers', 'P/E vs peers', _SIGNED_PCT1, width=115,
                 cellStyle=_style_if('params.value !== null && params.value < 0', POSITIVE),
                 headerTooltip='P/E ÷ peer median − 1 (negative = cheaper than peers)'),
        _num_col('ps', 'P/S', _MULT_FMT, width=75),
        _num_col('pfcf', 'P/FCF', _MULT_FMT, width=85),
        _num_col('fv_mid', 'Fair value', _PRICE, width=100,
                 headerTooltip='Median of peer and own-history P/E, P/S, P/FCF implied prices'),
        _num_col('upside', 'Upside', _SIGNED_PCT1, width=95, cellStyle=signed),
        {'field': 'band_position', 'headerName': 'vs band', 'width': 95, 'filter': True,
         'cellStyle': cheap, 'valueFormatter': {'function': _TEXT}},
        _num_col('3m_width', '3m range', _PCT0, width=95,
                 headerTooltip='10–90 expected 3-month range as a share of price'),
        _num_col('stretch_50', 'vs 50d', _SIGMA, width=85, cellStyle=signed),
        _num_col('stretch_50_percentile', '50d pctl', _PCT0, width=90,
                 headerTooltip='Stretch from the 50-day average vs its own 5 years '
                               '(low = unusually far below trend)'),
        _num_col('market_share_3m', 'Mkt share', _PCT0, width=95,
                 headerTooltip='Share of the 3-month range explained by the benchmark'),
        _num_col('market_cap', 'Mkt cap', _CAP, width=95),
        {'field': 'peer_group', 'headerName': 'Peer group', 'width': 150, 'filter': True,
         'valueFormatter': {'function': _TEXT}},
    ]


# ── Data access (only inside callbacks) ─────────────────────────────────
#: (list_name, benchmark) -> (id of the ComparisonData it was built from, table)
_TABLES: dict = {}


def _load(list_name: str, benchmark: str):
    """(data, screener table), reusing the table while the data cache holds."""
    import market_comparison as mc

    conn = _connect()
    try:
        data = mc.load_comparison_data(conn, list_name)
    finally:
        conn.close()
    key = (list_name, benchmark)
    cached = _TABLES.get(key)
    if cached is not None and cached[0] == id(data):
        return data, cached[1]
    table = screener_table(data, benchmark)
    _TABLES[key] = (id(data), table)
    return data, table


@register_view('market_vs_asset')
class MarketVsAssetView(View):
    label = 'Market vs Asset'

    def layout(self) -> html.Div:
        return html.Div([
            dcc.Store(id=self.cid('init'), data=True),
            dcc.Store(id=self.cid('selected-symbol')),
            html.Div([
                html.Div([
                    html.Label('Watchlist'),
                    dcc.Dropdown(id=self.cid('watchlist'), options=[], value=None,
                                 clearable=False, style={'width': '200px'}),
                ], className='control-group'),
                html.Div([
                    html.Label('Benchmark'),
                    dcc.Dropdown(id=self.cid('benchmark'),
                                 options=[{'label': v, 'value': k} for k, v in BENCHMARKS.items()],
                                 value=DEFAULT_BENCHMARK, clearable=False,
                                 style={'width': '220px'}),
                ], className='control-group'),
            ], className='controls-row'),
            html.Div(id=self.cid('freshness'),
                     style={'marginBottom': '0.75rem', 'color': TEXT_DIM, 'fontSize': '12px'}),
            dcc.Tabs(id=self.cid('tabs'), value='screener', children=[
                dcc.Tab(label='Screener', value='screener', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._screener_layout()),
                dcc.Tab(label='Stock', value='stock', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._stock_layout()),
                dcc.Tab(label='Peers', value='peers', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._peers_layout()),
            ]),
        ])

    def _grid(self, name: str, height: str) -> dag.AgGrid:
        return dag.AgGrid(
            id=self.cid(name), columnDefs=column_defs(), rowData=[],
            getRowId='params.data.symbol',
            defaultColDef={'resizable': True, 'sortable': True},
            dashGridOptions={'rowHeight': 34, 'headerHeight': 36, 'animateRows': False,
                             'rowSelection': 'single', 'tooltipShowDelay': 300,
                             'suppressCellFocus': True},
            style={'height': height, 'width': '100%'}, className='ag-theme-alpine-dark')

    def _screener_layout(self) -> html.Div:
        return html.Div([
            html.Div(id=self.cid('status'),
                     style={'margin': '1rem 0 0.75rem', 'color': TEXT_MUTED}),
            html.Div(dcc.Loading(self._grid('grid', '68vh'), type='default', color=ACCENT),
                     className='panel'),
        ])

    def _stock_layout(self) -> html.Div:
        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={'displayModeBar': False}),
                                        type='default', color=ACCENT),
                            className='panel', style={'marginBottom': '1rem'})

        radio = dict(inline=True, labelStyle=_CHECK_LABEL, inputStyle={'marginRight': '0.35rem'})
        return html.Div([
            html.Div([
                html.Div([
                    html.Label('Ticker'),
                    dcc.Input(id=self.cid('ticker'), type='text', value='', debounce=True,
                              placeholder='e.g. PFE', style={'width': '120px'}),
                ], className='control-group'),
                html.Div([
                    html.Label('Window'),
                    dcc.RadioItems(id=self.cid('window'),
                                   options=[{'label': k, 'value': k} for k in WINDOWS],
                                   value=DEFAULT_WINDOW, **radio),
                ], className='control-group'),
                html.Div([
                    html.Label('Multiple'),
                    dcc.RadioItems(id=self.cid('multiple'),
                                   options=[{'label': v, 'value': k}
                                            for k, v in MULTIPLE_LABELS.items()],
                                   value='pe', **radio),
                ], className='control-group'),
            ], className='controls-row', style={'marginTop': '1rem', 'flexWrap': 'wrap'}),
            html.Div(id=self.cid('stock-status'),
                     style={'marginBottom': '0.75rem', 'color': TEXT_MUTED}),
            html.Div(id=self.cid('headline'), style=_HEADLINE_ROW),
            graph('performance-chart'),
            graph('fair-value-chart'),
            graph('multiple-chart'),
        ])

    def _peers_layout(self) -> html.Div:
        return html.Div([
            html.Div(id=self.cid('peers-status'),
                     style={'margin': '1rem 0 0.75rem', 'color': TEXT_MUTED}),
            html.Div(self._grid('peers-grid', '50vh'), className='panel'),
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
            names = [n for n in names if n != 'benchmarks']
            value = DEFAULT_WATCHLIST if DEFAULT_WATCHLIST in names else (names[0] if names else None)
            return [{'label': n, 'value': n} for n in names], value

        @app.callback(
            Output(self.cid('grid'), 'rowData'),
            Output(self.cid('status'), 'children'),
            Output(self.cid('freshness'), 'children'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('benchmark'), 'value'),
        )
        def _load_screener(list_name, benchmark):
            if not list_name:
                return [], 'No watchlist (is the database reachable?).', ''
            try:
                data, table = _load(list_name, benchmark)
            except KeyError as exc:
                return [], f'{exc.args[0] if exc.args else exc}', ''
            except Exception as exc:
                return [], f'Error loading {list_name}: {exc}', ''
            n_band = int(table['fv_mid'].notna().sum())
            status = (f'{list_name}: {len(table)} stocks vs {BENCHMARKS.get(benchmark, benchmark)}'
                      f' · {n_band} with a fair-value band. Click a row to open it.')
            return table_to_rows(table), status, freshness_text(data)

        @app.callback(
            Output(self.cid('selected-symbol'), 'data'),
            Input(self.cid('grid'), 'selectedRows'),
            Input(self.cid('peers-grid'), 'selectedRows'),
            prevent_initial_call=True,
        )
        def _select(selected, peer_selected):
            from dash import ctx
            rows = peer_selected if ctx.triggered_id == self.cid('peers-grid') else selected
            return rows[0]['symbol'] if rows else None

        @app.callback(
            Output(self.cid('ticker'), 'value'),
            Output(self.cid('tabs'), 'value'),
            Input(self.cid('selected-symbol'), 'data'),
            State(self.cid('tabs'), 'value'),
            prevent_initial_call=True,
        )
        def _open_stock(symbol, tab):
            from dash import no_update
            if not symbol:
                return no_update, no_update
            return symbol, 'stock' if tab == 'screener' else tab

        @app.callback(
            Output(self.cid('headline'), 'children'),
            Output(self.cid('performance-chart'), 'figure'),
            Output(self.cid('fair-value-chart'), 'figure'),
            Output(self.cid('multiple-chart'), 'figure'),
            Output(self.cid('stock-status'), 'children'),
            Input(self.cid('ticker'), 'value'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('benchmark'), 'value'),
            Input(self.cid('window'), 'value'),
            Input(self.cid('multiple'), 'value'),
        )
        def _load_stock(ticker, list_name, benchmark, window, multiple):
            from dashboards.figures import market_vs_asset as figs

            blank = figs.empty_figure()
            if not ticker or not ticker.strip():
                return [], blank, blank, blank, 'Pick a row in the Screener or type a ticker.'
            if not list_name:
                return [], blank, blank, blank, 'No watchlist (is the database reachable?).'
            symbol = ticker.strip().upper()
            try:
                data, table = _load(list_name, benchmark)
                if symbol not in data.prices.columns:
                    return ([], blank, blank, blank,
                            f'{symbol} is not in the {list_name!r} watchlist '
                            '(comparisons are made within a watchlist).')
                view = stock_view_data(data, table, symbol, benchmark, WINDOWS.get(window, 3))
            except Exception as exc:
                return [], blank, blank, blank, f'Error loading {symbol}: {exc}'
            label = MULTIPLE_LABELS.get(multiple, 'P/E')
            return (
                [_stat(k, v) for k, v in view['headline']],
                figs.relative_performance_figure(view['levels'], view['rs'], symbol, benchmark),
                figs.fair_value_figure(view['fair_value'], view['cone'], symbol),
                figs.multiple_history_figure(view['multiples'].get(multiple, view['multiples']['pe']),
                                             label, symbol, view['peer_label']),
                view['status'],
            )

        @app.callback(
            Output(self.cid('peers-grid'), 'rowData'),
            Output(self.cid('peers-status'), 'children'),
            Input(self.cid('ticker'), 'value'),
            Input(self.cid('watchlist'), 'value'),
            Input(self.cid('benchmark'), 'value'),
        )
        def _load_peers(ticker, list_name, benchmark):
            if not ticker or not ticker.strip() or not list_name:
                return [], 'Pick a stock (Screener row or the Stock tab ticker) to see its peers.'
            try:
                data, table = _load(list_name, benchmark)
                return peer_rows(table, data, ticker.strip().upper())
            except Exception as exc:
                return [], f'Error loading peers: {exc}'
