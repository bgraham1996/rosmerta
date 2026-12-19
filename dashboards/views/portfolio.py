"""Portfolio: the traded book derived from ``trade`` (``data_models.portfolio``).

Tabs under one as-of date control:

- **Holdings**: a headline strip (market value, cost, unrealised, realised,
  dividends), the open holdings grid, completeness warnings (sells with no
  earlier buy, held names with no prices), and the entitled dividend payments.
- **Closed trades**: closed-trade stats, every closed FIFO slice, realised P&L
  by month of exit, and holding period against return.
- **Trade chart**: one traded symbol's daily price with every buy and sell
  marked, and its average cost while held.

Price P&L is gross, with commissions shown beside it as fees and net
(design decision 4). Dividends are shown two ways (decision 6): entitled
income from the per-share history, and cash received net of withholding
from the IB Flex Cash Transactions. The view says so. All
maths lives in ``data_models.portfolio``; nothing touches the DB at import
time, so the dashboard still starts when Postgres is down.
"""
from __future__ import annotations

from typing import Optional

import dash_ag_grid as dag
from dash import Dash, Input, Output, dcc, html

from dashboards.base import View
from dashboards.registry import register_view
from dashboards.theme import ACCENT, NEGATIVE, POSITIVE, TEXT_DIM, TEXT_MUTED, WARN
from dashboards.views.dividend_returns import (
    _CHECK_LABEL,
    _HEADLINE_ROW,
    _PCT1,
    _PRICE,
    _TAB_SELECTED,
    _TAB_STYLE,
    _TEXT,
    _clean,
    _connect,
    _num_col,
    _stat,
    _style_if,
)

GROSS_NOTE = ('Price P&L is gross; commissions are shown as fees, and net = realised − fees. '
              'Dividends: entitled income from IB-derived history (gross), and cash received '
              'after withholding from IB Flex Cash Transactions.')


# ── Pure helpers (unit-tested) ──────────────────────────────────────────
def _money(v, signed=True):
    if v is None:
        return '—'
    return f'{v:+,.2f}' if signed else f'{v:,.2f}'


def _rows(df) -> list[dict]:
    return [{k: _clean(v) for k, v in rec.items()} for rec in df.to_dict('records')]


def _naive_utc(series):
    import pandas as pd
    s = pd.to_datetime(series, utc=True)
    return s.dt.tz_convert('UTC').dt.tz_localize(None)


NATIVE = 'native'


def book_view_data(portfolio, in_base: bool = False) -> dict:
    """Everything the Holdings and Closed tabs render, from a ``Portfolio``.

    Pulls every lazy result while the portfolio's connection is open, so the
    caller can close it afterwards (pure apart from those reads). With
    ``in_base`` (the portfolio needs ``base=``), the headline, holdings and
    closed rows carry base-currency figures and the price / FX split
    (design cross-currency.md D4); the stats strip stays native.
    """
    s = portfolio.summary()
    h = portfolio.get_holdings()
    open_lots, closed, unmatched = portfolio.get_lots()
    by_month = portfolio.realized_pl(by='month')
    stats = portfolio.get_performance_stats()
    events = portfolio.get_dividend_events()
    trades = portfolio.get_trades()

    headline = [
        ('Market value', _money(s['market_value'], signed=False)),
        ('Cost basis (open)', _money(s['cost_basis'], signed=False)),
        ('Unrealised', _money(s['unrealized'])),
        ('Realised (gross)', _money(s['realized'])),
        ('Fees (closed)', _money(s['fees'], signed=False)),
        ('Realised (net)', _money(s['realized_net'])),
        ('Dividends (entitled)', _money(s['dividends'], signed=False)),
        ('Dividends received (net)',
         _money(s['dividends_received'] + s['withholding'], signed=False)),
        ('Holdings / trades', f"{s['holdings']} / {s['trades']}"),
    ]
    warnings = []
    if s['unmatched_sells']:
        gaps = ', '.join(f'{r.symbol} {r.qty:,.0f} ({r.dt:%Y-%m-%d})'
                         for r in unmatched.itertuples(index=False))
        warnings.append(f"{s['unmatched_sells']} sell(s) have no earlier buy in the trade "
                        f"history (shares bought before it starts), so realised P&L leaves "
                        f"them out: {gaps}.")
    if s['unpriced']:
        warnings.append(f"No stored prices for {', '.join(s['unpriced'])}: unrealised shown "
                        "as —, not 0.")
    if s['fees_missing']:
        warnings.append(f"{s['fees_missing']} lot(s)/slice(s) have no stored commission, so fee "
                        "totals leave them out.")
    if s['synthetic_lots']:
        warnings.append(f"{s['synthetic_lots']} open lot(s) come from opening balances, not "
                        "real buys.")

    stat_items = []
    if stats.get('slices'):
        pr = stats['payoff_ratio']
        stat_items = [
            ('Closed slices', f"{stats['slices']} ({stats['symbols']} symbols)"),
            ('Win rate', f"{stats['win_rate'] * 100:.0f}% ({stats['wins']}W/{stats['losses']}L)"),
            ('Payoff', '—' if pr != pr else f'{pr:.2f}'),
            ('Median hold', f"{stats['median_hold_days']:.0f} days"),
            ('Return on cost', f"{stats['return_pct'] * 100:+.1f}%"),
            ('Fees', '—' if stats['fees'] != stats['fees'] else f"{stats['fees']:,.2f}"),
            ('Incl. dividends', f"{stats['total_return_pct'] * 100:+.1f}%"),
            ('Best / worst', f"{stats['best']} / {stats['worst']}"),
        ]

    closed_view = closed.copy()
    for col in ('open_dt', 'close_dt'):
        closed_view[col] = _naive_utc(closed_view[col]).dt.strftime('%Y-%m-%d')
    closed_view = closed_view.sort_values('close_dt', ascending=False)
    hold_view = h.copy()
    if not hold_view.empty:
        hold_view['last_bar_ts'] = _naive_utc(hold_view['last_bar_ts']).dt.strftime('%Y-%m-%d %H:%M')
        hold_view['first_open'] = _naive_utc(hold_view['first_open']).dt.strftime('%Y-%m-%d')
    ev = events.sort_values('ex_date', ascending=False) if not events.empty else events

    if in_base:
        bs = portfolio.base_summary()
        hb = portfolio.get_holdings_base()
        closed_b = portfolio.get_lots_base()[1]
        base = bs['base']
        headline = [
            (f'Market value ({base})', _money(bs['market_value'], signed=False)),
            (f'Cost basis ({base})', _money(bs['cost_basis'], signed=False)),
            (f'Unrealised ({base})', _money(bs['unrealized'])),
            ('… price / FX', f"{_money(bs['unrealized_price'])} / {_money(bs['unrealized_fx'])}"),
            (f'Realised ({base})', _money(bs['realized'])),
            ('… price / FX', f"{_money(bs['realized_price'])} / {_money(bs['realized_fx'])}"),
            (f'Realised net ({base})', _money(bs['realized_net'])),
            (f'Dividends received ({base}, net)',
             _money(bs['dividends_received'] + bs['withholding'], signed=False)),
            ('Holdings / trades', f"{s['holdings']} / {s['trades']}"),
        ]
        if bs['rate_missing'] or bs['closed_rate_missing'] or bs['cash_rate_missing']:
            warnings.append(f"No FX rate for some rows (holdings: "
                            f"{', '.join(bs['rate_missing']) or 'none'}; closed slices: "
                            f"{bs['closed_rate_missing']}; cash rows: {bs['cash_rate_missing']}): "
                            "shown as —, never converted at 1.0.")
        if not hold_view.empty:
            hold_view = hold_view.merge(hb.drop(columns=['qty', 'cost_basis', 'market_value',
                                                         'unrealized', 'price_missing']),
                                        on='symbol', how='left')
        base_cols = [c for c in pf_base_closed_columns() if c in closed_b]
        closed_view = closed_view.join(closed_b[base_cols])
        closed_view = closed_view.sort_values('close_dt', ascending=False)

    chart_trades = trades.copy()
    chart_trades['dt'] = _naive_utc(chart_trades['dt'])
    symbols = sorted(chart_trades['symbol'].unique())
    return {
        'summary': s, 'headline': headline, 'warnings': warnings, 'stat_items': stat_items,
        'holdings_rows': _rows(hold_view), 'closed_rows': _rows(closed_view),
        'dividend_rows': _rows(ev), 'by_month': by_month, 'closed': closed,
        'trades': chart_trades, 'holdings': h, 'symbols': symbols,
        'default_symbol': (h.sort_values('market_value', ascending=False)['symbol'].iloc[0]
                           if len(h) and h['market_value'].notna().any()
                           else (symbols[0] if symbols else None)),
    }


def pf_base_closed_columns() -> list:
    from data_models.portfolio import BASE_CLOSED_COLUMNS
    return BASE_CLOSED_COLUMNS


def currency_options(base: str) -> list[dict]:
    """The view's currency toggle: native figures, plus the base currency when it
    differs from the book's USD (with the default USD base, only Native)."""
    opts = [{'label': 'Native (USD)', 'value': NATIVE}]
    if base and base.upper() != 'USD':
        opts.append({'label': f'{base} (with price / FX split)', 'value': base})
    return opts


def symbol_trades(trades, symbol: str):
    """One symbol's trades for the chart (``dt`` naive UTC)."""
    return trades[trades['symbol'] == symbol].sort_values('dt')


def avg_cost_for(holdings, symbol: str) -> Optional[float]:
    row = holdings[holdings['symbol'] == symbol]
    return float(row['avg_cost'].iloc[0]) if len(row) else None


# ── Grid columns ────────────────────────────────────────────────────────
_SIGNED = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return (params.value > 0 ? '+' : '') + params.value.toFixed(2);
}
"""
_SIGNED_PCT = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    const v = params.value * 100;
    return (v > 0 ? '+' : '') + v.toFixed(1) + '%';
}
"""
_INT = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return Math.round(params.value).toLocaleString();
}
"""


def _signed_style():
    return {'styleConditions': [
        {'condition': 'params.value !== null && params.value < 0', 'style': {'color': NEGATIVE}},
        {'condition': 'params.value !== null && params.value > 0', 'style': {'color': POSITIVE}}]}


def holdings_column_defs(base: Optional[str] = None) -> list[dict]:
    if base:
        return [
            {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 95},
            _num_col('qty', 'Qty', _INT, width=80),
            _num_col('cost_basis_base', f'Cost ({base})', _PRICE, width=115),
            _num_col('market_value_base', f'Mkt value ({base})', _PRICE, width=135),
            _num_col('unrealized_base', f'Unrealised ({base})', _SIGNED, width=135,
                     cellStyle=_signed_style()),
            _num_col('unrealized_pct_base', 'Unreal. %', _SIGNED_PCT, width=105,
                     cellStyle=_signed_style()),
            _num_col('price_effect', 'Price effect', _SIGNED, width=115, cellStyle=_signed_style(),
                     headerTooltip='The stock move, valued at today\'s rate'),
            _num_col('fx_effect', 'FX effect', _SIGNED, width=105, cellStyle=_signed_style(),
                     headerTooltip='The cost, valued at the change in rate since each buy'),
            _num_col('rate_now', 'Rate now', _PRICE.replace('toFixed(2)', 'toFixed(4)'), width=100),
            _num_col('dividends_base', f'Dividends ({base})', _PRICE, width=130),
            {'field': 'first_open', 'headerName': 'First buy', 'width': 110,
             'valueFormatter': {'function': _TEXT}},
        ]
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 95},
        _num_col('qty', 'Qty', _INT, width=80),
        _num_col('avg_cost', 'Avg cost', _PRICE, width=100),
        _num_col('last_close', 'Last close', _PRICE, width=105,
                 cellStyle=_style_if('params.value === null', WARN)),
        {'field': 'last_bar_ts', 'headerName': 'Bar (UTC)', 'width': 140,
         'valueFormatter': {'function': _TEXT}},
        _num_col('market_value', 'Mkt value', _PRICE, width=110),
        _num_col('cost_basis', 'Cost', _PRICE, width=100),
        _num_col('unrealized', 'Unrealised', _SIGNED, width=115, cellStyle=_signed_style()),
        _num_col('unrealized_pct', 'Unreal. %', _SIGNED_PCT, width=105, cellStyle=_signed_style()),
        _num_col('dividends', 'Dividends', _PRICE, width=100),
        _num_col('lots', 'Lots', _INT, width=75),
        {'field': 'first_open', 'headerName': 'First buy', 'width': 110,
         'valueFormatter': {'function': _TEXT}},
    ]


def closed_column_defs(base: Optional[str] = None) -> list[dict]:
    if base:
        return [
            {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 95,
             'filter': True},
            {'field': 'open_dt', 'headerName': 'Bought', 'width': 110},
            {'field': 'close_dt', 'headerName': 'Sold', 'width': 110, 'sort': 'desc'},
            _num_col('qty', 'Qty', _INT, width=75),
            _num_col('cost_base', f'Cost ({base})', _PRICE, width=110),
            _num_col('proceeds_base', f'Proceeds ({base})', _PRICE, width=130),
            _num_col('realized_base', f'Realised ({base})', _SIGNED, width=130,
                     cellStyle=_signed_style()),
            _num_col('price_effect', 'Price effect', _SIGNED, width=115, cellStyle=_signed_style()),
            _num_col('fx_effect', 'FX effect', _SIGNED, width=105, cellStyle=_signed_style()),
            _num_col('fees_base', f'Fees ({base})', _PRICE, width=105),
            _num_col('realized_net_base', f'Net ({base})', _SIGNED, width=115,
                     cellStyle=_signed_style()),
            _num_col('return_pct', 'Return (USD)', _SIGNED_PCT, width=115,
                     cellStyle=_signed_style()),
            _num_col('hold_days', 'Days held', _INT, width=100),
        ]
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 95, 'filter': True},
        {'field': 'open_dt', 'headerName': 'Bought', 'width': 110},
        {'field': 'close_dt', 'headerName': 'Sold', 'width': 110, 'sort': 'desc'},
        _num_col('qty', 'Qty', _INT, width=75),
        _num_col('open_price', 'Buy', _PRICE, width=90),
        _num_col('close_price', 'Sell', _PRICE, width=90),
        _num_col('realized', 'Realised', _SIGNED, width=105, cellStyle=_signed_style()),
        _num_col('fees', 'Fees', _PRICE, width=80),
        _num_col('realized_net', 'Net', _SIGNED, width=95, cellStyle=_signed_style()),
        _num_col('return_pct', 'Return', _SIGNED_PCT, width=95, cellStyle=_signed_style()),
        _num_col('dividends', 'Dividends', _PRICE, width=100),
        _num_col('total_return_pct', 'Total return', _SIGNED_PCT, width=115,
                 cellStyle=_signed_style()),
        _num_col('hold_days', 'Days held', _INT, width=100),
    ]


def dividend_column_defs() -> list[dict]:
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'width': 95},
        {'field': 'ex_date', 'headerName': 'Ex-date', 'width': 115, 'sort': 'desc'},
        _num_col('shares', 'Shares', _INT, width=90),
        _num_col('amount', 'Per share', _PRICE.replace('toFixed(2)', 'toFixed(4)'), width=105),
        _num_col('income', 'Income', _PRICE, width=100),
        {'field': 'closed', 'headerName': 'Lot', 'width': 90,
         'valueFormatter': {'function': "params.value ? 'closed' : 'open'"}},
    ]


def _grid(cid: str, cols: list, height: str) -> dag.AgGrid:
    return dag.AgGrid(
        id=cid, columnDefs=cols, rowData=[],
        defaultColDef={'resizable': True, 'sortable': True},
        dashGridOptions={'rowHeight': 32, 'headerHeight': 36, 'animateRows': False,
                         'tooltipShowDelay': 300, 'suppressCellFocus': True},
        style={'height': height, 'width': '100%'}, className='ag-theme-alpine-dark')


def _load_portfolio(as_of, currency=None):
    from data_models.portfolio import Portfolio
    base = currency if currency and currency != NATIVE else None
    conn = _connect()
    try:
        conn.set_session(readonly=True)
        return book_view_data(Portfolio(conn, as_of=as_of, base=base), in_base=bool(base))
    finally:
        conn.close()


@register_view('portfolio')
class PortfolioView(View):
    label = 'Portfolio'

    def layout(self) -> html.Div:
        def graph(name):
            return html.Div(dcc.Loading(dcc.Graph(id=self.cid(name),
                                                  config={'displayModeBar': False}),
                                        type='default', color=ACCENT),
                            className='panel', style={'marginBottom': '1rem'})

        from data_models.fx import base_currency
        return html.Div([
            html.Div([
                html.Div([
                    html.Label('As of'),
                    dcc.DatePickerSingle(id=self.cid('as-of'), display_format='YYYY-MM-DD',
                                         placeholder='today', clearable=True),
                ], className='control-group'),
                html.Div([
                    html.Label('Currency'),
                    dcc.RadioItems(id=self.cid('currency'),
                                   options=currency_options(base_currency()), value=NATIVE,
                                   inline=True, labelStyle=_CHECK_LABEL,
                                   inputStyle={'marginRight': '0.35rem'}),
                ], className='control-group'),
            ], className='controls-row'),
            html.Div(GROSS_NOTE, style={'marginBottom': '0.75rem', 'color': TEXT_DIM,
                                        'fontSize': '12px'}),
            html.Div(id=self.cid('status'), style={'marginBottom': '0.5rem', 'color': TEXT_MUTED}),
            dcc.Tabs(id=self.cid('tabs'), value='holdings', children=[
                dcc.Tab(label='Holdings', value='holdings', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=html.Div([
                            html.Div(id=self.cid('headline'),
                                     style={**_HEADLINE_ROW, 'marginTop': '1rem'}),
                            html.Div(id=self.cid('warnings')),
                            html.Div(_grid(self.cid('holdings-grid'), holdings_column_defs(),
                                           '260px'), className='panel',
                                     style={'marginBottom': '1rem'}),
                            html.H4('Dividend payments (entitled)',
                                    style={'color': TEXT_MUTED, 'margin': '0.5rem 0'}),
                            html.Div(_grid(self.cid('dividends-grid'), dividend_column_defs(),
                                           '300px'), className='panel'),
                        ])),
                dcc.Tab(label='Closed trades', value='closed', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=html.Div([
                            html.Div(id=self.cid('stats'),
                                     style={**_HEADLINE_ROW, 'marginTop': '1rem'}),
                            graph('by-month-chart'),
                            graph('hold-chart'),
                            html.Div(_grid(self.cid('closed-grid'), closed_column_defs(),
                                           '420px'), className='panel'),
                        ])),
                dcc.Tab(label='Trade chart', value='chart', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=html.Div([
                            html.Div([
                                html.Div([
                                    html.Label('Symbol'),
                                    dcc.Dropdown(id=self.cid('symbol'), options=[], value=None,
                                                 clearable=False, style={'width': '180px'}),
                                ], className='control-group'),
                            ], className='controls-row', style={'marginTop': '1rem'}),
                            graph('trades-chart'),
                        ])),
            ]),
        ])

    def register_callbacks(self, app: Dash) -> None:
        @app.callback(
            Output(self.cid('headline'), 'children'),
            Output(self.cid('warnings'), 'children'),
            Output(self.cid('holdings-grid'), 'rowData'),
            Output(self.cid('dividends-grid'), 'rowData'),
            Output(self.cid('stats'), 'children'),
            Output(self.cid('by-month-chart'), 'figure'),
            Output(self.cid('hold-chart'), 'figure'),
            Output(self.cid('closed-grid'), 'rowData'),
            Output(self.cid('symbol'), 'options'),
            Output(self.cid('symbol'), 'value'),
            Output(self.cid('status'), 'children'),
            Output(self.cid('holdings-grid'), 'columnDefs'),
            Output(self.cid('closed-grid'), 'columnDefs'),
            Input(self.cid('as-of'), 'date'),
            Input(self.cid('currency'), 'value'),
        )
        def _load(as_of, currency):
            from dashboards.figures import portfolio as figs
            blank = figs.empty_figure()
            base = currency if currency and currency != NATIVE else None
            cols = (holdings_column_defs(base), closed_column_defs(base))
            try:
                v = _load_portfolio(as_of, currency)
            except Exception as exc:
                return ([], [], [], [], [], blank, blank, [], [], None,
                        f'Error loading the portfolio: {exc}', *cols)
            warn = [html.Div(f'⚠ {w}', style={'color': WARN, 'marginBottom': '0.5rem'})
                    for w in v['warnings']]
            s = v['summary']
            status = (f"Book as of {s['as_of']:%Y-%m-%d %H:%M} UTC: {s['trades']} trades, "
                      f"{s['holdings']} open holdings, FIFO.")
            return ([_stat(k, x) for k, x in v['headline']], warn, v['holdings_rows'],
                    v['dividend_rows'], [_stat(k, x) for k, x in v['stat_items']],
                    figs.realized_by_month_figure(v['by_month']),
                    figs.holding_period_figure(v['closed']), v['closed_rows'],
                    [{'label': x, 'value': x} for x in v['symbols']], v['default_symbol'],
                    status + (f' Figures in {base}: buys at the rate at the trade, sells at the '
                              'rate at the sale, holdings at the rate at their price.'
                              if base else ''), *cols)

        @app.callback(
            Output(self.cid('trades-chart'), 'figure'),
            Input(self.cid('symbol'), 'value'),
            Input(self.cid('as-of'), 'date'),
        )
        def _chart(symbol, as_of):
            import dividend_analysis as da
            from dashboards.figures import portfolio as figs
            if not symbol:
                return figs.empty_figure('Pick a traded symbol.', height=460)
            try:
                v = _load_portfolio(as_of)
                conn = _connect()
                try:
                    closes = da.load_stock_data(conn, symbol).closes
                finally:
                    conn.close()
            except Exception as exc:
                return figs.empty_figure(f'Error loading {symbol}: {exc}', height=460)
            return figs.trades_chart_figure(closes, symbol_trades(v['trades'], symbol), symbol,
                                            avg_cost_for(v['holdings'], symbol))
