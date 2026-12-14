"""Figure factories for the Portfolio view."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go

from dashboards.figures.dividends import empty_figure
from dashboards.theme import ACCENT, NEGATIVE, POSITIVE, TEXT_DIM, WARN, plotly_template

__all__ = ['empty_figure', 'realized_by_month_figure', 'holding_period_figure',
           'trades_chart_figure']


def realized_by_month_figure(by_month: pd.DataFrame) -> go.Figure:
    """Gross realised P&L per month of exit, with entitled dividends stacked."""
    if by_month.empty:
        return empty_figure('No closed trades yet.', height=320)
    colours = [POSITIVE if v >= 0 else NEGATIVE for v in by_month['realized']]
    fig = go.Figure()
    fig.add_trace(go.Bar(x=by_month['month'], y=by_month['realized'], name='Realised (gross)',
                         marker_color=colours,
                         customdata=by_month[['slices', 'return_pct']].values,
                         hovertemplate='%{x}: %{y:+,.2f} from %{customdata[0]} slices '
                                       '(%{customdata[1]:.1%})<extra>realised</extra>'))
    if by_month['dividends'].abs().sum() > 0:
        fig.add_trace(go.Bar(x=by_month['month'], y=by_month['dividends'],
                             name='Dividends (closed lots)', marker_color=WARN,
                             hovertemplate='%{x}: %{y:,.2f}<extra>dividends</extra>'))
    fig.update_layout(template=plotly_template(), height=320, barmode='relative',
                      title='Realised P&L by month of exit (gross)',
                      legend={'orientation': 'h', 'y': 1.15, 'x': 0})
    return fig


def holding_period_figure(closed: pd.DataFrame) -> go.Figure:
    """Holding period of each closed slice against its return (bubble = cost)."""
    if closed.empty:
        return empty_figure('No closed trades yet.', height=320)
    cost = closed['qty'] * closed['open_price']
    size = 8 + 30 * (cost / cost.max()).clip(lower=0)
    colours = [POSITIVE if r >= 0 else NEGATIVE for r in closed['return_pct']]
    fig = go.Figure(go.Scatter(
        x=closed['hold_days'], y=closed['return_pct'], mode='markers',
        marker={'size': size, 'color': colours, 'opacity': 0.75,
                'line': {'width': 1, 'color': TEXT_DIM}},
        text=closed['symbol'],
        customdata=pd.DataFrame({'qty': closed['qty'], 'cost': cost,
                                 'realized': closed['realized']}).values,
        hovertemplate='%{text}: %{customdata[0]:.0f} sh held %{x:.0f} days, '
                      '%{y:.1%} (%{customdata[2]:+,.2f} on %{customdata[1]:,.0f})<extra></extra>'))
    fig.add_hline(y=0, line={'color': TEXT_DIM, 'width': 1, 'dash': 'dash'})
    fig.update_layout(template=plotly_template(), height=320,
                      title='Closed trades: holding period vs return (size = cost)',
                      xaxis={'title': 'Days held'}, yaxis={'title': 'Return', 'tickformat': '.0%'})
    return fig


def trades_chart_figure(closes: pd.DataFrame, trades: pd.DataFrame, symbol: str,
                        avg_cost: float | None = None) -> go.Figure:
    """Daily close with every buy and sell marked; the open position's average
    cost as a dashed line when the symbol is still held."""
    if closes.empty:
        return empty_figure(f'No stored prices for {symbol}.', height=460)
    fig = go.Figure(go.Scatter(x=closes['date'], y=closes['close'], mode='lines', name=symbol,
                               line={'color': ACCENT, 'width': 1.8},
                               hovertemplate='%{x|%Y-%m-%d}: $%{y:.2f}<extra></extra>'))
    for side, colour, marker in (('BUY', POSITIVE, 'triangle-up'), ('SELL', NEGATIVE, 'triangle-down')):
        t = trades[trades['side'] == side]
        if t.empty:
            continue
        fig.add_trace(go.Scatter(
            x=t['dt'], y=t['price'], mode='markers', name=side.title(),
            marker={'symbol': marker, 'size': 13, 'color': colour,
                    'line': {'width': 1, 'color': '#000'}},
            customdata=t[['qty']].values,
            hovertemplate=f'{side.lower()} %{{customdata[0]:.0f}} @ $%{{y:.2f}}<br>'
                          '%{x|%Y-%m-%d %H:%M} UTC<extra></extra>'))
    if avg_cost is not None and pd.notna(avg_cost):
        fig.add_hline(y=avg_cost, line={'color': WARN, 'width': 1.2, 'dash': 'dash'},
                      annotation_text=f'avg cost ${avg_cost:,.2f}',
                      annotation_position='top left')
    if not trades.empty:
        start = trades['dt'].min() - pd.Timedelta(days=60)
        fig.update_xaxes(range=[start, closes['date'].max() + pd.Timedelta(days=5)])
    fig.update_layout(template=plotly_template(), height=460, hovermode='closest',
                      title=f'{symbol}: price with your trades',
                      yaxis={'title': 'Price ($)'}, legend={'orientation': 'h', 'y': 1.1, 'x': 0})
    return fig
