"""Figure factories for the Sector moves view."""
from __future__ import annotations

import numpy as np
import pandas as pd
import plotly.graph_objects as go

from dashboards.figures.dividends import empty_figure
from dashboards.theme import (
    ACCENT,
    BORDER,
    NEGATIVE,
    POSITIVE,
    SERIES_PALETTE,
    TEXT,
    TEXT_DIM,
    TEXT_MUTED,
    WARN,
    plotly_template,
)

__all__ = ['empty_figure', 'sector_label', 'period_heatmap_figure', 'contribution_figure',
           'sector_lines_figure']

PERIOD_LABELS = {'1d': '1 day', '1w': '1 week', '1m': '1 month', '3m': '3 months',
                 'ytd': 'YTD', '1y': '1 year'}
#: Highlighted lines in the rebased chart (the rest are thinner).
_REFERENCE_LINES = {'universe': ACCENT, 'market': WARN}


def sector_label(sector: str) -> str:
    """``consumer_staples`` → ``Consumer staples``."""
    if sector == 'universe':
        return 'Universe'
    if sector == 'market':
        return 'Market (SPY)'
    return str(sector).replace('_', ' ').capitalize()


def period_heatmap_figure(matrix: pd.DataFrame) -> go.Figure:
    """Sector × period returns, coloured red→green around zero (each column
    scaled on its own, since a 1-day and a 1-year move aren't comparable).
    The ``universe`` row sits at the bottom."""
    if matrix.empty:
        return empty_figure('No sector returns.', height=420)
    rows = [s for s in matrix.index if s != 'universe'] + (
        ['universe'] if 'universe' in matrix.index else [])
    m = matrix.loc[rows]
    # scale each column to [-1, 1] by its largest absolute value
    scale = m.abs().max().replace(0, np.nan)
    z = (m / scale).to_numpy(dtype=float)
    text = [[('—' if pd.isna(v) else f'{v * 100:+.1f}%') for v in row]
            for row in m.to_numpy(dtype=float)]
    fig = go.Figure(go.Heatmap(
        z=z, x=[PERIOD_LABELS.get(c, c) for c in m.columns],
        y=[sector_label(s) for s in rows], text=text, texttemplate='%{text}',
        textfont={'size': 12, 'color': TEXT}, zmin=-1, zmax=1, zmid=0,
        colorscale=[[0.0, NEGATIVE], [0.5, '#1d2129'], [1.0, POSITIVE]],
        showscale=False, hovertemplate='%{y}, %{x}: %{text}<extra></extra>', xgap=2, ygap=2))
    fig.update_layout(template=plotly_template(), height=max(360, 34 * len(rows) + 90),
                      title={'text': 'Sector returns by period (colour scaled per column)',
                             'font': {'size': 14, 'color': TEXT_MUTED}},
                      yaxis={'autorange': 'reversed', 'tickfont': {'size': 12}},
                      xaxis={'side': 'top'}, margin={'l': 170, 'r': 20, 't': 80, 'b': 20})
    return fig


def contribution_figure(table: pd.DataFrame, period: str, method: str) -> go.Figure:
    """Horizontal bars: each sector's contribution to the universe move (they
    add up to it), or its return for ``median``. Small sectors are dimmed."""
    if table.empty:
        return empty_figure('No sectors.', height=380)
    median = method == 'median'
    col = 'return' if median else 'contribution'
    t = table.dropna(subset=[col]).sort_values(col)
    if t.empty:
        return empty_figure('No sector has a return over this period.', height=380)
    colours = [(POSITIVE if v >= 0 else NEGATIVE) for v in t[col]]
    opacity = [0.45 if s else 1.0 for s in t['small']]
    labels = [sector_label(s) + (' *' if small else '') for s, small in zip(t['sector'], t['small'])]
    custom = np.column_stack([t['return'].to_numpy(dtype=float) * 100,
                              t['weight'].to_numpy(dtype=float) * 100,
                              t['members'].to_numpy()])
    hover = ('%{y}: return %{customdata[0]:+.2f}% · weight %{customdata[1]:.1f}% · '
             '%{customdata[2]} members<extra></extra>')
    fig = go.Figure(go.Bar(
        x=t[col].to_numpy(dtype=float) * 100, y=labels, orientation='h',
        marker={'color': colours, 'opacity': opacity}, customdata=custom,
        hovertemplate=hover))
    total = table.attrs.get('universe_return')
    what = 'Median return by sector' if median else 'Contribution to the universe move'
    title = f'{what}, {PERIOD_LABELS.get(period, period)}'
    if total is not None and not pd.isna(total):
        title += f' (universe {total * 100:+.2f}%)'
    fig.add_vline(x=0, line={'color': TEXT_DIM, 'width': 1})
    fig.update_layout(template=plotly_template(), height=max(360, 30 * len(t) + 110),
                      title={'text': title, 'font': {'size': 14, 'color': TEXT_MUTED}},
                      xaxis={'title': '% return' if median else 'percentage points',
                             'gridcolor': BORDER},
                      yaxis={'tickfont': {'size': 12}},
                      margin={'l': 170, 'r': 20, 't': 60, 'b': 50}, showlegend=False)
    fig.add_annotation(text='* fewer than 3 members', xref='paper', yref='paper', x=1, y=-0.12,
                       showarrow=False, font={'size': 11, 'color': TEXT_DIM}, xanchor='right')
    return fig


def sector_lines_figure(levels: pd.DataFrame, kind: str = 'ours',
                        highlight: str | None = None) -> go.Figure:
    """Rebased (100) daily lines per sector; ``universe`` / ``market`` drawn
    thicker, and ``highlight`` (the selected sector) solid."""
    if levels.empty or levels.dropna(how='all').empty:
        msg = ('No sector ETF history stored yet (bulk price --list benchmarks).'
               if kind == 'etfs' else 'No sector history in this window.')
        return empty_figure(msg, height=460)
    fig = go.Figure()
    i = 0
    for col in levels.columns:
        s = levels[col].dropna()
        if s.empty:
            continue
        ref = col in _REFERENCE_LINES
        chosen = col == highlight
        colour = _REFERENCE_LINES.get(col) or SERIES_PALETTE[i % len(SERIES_PALETTE)]
        if not ref:
            i += 1
        fig.add_trace(go.Scatter(
            x=s.index, y=s.values, mode='lines', name=sector_label(col),
            line={'color': colour, 'width': 2.6 if (ref or chosen) else 1.2,
                  'dash': 'solid' if (ref or chosen or highlight is None) else 'dot'},
            opacity=1.0 if (ref or chosen or highlight is None) else 0.55,
            hovertemplate='%{x|%Y-%m-%d}: %{y:.1f}<extra>%{fullData.name}</extra>'))
    fig.add_hline(y=100, line={'color': TEXT_DIM, 'width': 1, 'dash': 'dash'})
    title = ('SPDR sector ETFs, rebased to 100' if kind == 'etfs'
             else 'Our sectors (daily-rebalanced average), rebased to 100')
    fig.update_layout(template=plotly_template(), height=480, hovermode='x unified',
                      title={'text': title, 'font': {'size': 14, 'color': TEXT_MUTED}},
                      legend={'orientation': 'h', 'y': -0.12, 'x': 0},
                      margin={'l': 50, 'r': 20, 't': 60, 'b': 40})
    return fig
