"""Figure factories for the Clusters view.

Up to ten clusters is more than colour can tell apart, so neither figure gives
clusters their own colour: the heatmap groups them by position, and the map
picks out the selected one.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import plotly.graph_objects as go

from dashboards.figures.dividends import empty_figure
from dashboards.theme import (
    ACCENT,
    NEGATIVE,
    SURFACE,
    SURFACE_ALT,
    TEXT,
    TEXT_DIM,
    TEXT_MUTED,
    plotly_template,
)

__all__ = ['empty_figure', 'correlation_figure', 'map_figure']

#: Correlations at or beyond this get the full colour. Excess-return
#: correlations rarely pass it, and a ±1 scale would wash everything out.
COLOUR_LIMIT = 0.6


def correlation_figure(corr: pd.DataFrame, labels: pd.Series,
                       selected: int | None = None) -> go.Figure:
    """Stock × stock correlations in cluster order, with cluster boundaries.
    Good clusters show as blue squares down the diagonal."""
    if corr.empty:
        return empty_figure('No correlations.', height=620)
    symbols = list(corr.columns)
    lab = labels.reindex(symbols)
    z = corr.to_numpy(dtype=float).copy()
    np.fill_diagonal(z, np.nan)                     # always 1: says nothing
    n = len(symbols)
    row = np.repeat(lab.to_numpy()[:, None], n, axis=1)
    fig = go.Figure(go.Heatmap(
        z=z, x=list(range(n)), y=list(range(n)), zmin=-COLOUR_LIMIT, zmax=COLOUR_LIMIT, zmid=0,
        colorscale=[[0.0, NEGATIVE], [0.5, SURFACE_ALT], [1.0, ACCENT]],
        customdata=np.dstack([row, row.T, np.array([[f'{a} and {b}' for b in symbols]
                                                    for a in symbols], dtype=object)]),
        hovertemplate='%{customdata[2]}: %{z:+.2f}<br>clusters %{customdata[0]} and '
                      '%{customdata[1]}<extra></extra>',
        hoverongaps=False,
        colorbar={'thickness': 10, 'len': 0.6, 'outlinewidth': 0,
                  'tickvals': [-COLOUR_LIMIT, 0, COLOUR_LIMIT],
                  'ticktext': [f'−{COLOUR_LIMIT}', '0', f'+{COLOUR_LIMIT}'],
                  'tickfont': {'size': 11, 'color': TEXT_MUTED}}))
    ticks, names, start = [], [], 0
    for c, size in lab.value_counts(sort=False).sort_index().items():
        end = start + size
        ticks.append((start + end - 1) / 2)
        names.append(f'<b>{c}</b>' if c == selected else str(c))
        if end < n:
            for line in ({'x0': end - .5, 'x1': end - .5, 'y0': -.5, 'y1': n - .5},
                         {'y0': end - .5, 'y1': end - .5, 'x0': -.5, 'x1': n - .5}):
                fig.add_shape(type='line', line={'color': TEXT_DIM, 'width': 1}, **line)
        if c == selected:
            fig.add_shape(type='rect', x0=start - .5, x1=end - .5, y0=start - .5, y1=end - .5,
                          line={'color': TEXT, 'width': 2})
        start = end
    axis = {'tickvals': ticks, 'ticktext': names, 'showgrid': False, 'zeroline': False,
            'tickfont': {'size': 12}}
    fig.update_layout(
        template=plotly_template(), height=620,
        title={'text': "Correlation of weekly returns beyond the market's, by cluster",
               'font': {'size': 14, 'color': TEXT_MUTED}},
        xaxis={**axis, 'side': 'top', 'range': [-.5, n - .5]},
        yaxis={**axis, 'range': [n - .5, -.5], 'title': 'Cluster'},
        margin={'l': 60, 'r': 20, 't': 80, 'b': 20})
    return fig


def uncrowded(xy: pd.DataFrame, dx: float = 0.075, dy: float = 0.03) -> set:
    """Rows of ``xy`` (in priority order) whose names fit without overlapping an
    earlier one. ``dx`` / ``dy`` are a name's size as a share of the map."""
    span = (xy.max() - xy.min()).replace(0, 1)
    at, kept = xy / span, []
    for s, p in at.iterrows():
        if all(abs(p['x'] - at.at[o, 'x']) >= dx or abs(p['y'] - at.at[o, 'y']) >= dy
               for o in kept):
            kept.append(s)
    return set(kept)


def map_figure(xy: pd.DataFrame, members: pd.DataFrame, selected: int | None = None) -> go.Figure:
    """Stocks placed so that alike ones sit close together. The selected cluster
    is coloured and named where there's room (hover names the rest); holdings
    are diamonds, named first."""
    if xy.empty:
        return empty_figure('No stocks.', height=620)
    m = members.set_index('symbol').reindex(xy.index)
    fig = go.Figure()
    chosen = m['cluster'] == selected
    held = m['held'].astype(bool)
    first = [*xy.index[held], *xy.index[chosen & ~held]]
    named = uncrowded(xy.loc[first])
    for mask, is_held, on, name in (
            (~chosen & ~held, False, False, 'Other stocks'),
            (~chosen & held, True, False, 'Your holdings'),
            (chosen & ~held, False, True, f'Cluster {selected}'),
            (chosen & held, True, True, f'Your holdings in cluster {selected}')):
        if not mask.any():
            continue
        p = xy[mask]
        fig.add_trace(go.Scatter(
            x=p['x'], y=p['y'], name=name, mode='markers+text' if is_held or on else 'markers',
            text=[s if s in named else '' for s in p.index], textposition='top center',
            textfont={'size': 11, 'color': TEXT if on else TEXT_MUTED},
            customdata=np.column_stack([m.loc[mask, 'cluster'].astype(str),
                                        m.loc[mask, 'sector'].fillna('untagged').astype(str)
                                        .str.replace('_', ' '), list(p.index)]),
            hovertemplate='%{customdata[2]}: cluster %{customdata[0]}, %{customdata[1]}'
                          '<extra></extra>',
            marker={'size': 11 if is_held else 9, 'symbol': 'diamond' if is_held else 'circle',
                    'color': ACCENT if on else TEXT_DIM, 'line': {'color': SURFACE, 'width': 2}}))
    # Cluster numbers at their centres, as a guide when none is selected
    if selected is None:
        for c, centre in xy.groupby(m['cluster']).median().iterrows():
            fig.add_annotation(x=centre['x'], y=centre['y'], text=f'<b>{c}</b>', showarrow=False,
                               font={'size': 18, 'color': TEXT})
    share = xy.attrs.get('explained')
    title = 'Map: closer = more alike'
    if share is not None:
        title += f' (two dimensions show {share:.0%} of the differences)'
    axis = {'showgrid': False, 'zeroline': False, 'showticklabels': False}
    fig.update_layout(template=plotly_template(), height=620, xaxis=axis, yaxis=axis,
                      title={'text': title, 'font': {'size': 14, 'color': TEXT_MUTED}},
                      legend={'orientation': 'h', 'y': -0.02, 'font': {'size': 12}},
                      margin={'l': 20, 'r': 20, 't': 60, 'b': 40})
    return fig
