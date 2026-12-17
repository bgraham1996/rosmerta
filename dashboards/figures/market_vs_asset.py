"""Figure factories for the Market vs Asset view."""
from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from dashboards.figures.dividends import empty_figure
from dashboards.theme import (
    ACCENT,
    ACCENT_ALT,
    BORDER,
    POSITIVE,
    SERIES_PALETTE,
    TEXT_DIM,
    TEXT_MUTED,
    WARN,
    plotly_template,
)

__all__ = ['empty_figure', 'relative_performance_figure', 'fair_value_figure',
           'multiple_history_figure', 'score_contribution_figure']

#: Bar colours for the valuation-score pillars.
PILLAR_COLOURS = {'value': ACCENT, 'momentum': POSITIVE, 'growth': ACCENT_ALT}

#: Line colours for the comparison series (the stock is always ACCENT).
_BENCH_COLOURS = {'SPY': WARN, 'XLV': SERIES_PALETTE[3], 'universe': ACCENT_ALT,
                  'peers': POSITIVE}
_BENCH_LABELS = {'universe': 'Universe (ex stock)', 'peers': 'Peers (ex stock)'}


def _fill(hex_colour: str, alpha: float) -> str:
    h = hex_colour.lstrip('#')
    r, g, b = (int(h[i:i + 2], 16) for i in (0, 2, 4))
    return f'rgba({r},{g},{b},{alpha})'


def relative_performance_figure(levels: pd.DataFrame, rs: pd.Series, symbol: str,
                                benchmark: str) -> go.Figure:
    """Top: the stock and each comparison series rebased to 100. Bottom: the
    relative-strength line against the selected ``benchmark`` (above 100 =
    beating it since the window start)."""
    if levels.empty or 'stock' not in levels or levels['stock'].dropna().empty:
        return empty_figure(f'No price history for {symbol}.', height=520)
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.08,
                        row_heights=[0.68, 0.32],
                        subplot_titles=('Rebased to 100 at the window start',
                                        f'Relative strength vs {_BENCH_LABELS.get(benchmark, benchmark)}'))
    for col in levels.columns:
        s = levels[col].dropna()
        if s.empty:
            continue
        is_stock = col == 'stock'
        chosen = col == benchmark
        fig.add_trace(go.Scatter(
            x=s.index, y=s.values, mode='lines',
            name=symbol if is_stock else _BENCH_LABELS.get(col, col),
            line={'color': ACCENT if is_stock else _BENCH_COLOURS.get(col, TEXT_MUTED),
                  'width': 2.4 if is_stock else (1.8 if chosen else 1.1),
                  'dash': 'solid' if (is_stock or chosen) else 'dot'},
            hovertemplate='%{x|%Y-%m-%d}: %{y:.1f}<extra>%{fullData.name}</extra>',
        ), row=1, col=1)
    if not rs.dropna().empty:
        fig.add_trace(go.Scatter(
            x=rs.index, y=rs.values, mode='lines', name='Relative strength',
            line={'color': ACCENT, 'width': 1.6}, showlegend=False,
            hovertemplate='%{x|%Y-%m-%d}: %{y:.1f}<extra>relative strength</extra>',
        ), row=2, col=1)
        fig.add_hline(y=100, line={'color': TEXT_DIM, 'width': 1, 'dash': 'dash'}, row=2, col=1)
    fig.update_layout(template=plotly_template(), height=520, hovermode='x unified',
                      legend={'orientation': 'h', 'y': 1.08, 'x': 0})
    return fig


def fair_value_figure(history: pd.DataFrame, cone: pd.DataFrame, symbol: str) -> go.Figure:
    """Price with the fair-value band (IQR shaded, mid dashed), and the
    3-month expected-range cone (10–90 and 25–75) continuing to the right."""
    if history.empty or history['price'].dropna().empty:
        return empty_figure(f'No price history for {symbol}.', height=460)
    fig = go.Figure()
    band = history[['low', 'high']].dropna()
    if not band.empty:
        fig.add_trace(go.Scatter(x=band.index, y=band['high'], mode='lines',
                                 line={'width': 0}, hoverinfo='skip', showlegend=False))
        fig.add_trace(go.Scatter(x=band.index, y=band['low'], mode='lines', fill='tonexty',
                                 fillcolor=_fill(POSITIVE, 0.14), line={'width': 0},
                                 name='Fair-value band (IQR)', hoverinfo='skip'))
        fig.add_trace(go.Scatter(x=history.index, y=history['mid'], mode='lines',
                                 name='Fair value (mid)',
                                 line={'color': POSITIVE, 'width': 1.4, 'dash': 'dash'},
                                 hovertemplate='%{x|%Y-%m-%d}: $%{y:.2f}<extra>fair value</extra>'))
    fig.add_trace(go.Scatter(x=history.index, y=history['price'], mode='lines', name=symbol,
                             line={'color': ACCENT, 'width': 2},
                             hovertemplate='%{x|%Y-%m-%d}: $%{y:.2f}<extra>price</extra>'))
    if cone is not None and not cone.empty:
        for lo, hi, alpha, label in (('p10', 'p90', 0.12, '3m range 10–90'),
                                     ('p25', 'p75', 0.22, '3m range 25–75')):
            fig.add_trace(go.Scatter(x=cone.index, y=cone[hi], mode='lines',
                                     line={'width': 0}, hoverinfo='skip', showlegend=False))
            fig.add_trace(go.Scatter(x=cone.index, y=cone[lo], mode='lines', fill='tonexty',
                                     fillcolor=_fill(WARN, alpha), line={'width': 0},
                                     name=label, hoverinfo='skip'))
        fig.add_trace(go.Scatter(x=cone.index, y=cone['p50'], mode='lines', name='3m median',
                                 line={'color': WARN, 'width': 1.2, 'dash': 'dot'},
                                 hovertemplate='%{x|%Y-%m-%d}: $%{y:.2f}<extra>3m median</extra>'))
    fig.update_layout(template=plotly_template(), height=460, hovermode='x unified',
                      yaxis={'title': 'Price ($)'},
                      legend={'orientation': 'h', 'y': 1.1, 'x': 0})
    return fig


def multiple_history_figure(df: pd.DataFrame, label: str, symbol: str,
                            peer_label: str = 'Peer median') -> go.Figure:
    """One multiple over time: the stock against its peer median (``peer_label``
    names the line, e.g. 'Watchlist median' when the peers are the universe)."""
    if df.empty or df['stock'].dropna().empty:
        return empty_figure(f'No {label} history for {symbol} (losses or missing data).',
                            height=340)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df.index, y=df['stock'], mode='lines', name=symbol,
                             line={'color': ACCENT, 'width': 2},
                             hovertemplate=f'%{{x|%Y-%m-%d}}: %{{y:.1f}}<extra>{symbol}</extra>'))
    if 'peer_median' in df and not df['peer_median'].dropna().empty:
        fig.add_trace(go.Scatter(x=df.index, y=df['peer_median'], mode='lines',
                                 name=peer_label,
                                 line={'color': POSITIVE, 'width': 1.4, 'dash': 'dash'},
                                 hovertemplate=f'%{{x|%Y-%m-%d}}: %{{y:.1f}}<extra>{peer_label}</extra>'))
    fig.update_layout(template=plotly_template(), height=340, hovermode='x unified',
                      yaxis={'title': label, 'gridcolor': BORDER},
                      legend={'orientation': 'h', 'y': 1.12, 'x': 0})
    return fig


def score_contribution_figure(table: pd.DataFrame, top: int = 25) -> go.Figure:
    """Horizontal stacked bars: each of the ``top`` scored stocks' points per
    pillar (they add up to its score), best at the top. Holdings get a ●."""
    scored = table.dropna(subset=['score']).head(top)
    if scored.empty:
        return empty_figure('No stocks could be scored.', height=360)
    held = scored['held'] if 'held' in scored else pd.Series(False, index=scored.index)
    labels = [f'{s} ●' if h else s for s, h in zip(scored['symbol'], held)][::-1]
    height = max(360, 22 * len(scored) + 120)
    fig = go.Figure()
    for pillar, colour in PILLAR_COLOURS.items():
        col = f'{pillar}_points'
        if col not in scored:
            continue
        vals = scored[col].fillna(0.0).to_numpy()[::-1]
        fig.add_trace(go.Bar(
            x=vals, y=labels, orientation='h', name=pillar.capitalize(),
            marker={'color': colour},
            hovertemplate=f'%{{y}} {pillar}: %{{x:.1f}} pts<extra></extra>'))
    fig.update_layout(template=plotly_template(), barmode='stack', height=height,
                      title={'text': f'Top {len(scored)}: points by pillar (sum = score)',
                             'font': {'size': 14, 'color': TEXT_MUTED}},
                      xaxis={'title': 'Score points', 'gridcolor': BORDER, 'range': [0, 100]},
                      yaxis={'tickfont': {'size': 12}},
                      legend={'orientation': 'h', 'y': 1.06, 'x': 0},
                      margin={'l': 80, 'r': 20, 't': 70, 'b': 40})
    return fig
