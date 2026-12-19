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
- **Stats**: goals-oriented price stats per stock (``price_stats``: 52-week
  range, YTD, typical moves, volatility, drawdowns, 20-day moves, trend) with
  dividend stats joined, under a watchlist breadth strip.
- **Score**: the composite valuation score (``valuation_score``) over the
  watchlist plus ``holdings``: rank, points per pillar (value / momentum /
  growth), entry context, a contribution chart, editable pillar weights, and
  an on-demand rank backtest.

All maths lives in ``market_comparison``, ``fair_value``, ``price_ranges`` and
``valuation_score``;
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
#: Score tab: stocks shown in the contribution chart, and the extra list ranked in.
SCORE_CHART_TOP = 25
HOLDINGS_LIST = 'holdings'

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

    from price_models import fair_value as fv
    from price_models import market_comparison as mc
    from price_models import price_ranges as pr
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

    from price_models import market_comparison as mc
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

    from price_models import fair_value as fv
    from price_models import market_comparison as mc
    from price_models import price_ranges as pr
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
    from price_models import market_comparison as mc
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


def stats_view_data(data, dividend_metrics=None) -> dict:
    """The Stats tab: goals-oriented price stats per stock (with dividend
    stats joined when given) and the watchlist breadth strip (pure; no DB)."""
    from price_models import price_stats as ps
    table = ps.stats_table(data.prices)
    if dividend_metrics is not None and not dividend_metrics.empty:
        table = ps.with_dividend_stats(table, dividend_metrics)
    if 'name' in data.members:
        table = data.members[['symbol', 'name']].merge(table, on='symbol', how='right')
    b = ps.breadth(table)
    headline = [
        ('Stocks', f"{b['n']}"),
        ('Near 52w high (≤5%)', _fmt_pct(b['near_52w_high'], 0)),
        ('Near 52w low (≤5%)', _fmt_pct(b['near_52w_low'], 0)),
        ('Above 200d avg', _fmt_pct(b['above_200d'], 0)),
        ('Up YTD', _fmt_pct(b['up_ytd'], 0)),
        ('Median YTD', _fmt_pct(b['median_ytd'], 1, True)),
        ('Median 3m vol', _fmt_pct(b['median_vol_3m'], 0)),
        ('Median weekly move', _fmt_pct(b['median_weekly_move'], 1)),
    ]
    return {'table': table, 'rows': table_to_rows(table.drop(columns=['as_of'])),
            'headline': headline, 'breadth': b}


def score_lists(list_name: str, include_holdings: bool) -> list[str]:
    """Watchlists the Score tab ranks together (design: watchlist + holdings)."""
    lists = [list_name]
    if include_holdings and list_name != HOLDINGS_LIST:
        lists.append(HOLDINGS_LIST)
    return lists


def score_weights(value, momentum, growth) -> dict:
    """Pillar weights from the tab's inputs (blank = 0). Raises ValueError
    when they're negative or all zero (``valuation_score.normalise_weights``)."""
    from price_models import valuation_score as vs
    raw = {'value': value, 'momentum': momentum, 'growth': growth}
    w = {k: float(v) if v not in (None, '') else 0.0 for k, v in raw.items()}
    vs.normalise_weights(w)
    return w


def score_view_data(data, weights: Optional[dict] = None) -> dict:
    """The Score tab: ranked table, grid rows, headline strip and status
    (pure; no DB)."""
    from price_models import valuation_score as vs
    table = vs.score_table(data, weights=weights)
    w = vs.normalise_weights(weights)
    table = table.assign(held=table['lists'].fillna('').astype(str)
                         .str.contains(HOLDINGS_LIST))
    scored = table.dropna(subset=['score'])
    held = scored[scored['held']]
    best = scored.iloc[0] if not scored.empty else None
    headline = [
        ('Scored', f'{len(scored)} of {len(table)}'),
        ('Top', f"{best['symbol']} {best['score']:.1f}" if best is not None else '—'),
        ('Median score', f"{scored['score'].median():.1f}" if not scored.empty else '—'),
        ('Holdings ranked', ', '.join(f'{r.symbol} #{r.score_rank:.0f}'
                                      for r in held.itertuples()) or '—'),
        ('Weights', ' / '.join(f'{p.capitalize()} {w[p]:.0%}' for p in vs.PILLARS)),
    ]
    unscored = table[table['score'].isna()]
    status = (f"{data.list_name} as of {table['as_of'].iat[0]:%Y-%m-%d}: pillar columns are "
              f"points (they add up to the score). Unscored ({len(unscored)}): "
              f"{', '.join(unscored['symbol']) or 'none'}. Click a row to open the stock.")
    return {'table': table, 'rows': table_to_rows(table.drop(columns=['as_of'])),
            'headline': headline, 'status': status}


def backtest_rows(res) -> list[dict]:
    """``score_backtest`` output → display rows (signal, horizon, IC, ...)."""
    out = []
    for r in res.to_dict('records'):
        r = {k: _clean(v) for k, v in r.items()}     # NaN -> None, shown as '—'
        out.append({
            'Signal': str(r['signal']).removesuffix('_score'),
            'Horizon': f"{r['horizon_bars']} bars",
            'Dates': f"{int(r.get('dates', 0))}",
            'Mean IC': _fmt_num(r.get('mean_ic'), 3),
            'IC t-stat': _fmt_num(r.get('ic_t_stat'), 2),
            'IC > 0': _fmt_pct(r.get('ic_positive_share'), 0),
            'Top − bottom': _fmt_pct(r.get('mean_spread'), 1, True),
        })
    return out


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


def stats_column_defs() -> list[dict]:
    signed = _style_if('params.value !== null && params.value < 0', NEGATIVE)
    trend = {'styleConditions': [
        {'condition': 'params.value === true', 'style': {'color': POSITIVE}},
        {'condition': 'params.value === false', 'style': {'color': NEGATIVE}}]}
    yes_no = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return params.value ? 'above' : 'below';
}
"""
    return [
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 90, 'filter': True},
        {'field': 'name', 'headerName': 'Name', 'width': 170, 'filter': True,
         'tooltipField': 'name', 'valueFormatter': {'function': _TEXT}},
        _num_col('last', 'Last', _PRICE, width=85),
        _num_col('ytd_return', 'YTD', _SIGNED_PCT1, width=90, cellStyle=signed, sort='desc'),
        _num_col('low_52w', '52w low', _PRICE, width=90),
        _num_col('high_52w', '52w high', _PRICE, width=95),
        _num_col('avg_52w', '52w avg', _PRICE, width=90),
        _num_col('pct_from_52w_high', 'From high', _SIGNED_PCT1, width=100, cellStyle=signed),
        _num_col('range_position_52w', '52w position', _PCT0, width=115,
                 headerTooltip='Where today sits between the 52-week low (0%) and high (100%)'),
        _num_col('avg_weekly_move', 'Avg week', _PCT1, width=95,
                 headerTooltip='Average absolute weekly return over the last year'),
        _num_col('avg_monthly_move', 'Avg month', _PCT1, width=100),
        _num_col('up_weeks_share', 'Up weeks', _PCT0, width=95),
        _num_col('vol_3m', 'Vol 3m', _PCT0, width=85,
                 headerTooltip='Annualised realised volatility of daily returns'),
        _num_col('vol_1y', 'Vol 1y', _PCT0, width=85),
        _num_col('vol_3m_percentile', 'Vol pctl', _PCT0, width=90,
                 headerTooltip="Today's 3-month volatility vs its own 5 years"),
        _num_col('drawdown_from_high', 'Off peak', _SIGNED_PCT1, width=95, cellStyle=signed,
                 headerTooltip='Below the highest close in the data (since 2020)'),
        _num_col('max_drawdown_1y', 'Max DD 1y', _SIGNED_PCT1, width=100, cellStyle=signed),
        _num_col('move_20d_median', '20d median', _SIGNED_PCT1, width=100, cellStyle=signed,
                 headerTooltip='Median 20-trading-day return over the last 5 years'),
        _num_col('move_20d_p10', '20d p10', _SIGNED_PCT1, width=90, cellStyle=signed),
        _num_col('move_20d_p90', '20d p90', _SIGNED_PCT1, width=90),
        _num_col('move_20d_positive', '20d up', _PCT0, width=85),
        {'field': 'above_200d', 'headerName': '200d', 'width': 85, 'filter': True,
         'cellStyle': trend, 'valueFormatter': {'function': yes_no}},
        _num_col('ttm_yield', 'TTM yield', _PCT1, width=95),
        _num_col('cagr_5y', 'Div growth 5y', _SIGNED_PCT1, width=115, cellStyle=signed),
        {'field': 'frequency', 'headerName': 'Div freq', 'width': 100, 'filter': True,
         'valueFormatter': {'function': _TEXT}},
    ]


_POINTS = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return params.value.toFixed(1);
}
"""
_RANK = """
function(params) {
    if (params.value === null || params.value === undefined) return '—';
    return '#' + params.value.toFixed(0);
}
"""
_TICKER_HELD = """
function(params) {
    return params.data && params.data.held ? params.value + ' ●' : params.value;
}
"""


def score_column_defs() -> list[dict]:
    signed = _style_if('params.value !== null && params.value < 0', NEGATIVE)
    entry = {'styleConditions': [
        {'condition': "params.value === 'pulled back'", 'style': {'color': POSITIVE}},
        {'condition': "params.value === 'stretched'", 'style': {'color': WARN}}]}
    cheap = {'styleConditions': [
        {'condition': "params.value === 'below'", 'style': {'color': POSITIVE}},
        {'condition': "params.value === 'above'", 'style': {'color': WARN}}]}
    unscored = _style_if("params.value && params.value.startsWith('unscored')", TEXT_DIM)
    rank_tip = 'Percentile rank across the ranked stocks (100% = most attractive)'
    return [
        _num_col('score_rank', 'Rank', _RANK, width=80, pinned='left', sort='asc'),
        {'field': 'symbol', 'headerName': 'Ticker', 'pinned': 'left', 'width': 100,
         'filter': True, 'valueFormatter': {'function': _TICKER_HELD},
         'headerTooltip': '● = in holdings'},
        {'field': 'name', 'headerName': 'Name', 'width': 160, 'filter': True,
         'tooltipField': 'name', 'valueFormatter': {'function': _TEXT}},
        _num_col('score', 'Score', _POINTS, width=85,
                 cellStyle={'styleConditions': [{'condition': 'true',
                                                 'style': {'fontWeight': '600'}}]}),
        _num_col('value_points', 'Value', _POINTS, width=85,
                 headerTooltip='Points from the value pillar (renormalised weight × pillar '
                               'score × 100)'),
        _num_col('momentum_points', 'Momentum', _POINTS, width=105),
        _num_col('growth_points', 'Growth', _POINTS, width=90),
        _num_col('upside', 'FV upside', _SIGNED_PCT1, width=100, cellStyle=signed),
        _num_col('cheap_vs_peers_rank', 'Cheap vs peers', _PCT0, width=125,
                 headerTooltip=rank_tip),
        _num_col('cheap_vs_history_rank', 'Cheap vs own 5y', _PCT0, width=130,
                 headerTooltip=rank_tip),
        _num_col('excess_6m', 'Excess 6m', _SIGNED_PCT1, width=100, cellStyle=signed,
                 headerTooltip='6-month return minus the universe average (stock left out)'),
        _num_col('excess_1y', 'Excess 1y', _SIGNED_PCT1, width=100, cellStyle=signed),
        _num_col('revenue_growth', 'Rev growth', _SIGNED_PCT1, width=105, cellStyle=signed,
                 headerTooltip='TTM revenue vs a year earlier'),
        _num_col('eps_growth', 'EPS change', _SIGNED_PCT1, width=105, cellStyle=signed,
                 headerTooltip='TTM EPS change ÷ |prior| (loss → profit shows positive)'),
        _num_col('fcf_margin', 'FCF margin', _PCT1, width=100),
        {'field': 'entry', 'headerName': 'Entry', 'width': 110, 'filter': True,
         'cellStyle': entry, 'valueFormatter': {'function': _TEXT},
         'headerTooltip': 'Stretch from the 200-day average vs its own 5 years. '
                          'Context only: not part of the score'},
        {'field': 'band_position', 'headerName': 'vs band', 'width': 95, 'filter': True,
         'cellStyle': cheap, 'valueFormatter': {'function': _TEXT}},
        {'field': 'coverage', 'headerName': 'Coverage', 'width': 160, 'filter': True,
         'cellStyle': unscored, 'tooltipField': 'coverage'},
        {'field': 'lists', 'headerName': 'Lists', 'width': 130, 'filter': True,
         'valueFormatter': {'function': _TEXT}},
    ]


# ── Data access (only inside callbacks) ─────────────────────────────────
#: (list_name, benchmark) -> (id of the ComparisonData it was built from, table)
_TABLES: dict = {}


def _load(list_name: str, benchmark: str):
    """(data, screener table), reusing the table while the data cache holds."""
    from price_models import market_comparison as mc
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


def _load_stats(list_name: str) -> dict:
    """Stats-tab data, reusing it while the data cache holds. Dividend
    metrics come from ``dividend_analysis`` (its own 15-minute cache)."""
    import dividend_analysis as da
    from price_models import market_comparison as mc
    conn = _connect()
    try:
        data = mc.load_comparison_data(conn, list_name)
        key = ('stats', list_name)
        cached = _TABLES.get(key)
        if cached is not None and cached[0] == id(data):
            return cached[1]
        ddata = da.load_watchlist_data(conn, list_name)
    finally:
        conn.close()
    metrics = da.compute_metrics(ddata, include_non_payers=True)
    view = stats_view_data(data, metrics)
    _TABLES[key] = (id(data), view)
    return view


def _load_score(lists: list[str], weights: dict) -> tuple:
    """(data, Score-tab view), reusing the view while the data cache holds."""
    from price_models import valuation_score as vs
    conn = _connect()
    try:
        data = vs.load_universe(conn, lists)
    finally:
        conn.close()
    key = ('score', tuple(lists), tuple(sorted(weights.items())))
    cached = _TABLES.get(key)
    if cached is not None and cached[0] is data:
        return data, cached[1]
    view = score_view_data(data, weights)
    _TABLES[key] = (data, view)
    return data, view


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
                dcc.Tab(label='Stats', value='stats', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._stats_layout()),
                dcc.Tab(label='Score', value='score', style=_TAB_STYLE,
                        selected_style=_TAB_SELECTED, children=self._score_layout()),
            ]),
        ])

    def _stats_layout(self) -> html.Div:
        grid = dag.AgGrid(
            id=self.cid('stats-grid'), columnDefs=stats_column_defs(), rowData=[],
            getRowId='params.data.symbol',
            defaultColDef={'resizable': True, 'sortable': True},
            dashGridOptions={'rowHeight': 34, 'headerHeight': 36, 'animateRows': False,
                             'rowSelection': 'single', 'tooltipShowDelay': 300,
                             'suppressCellFocus': True},
            style={'height': '62vh', 'width': '100%'}, className='ag-theme-alpine-dark')
        return html.Div([
            html.Div(id=self.cid('stats-status'),
                     style={'margin': '1rem 0 0.75rem', 'color': TEXT_MUTED}),
            html.Div(id=self.cid('stats-headline'), style=_HEADLINE_ROW),
            html.Div(dcc.Loading(grid, type='default', color=ACCENT), className='panel'),
        ])

    def _score_layout(self) -> html.Div:
        from price_models import valuation_score as vs
        grid = dag.AgGrid(
            id=self.cid('score-grid'), columnDefs=score_column_defs(), rowData=[],
            getRowId='params.data.symbol',
            defaultColDef={'resizable': True, 'sortable': True},
            dashGridOptions={'rowHeight': 34, 'headerHeight': 36, 'animateRows': False,
                             'rowSelection': 'single', 'tooltipShowDelay': 300,
                             'suppressCellFocus': True},
            style={'height': '55vh', 'width': '100%'}, className='ag-theme-alpine-dark')

        def weight(pillar):
            return html.Div([
                html.Label(pillar.capitalize()),
                dcc.Input(id=self.cid(f'weight-{pillar}'), type='number', min=0, step=0.5,
                          value=vs.DEFAULT_WEIGHTS[pillar], debounce=True,
                          style={'width': '80px'}),
            ], className='control-group')

        return html.Div([
            html.Div([
                *[weight(p) for p in vs.PILLARS],
                html.Div([
                    html.Label('Universe'),
                    dcc.Checklist(id=self.cid('score-holdings'),
                                  options=[{'label': 'Include holdings', 'value': 'on'}],
                                  value=['on'], labelStyle=_CHECK_LABEL,
                                  inputStyle={'marginRight': '0.35rem'}),
                ], className='control-group'),
            ], className='controls-row', style={'marginTop': '1rem', 'flexWrap': 'wrap'}),
            html.Div(id=self.cid('score-status'),
                     style={'marginBottom': '0.75rem', 'color': TEXT_MUTED}),
            html.Div(id=self.cid('score-headline'), style=_HEADLINE_ROW),
            html.Div(dcc.Loading(grid, type='default', color=ACCENT), className='panel',
                     style={'marginBottom': '1rem'}),
            html.Div(dcc.Loading(dcc.Graph(id=self.cid('score-chart'),
                                           config={'displayModeBar': False}),
                                 type='default', color=ACCENT),
                     className='panel', style={'marginBottom': '1rem'}),
            html.Div([
                html.Div([
                    html.Button('Run backtest', id=self.cid('score-backtest-run'), n_clicks=0,
                                className='control-button'),
                    html.Span(' Month-end ranks since 2020, forward excess return vs the '
                              'cross-section at 21 / 63 / 126 bars. Reported, not used to '
                              'set the weights.',
                              style={'color': TEXT_DIM, 'fontSize': '12px',
                                     'marginLeft': '0.75rem'}),
                ], style={'marginBottom': '0.75rem'}),
                dcc.Loading(html.Div(id=self.cid('score-backtest')), type='default',
                            color=ACCENT),
            ], className='panel', style={'padding': '0.9rem'}),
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
            names = [n for n in names if n not in ('benchmarks', 'fx')]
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
            Input(self.cid('stats-grid'), 'selectedRows'),
            Input(self.cid('score-grid'), 'selectedRows'),
            prevent_initial_call=True,
        )
        def _select(selected, peer_selected, stats_selected, score_selected):
            from dash import ctx
            rows = {self.cid('peers-grid'): peer_selected,
                    self.cid('stats-grid'): stats_selected,
                    self.cid('score-grid'): score_selected}.get(ctx.triggered_id, selected)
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
            return symbol, 'stock' if tab in ('screener', 'stats', 'score') else tab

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
            Output(self.cid('stats-grid'), 'rowData'),
            Output(self.cid('stats-headline'), 'children'),
            Output(self.cid('stats-status'), 'children'),
            Input(self.cid('watchlist'), 'value'),
        )
        def _load_stats_tab(list_name):
            if not list_name:
                return [], [], 'No watchlist (is the database reachable?).'
            try:
                view = _load_stats(list_name)
            except Exception as exc:
                return [], [], f'Error loading stats for {list_name}: {exc}'
            as_of = view['table']['as_of'].max()
            status = (f'{list_name}: price stats as of {as_of:%Y-%m-%d} (each stock\'s latest '
                      'close). 52-week figures need ~a year of history; 20-day moves use '
                      'the last 5 years. Click a row to open the stock.')
            return view['rows'], [_stat(k, v) for k, v in view['headline']], status

        score_inputs = [Input(self.cid('watchlist'), 'value'),
                        Input(self.cid('weight-value'), 'value'),
                        Input(self.cid('weight-momentum'), 'value'),
                        Input(self.cid('weight-growth'), 'value'),
                        Input(self.cid('score-holdings'), 'value')]

        @app.callback(
            Output(self.cid('score-grid'), 'rowData'),
            Output(self.cid('score-headline'), 'children'),
            Output(self.cid('score-status'), 'children'),
            Output(self.cid('score-chart'), 'figure'),
            Output(self.cid('score-backtest'), 'children', allow_duplicate=True),
            *score_inputs,
            prevent_initial_call='initial_duplicate',
        )
        def _load_score_tab(list_name, w_value, w_momentum, w_growth, holdings):
            from dashboards.figures import market_vs_asset as figs
            blank = figs.empty_figure()
            if not list_name:
                return [], [], 'No watchlist (is the database reachable?).', blank, None
            try:
                weights = score_weights(w_value, w_momentum, w_growth)
            except ValueError as exc:
                return [], [], f'Weights: {exc}', blank, None
            lists = score_lists(list_name, bool(holdings))
            try:
                _, view = _load_score(lists, weights)
            except Exception as exc:
                return [], [], f"Error scoring {', '.join(lists)}: {exc}", blank, None
            return (view['rows'], [_stat(k, v) for k, v in view['headline']], view['status'],
                    figs.score_contribution_figure(view['table'], SCORE_CHART_TOP), None)

        @app.callback(
            Output(self.cid('score-backtest'), 'children'),
            Input(self.cid('score-backtest-run'), 'n_clicks'),
            *[State(i.component_id, i.component_property) for i in score_inputs],
            prevent_initial_call=True,
        )
        def _run_score_backtest(n_clicks, list_name, w_value, w_momentum, w_growth, holdings):
            from price_models import valuation_score as vs
            if not n_clicks or not list_name:
                return None
            try:
                weights = score_weights(w_value, w_momentum, w_growth)
                data, _ = _load_score(score_lists(list_name, bool(holdings)), weights)
                res = vs.score_backtest(data, weights=weights, start='2020-01-01')
            except Exception as exc:
                return html.Div(f'Backtest failed: {exc}', style={'color': NEGATIVE})
            rows = backtest_rows(res)
            if not rows:
                return html.Div('Not enough history to backtest.', style={'color': TEXT_MUTED})
            cell = {'padding': '0.3rem 0.8rem', 'textAlign': 'right'}
            head = html.Tr([html.Th(c, style={**cell, 'color': TEXT_DIM}) for c in rows[0]])
            body = [html.Tr([html.Td(v, style={**cell, 'textAlign': 'left' if k == 'Signal'
                                               else 'right'}) for k, v in r.items()])
                    for r in rows]
            return html.Table([html.Thead(head), html.Tbody(body)],
                              style={'borderCollapse': 'collapse', 'fontSize': '13px'})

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
