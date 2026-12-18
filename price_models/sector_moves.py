"""Sector moves: which sectors moved, by how much, and how much of the move each explains.

The model behind the Sector movement dashboard view (Cycle 6). It reads the
same ``market_comparison.ComparisonData`` as the other price models: members'
daily closes, the ``sector`` tags (``stock_tags``), shares for cap weights, and
the SPDR sector ETFs in the ``benchmarks`` watchlist
(``market_comparison.SECTOR_ETFS``). Everything here is a pure function on that
data; no DB access.

**Period returns** (``PERIODS``: 1d, 1w, 1m, 3m, YTD, 1y) use
``market_comparison.window_return``: the compound return over
``(start, as_of]``, NaN when a stock's history doesn't cover the window.

**Sector return and contribution** treat each period as buy-and-hold from its
start. Each member with a period return gets a weight fixed at the start:
``equal`` (1/N) or ``cap`` (market cap on the last day at or before the start;
members with no known cap are left out). Then

- the sector return is the weighted mean of its members' period returns;
- the sector weight is its members' share of the total weight;
- the **contribution** is weight × sector return, so the contributions add up
  exactly to the universe's buy-and-hold return over the period
  (``.attrs['universe_return']``).

That universe figure differs slightly from compounding the daily-rebalanced
``universe_returns`` index, which drifts away from fixed weights. ``median``
gives each sector's median member return, but medians don't add up, so its
weights and contributions are NaN.

A stock with several sector tags counts in the alphabetically first one; an
untagged stock goes under ``UNTAGGED``. Sectors with fewer than
``MIN_SECTOR_MEMBERS`` members are flagged ``small``, never hidden (prod has
one energy stock and two real-estate ones).
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from price_models import market_comparison as mc

#: Period label -> how far back its window starts (``None``: special-cased).
PERIODS = {
    '1d': None,                       # the previous trading day in the data
    '1w': pd.DateOffset(weeks=1),
    '1m': pd.DateOffset(months=1),
    '3m': pd.DateOffset(months=3),
    'ytd': None,                      # the previous year's 31 December
    '1y': pd.DateOffset(years=1),
}
DEFAULT_PERIOD = '1m'
#: Weighting methods. ``median`` has no additive contribution (see module doc).
METHODS = ('equal', 'cap', 'median')
#: Sectors with fewer members than this are flagged ``small``.
MIN_SECTOR_MEMBERS = 3
#: Sector label for stocks with no ``sector`` tag.
UNTAGGED = 'untagged'

SECTOR_COLUMNS = [
    'sector', 'etf', 'members', 'n_returns', 'n_weighted', 'return', 'weight', 'contribution',
    'breadth', 'best', 'best_return', 'worst', 'worst_return', 'etf_return',
    'vs_etf', 'small',
]
MEMBER_COLUMNS = ['symbol', 'name', 'sector', 'return', 'weight', 'contribution']


def _as_of(data: mc.ComparisonData, as_of) -> pd.Timestamp:
    return pd.Timestamp(as_of) if as_of is not None else data.prices.index.max()


def period_start(period: str, as_of, index: Optional[pd.DatetimeIndex] = None) -> pd.Timestamp:
    """Start of ``period``'s window ``(start, as_of]``.

    ``1d`` needs ``index`` (the trading days in the data): its start is the last
    day before ``as_of``. ``ytd`` starts on the previous year's 31 December, so
    the base is the last close of that year.
    """
    if period not in PERIODS:
        raise ValueError(f"period must be one of {tuple(PERIODS)}, got {period!r}")
    as_of = pd.Timestamp(as_of)
    if period == '1d':
        if index is None:
            raise ValueError("period '1d' needs the trading-day index")
        earlier = index[index < as_of]
        return earlier.max() if len(earlier) else as_of - pd.Timedelta(days=1)
    if period == 'ytd':
        return pd.Timestamp(year=as_of.year - 1, month=12, day=31)
    return as_of - PERIODS[period]


def stock_sectors(tags: pd.DataFrame, symbols) -> pd.Series:
    """``symbol -> sector`` for ``symbols``; ``UNTAGGED`` when there's no tag.

    A stock with several sector tags takes the alphabetically first.
    """
    symbols = list(symbols)
    out = pd.Series(UNTAGGED, index=pd.Index(symbols, name='symbol'), name='sector',
                    dtype=object)
    if tags is None or tags.empty or 'category' not in tags.columns:
        return out
    t = tags[(tags['category'] == 'sector') & tags['symbol'].isin(symbols)]
    first = t.sort_values('tag').drop_duplicates('symbol').set_index('symbol')['tag']
    out.loc[first.index] = first
    return out


def period_returns(returns: pd.DataFrame, period: str, as_of,
                   index: Optional[pd.DatetimeIndex] = None) -> pd.Series:
    """Each column's compound return over ``period`` ending ``as_of`` (NaN when
    its history doesn't cover the window)."""
    as_of = pd.Timestamp(as_of)
    idx = index if index is not None else returns.index
    start = period_start(period, as_of, idx)
    r = returns.loc[:as_of]
    return pd.Series({c: mc.window_return(r[c], start, as_of) for c in r.columns},
                     dtype=float, name=period)


def start_weights(data: mc.ComparisonData, symbols, start, method: str) -> pd.Series:
    """Weights fixed at the window start, normalised over ``symbols``.

    ``equal``: 1/N. ``cap``: market cap on the last day at or before ``start``
    (NaN, so left out, when unknown). ``median``: NaN (no additive weights).
    """
    symbols = list(symbols)
    if method not in METHODS:
        raise ValueError(f"method must be one of {METHODS}, got {method!r}")
    if not symbols:
        return pd.Series(dtype=float)
    if method == 'median':
        return pd.Series(np.nan, index=symbols, dtype=float)
    if method == 'equal':
        return pd.Series(1.0 / len(symbols), index=symbols, dtype=float)
    caps = mc._caps_for(data, 'cap')
    caps = caps.loc[:pd.Timestamp(start)]
    if caps.empty:
        return pd.Series(np.nan, index=symbols, dtype=float)
    w = caps.ffill().iloc[-1].reindex(symbols).astype(float)
    w = w.where(w > 0)
    total = w.sum(min_count=1)
    return w / total if pd.notna(total) and total > 0 else w * np.nan


def member_moves(data: mc.ComparisonData, period: str = DEFAULT_PERIOD,
                 method: str = 'equal', as_of=None) -> pd.DataFrame:
    """One row per member (``MEMBER_COLUMNS``): period return, start weight and
    contribution to the universe's buy-and-hold return."""
    as_of = _as_of(data, as_of)
    rets = period_returns(data.returns, period, as_of, data.prices.index)
    start = period_start(period, as_of, data.prices.index)
    have = rets.dropna()
    w = start_weights(data, have.index, start, method)
    df = pd.DataFrame({'symbol': rets.index, 'return': rets.values})
    df['sector'] = stock_sectors(data.tags, df['symbol']).values
    df['weight'] = df['symbol'].map(w).astype(float)
    df['contribution'] = df['weight'] * df['return']
    names = data.members.set_index('symbol')['name'] if 'name' in data.members else {}
    df['name'] = df['symbol'].map(names)
    out = df[MEMBER_COLUMNS].sort_values(['sector', 'return'], ascending=[True, False],
                                         na_position='last', ignore_index=True)
    out.attrs.update(period=period, method=method, as_of=as_of, start=start)
    return out


def _etf_return(data: mc.ComparisonData, etf: Optional[str], period: str, as_of) -> float:
    prices = data.benchmark_prices
    if not etf or etf not in prices.columns:
        return float('nan')
    r = mc.daily_returns(prices[[etf]])[etf].loc[:as_of]
    start = period_start(period, as_of, data.prices.index)
    return mc.window_return(r, start, as_of)


def sector_table(data: mc.ComparisonData, period: str = DEFAULT_PERIOD,
                 method: str = 'equal', as_of=None) -> pd.DataFrame:
    """One row per sector (``SECTOR_COLUMNS``) for ``period`` ending ``as_of``.

    ``return`` is the weighted member return (median for ``median``),
    ``n_weighted`` counts the members that carry a weight (in ``cap``, those
    with a known market cap; foreign filers have none).
    ``contribution`` = ``weight`` × ``return`` and sums to
    ``.attrs['universe_return']``. ``breadth`` is the share of members with a
    return that went up. ``etf_return`` is the sector's SPDR ETF over the same
    window (NaN until its history is stored) and ``vs_etf`` our sector minus it.
    Sorted by contribution (by return for ``median``).
    """
    moves = member_moves(data, period, method, as_of)
    as_of = moves.attrs['as_of']
    rows = []
    for sector, g in moves.groupby('sector', sort=True):
        have = g.dropna(subset=['return'])
        etf = mc.SECTOR_ETFS.get(sector)
        if have.empty:
            ret = weight = contrib = breadth = np.nan
            n_weighted = 0
            best = worst = None
            best_r = worst_r = np.nan
        else:
            if method == 'median':
                ret = float(have['return'].median())
                weight = contrib = np.nan
                n_weighted = np.nan
            else:
                wh = have.dropna(subset=['weight'])
                n_weighted = len(wh)
                weight = float(wh['weight'].sum()) if not wh.empty else np.nan
                ret = (float((wh['weight'] * wh['return']).sum() / weight)
                       if not wh.empty and weight > 0 else np.nan)
                contrib = float(wh['contribution'].sum()) if not wh.empty else np.nan
            breadth = float((have['return'] > 0).mean())
            top = have.loc[have['return'].idxmax()]
            bottom = have.loc[have['return'].idxmin()]
            best, best_r = top['symbol'], float(top['return'])
            worst, worst_r = bottom['symbol'], float(bottom['return'])
        etf_r = _etf_return(data, etf, period, as_of)
        rows.append({
            'sector': sector, 'etf': etf, 'members': len(g), 'n_returns': len(have),
            'n_weighted': n_weighted,
            'return': ret, 'weight': weight, 'contribution': contrib,
            'breadth': breadth, 'best': best, 'best_return': best_r,
            'worst': worst, 'worst_return': worst_r, 'etf_return': etf_r,
            'vs_etf': ret - etf_r, 'small': len(g) < MIN_SECTOR_MEMBERS,
        })
    out = pd.DataFrame(rows, columns=SECTOR_COLUMNS)
    key = 'return' if method == 'median' else 'contribution'
    out = out.sort_values(key, ascending=False, na_position='last', ignore_index=True)
    universe = (float(out['contribution'].sum(min_count=1))
                if method != 'median' else float(moves['return'].median()))
    out.attrs.update(period=period, method=method, as_of=as_of,
                     start=moves.attrs['start'], universe_return=universe)
    return out


def sector_period_matrix(data: mc.ComparisonData, method: str = 'equal',
                         as_of=None, periods=tuple(PERIODS)) -> pd.DataFrame:
    """Sector × period returns, for the heatmap. Includes a ``universe`` row."""
    cols = {}
    universe = {}
    for p in periods:
        t = sector_table(data, p, method, as_of)
        cols[p] = t.set_index('sector')['return']
        universe[p] = t.attrs['universe_return']
    out = pd.DataFrame(cols)
    out.loc['universe'] = pd.Series(universe)
    out.index.name = 'sector'
    return out


def sector_index_lines(data: mc.ComparisonData, method: str = 'equal',
                       start=None, end=None, etfs: bool = False) -> pd.DataFrame:
    """Daily index lines (base 100 at the window start), date × sector.

    ``etfs=False``: our members' daily-rebalanced average per sector
    (``market_comparison.average_returns``; ``cap`` uses the previous day's
    caps), plus ``universe``. ``etfs=True``: the stored SPDR sector ETFs,
    labelled by sector, plus ``SPY`` as ``market``.
    """
    if etfs:
        prices = data.benchmark_prices
        r = mc.daily_returns(prices) if not prices.empty else pd.DataFrame()
        cols = {sector: r[etf] for sector, etf in mc.SECTOR_ETFS.items() if etf in r.columns}
        if 'SPY' in r.columns:
            cols['market'] = r['SPY']
        returns = pd.DataFrame(cols)
    else:
        caps = mc._caps_for(data, method) if method == 'cap' else None
        avg_method = 'equal' if method not in mc.METHODS else method
        sectors = stock_sectors(data.tags, data.returns.columns)
        cols = {}
        for sector, members in sectors.groupby(sectors):
            cols[sector] = mc.average_returns(data.returns[list(members.index)],
                                              method=avg_method, caps=caps)
        cols['universe'] = mc.average_returns(data.returns, method=avg_method, caps=caps)
        returns = pd.DataFrame(cols)
    if returns.empty:
        return returns
    returns = returns.sort_index()
    if start is not None:
        returns = returns.loc[returns.index >= pd.Timestamp(start)]
    if end is not None:
        returns = returns.loc[returns.index <= pd.Timestamp(end)]
    return pd.DataFrame({c: mc.index_from_returns(returns[c]) for c in returns.columns},
                        index=returns.index)
