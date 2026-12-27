"""Composite valuation score: one transparent attractiveness number per stock.

Design: ``project/design/valuation-model.md`` (decisions settled by bg on
2026-12-17). Three equally weighted pillars, each the mean of its factors'
cross-sectional percentile ranks (high = more attractive):

- **value**: fair-value ``upside``; cheapness vs peers (mean rank of the
  P/E, P/S, P/FCF and EV/Sales discounts to the leave-one-out peer median, real
  industry/sector groups only); cheapness vs the stock's own 5-year medians.
- **momentum**: 6-month and 1-year excess return over the equal-weight
  universe (the stock left out), as in ``market_comparison.relative_metrics``.
- **growth**: TTM revenue growth YoY, TTM EPS change YoY (scaled by |prior|, so
  a loss-to-profit swing ranks high), and FCF margin.

Missing data is never filled: a pillar averages the factors a stock has, and the
composite renormalises the weights over the pillars it has. A stock is scored
only with the value pillar and pillars worth ≥ ``MIN_WEIGHT_COVERAGE`` of the
weight; foreign filers without EDGAR data are left unscored. Stretch from the
200-day average and the fair-value band position are shown as entry context
and never change the score.

Same two layers as the neighbouring modules: ``load_universe`` reads (via the
cached ``market_comparison`` loaders), everything else is pure on a
``ComparisonData``. All fundamentals are point-in-time (``known_from``), so
``score_backtest`` is look-ahead-free.
"""
from __future__ import annotations

from typing import Iterable, Optional

import numpy as np
import pandas as pd

from price_models import backtest as bt
from price_models import fair_value as fv
from price_models import market_comparison as mc
from price_models import price_ranges as pr

#: Watchlists ranked together by default (bg, 2026-12-17: positions always appear).
DEFAULT_LISTS = ('core', 'holdings')
#: Pillar → its factors, in display order.
PILLARS = {
    'value': ('upside', 'cheap_vs_peers', 'cheap_vs_history'),
    'momentum': ('excess_6m', 'excess_1y'),
    'growth': ('revenue_growth', 'eps_growth', 'fcf_margin'),
}
FACTORS = tuple(f for fs in PILLARS.values() for f in fs)
#: Equal thirds (bg, 2026-12-17). Any positive numbers work; they're normalised.
DEFAULT_WEIGHTS = {'value': 1.0, 'momentum': 1.0, 'growth': 1.0}
#: A stock needs pillars worth at least this share of the total weight ...
MIN_WEIGHT_COVERAGE = 0.6
#: ... including these pillars, or it is left unscored.
REQUIRED_PILLARS = ('value',)
#: Multiples compared with peers and with the stock's own history.
VALUE_MULTIPLES = ('pe', 'ps', 'pfcf', 'ev_sales')
#: Excess-return windows for momentum (keys of ``market_comparison.WINDOWS``).
MOMENTUM_WINDOWS = ('6m', '1y')
#: A prior-year TTM row matches if it ended 365 ± this many days earlier.
GROWTH_MATCH_DAYS = 45
#: Entry context from the 200-day stretch percentile (own 5-year history).
STRETCH_WINDOW = 200
STRETCHED_AT, PULLED_BACK_AT = 0.8, 0.2

#: Raw inputs behind the factors, per stock.
RAW_COLUMNS = (['upside']
               + [f'{m}_vs_peers' for m in VALUE_MULTIPLES]
               + [f'{m}_vs_history' for m in VALUE_MULTIPLES]
               + [f'excess_{w}' for w in MOMENTUM_WINDOWS]
               + ['revenue_growth', 'eps_growth', 'fcf_margin'])
SCORE_COLUMNS = (
    ['symbol', 'name', 'lists', 'as_of', 'score', 'score_rank', 'coverage']
    + [f'{p}_score' for p in PILLARS]
    + [f'{p}_points' for p in PILLARS]
    + [f'{f}_rank' for f in FACTORS]
    + RAW_COLUMNS
    + ['price', 'peer_level', 'band_position', f'stretch_{STRETCH_WINDOW}',
       f'stretch_{STRETCH_WINDOW}_percentile', 'entry']
)


# ============================================================
# Loading
# ============================================================
#: tuple(lists) -> (the per-list ComparisonData objects, combined ComparisonData)
_UNIVERSES: dict = {}


def load_universe(conn, lists: Iterable[str] = DEFAULT_LISTS) -> mc.ComparisonData:
    """``ComparisonData`` for the union of ``lists`` (each loaded through the
    15-minute ``market_comparison`` cache); ``members.lists`` says which.

    The combined object is reused while every per-list load is still the
    cached one, so its computed panels survive between dashboard callbacks.
    """
    lists = list(dict.fromkeys(lists))
    datas = [mc.load_comparison_data(conn, name) for name in lists]
    if len(datas) == 1:
        d = datas[0]
        if 'lists' not in d.members.columns:
            d.members['lists'] = d.list_name
        return d
    key = tuple(lists)
    cached = _UNIVERSES.get(key)
    # compare by identity, holding the objects so an id can't be recycled
    if cached is not None and all(a is b for a, b in zip(cached[0], datas)):
        return cached[1]
    combined = mc.combine_comparison_data(datas)
    _UNIVERSES[key] = (tuple(datas), combined)
    return combined


def normalise_weights(weights: Optional[dict] = None) -> dict:
    """Pillar weights summing to 1. Unknown pillars or non-positive totals raise."""
    w = dict(DEFAULT_WEIGHTS if weights is None else weights)
    unknown = set(w) - set(PILLARS)
    if unknown:
        raise ValueError(f'unknown pillar(s) {sorted(unknown)}; expected {list(PILLARS)}')
    w = {p: float(w.get(p, 0.0)) for p in PILLARS}
    if any(v < 0 for v in w.values()) or sum(w.values()) <= 0:
        raise ValueError(f'weights must be non-negative with a positive total, got {w}')
    total = sum(w.values())
    return {p: v / total for p, v in w.items()}


# ============================================================
# Growth & quality inputs (point-in-time per period)
# ============================================================
GROWTH_TABLE_COLUMNS = ['symbol', 'period_end', 'known_from',
                        'revenue_growth', 'eps_growth', 'fcf_margin']


def scaled_change(cur, prior) -> float:
    """(cur − prior) ÷ |prior|: keeps the sign right when prior is negative."""
    if pd.isna(cur) or pd.isna(prior) or prior == 0:
        return float('nan')
    return float((cur - prior) / abs(prior))


def growth_table(fundamentals: pd.DataFrame,
                 match_days: int = GROWTH_MATCH_DAYS) -> pd.DataFrame:
    """Per stock and period end: TTM revenue growth YoY, TTM EPS change YoY and
    FCF margin, with the period's ``known_from``.

    Built on ``market_comparison.ttm_table`` (drifting EDGAR quarter labels,
    YTD cash flow and split-basis share counts are handled there). The prior
    year is the TTM row ending closest to 365 days earlier, within
    ``match_days``. Revenue growth and FCF margin need positive revenue (banks
    and insurers without one get NaN); EPS is TTM net income ÷ cleaned shares.
    """
    t = mc.ttm_table(fundamentals)
    if t.empty:
        return pd.DataFrame(columns=GROWTH_TABLE_COLUMNS)
    rows = []
    for sym, g in t.groupby('symbol'):
        g = g.sort_values('period_end').reset_index(drop=True)
        eps = g['net_income'] / g['shares_outstanding'].where(g['shares_outstanding'] > 0)
        for i, r in g.iterrows():
            gap = (r['period_end'] - g['period_end']).dt.days - 365
            near = gap.abs()[gap.abs() <= match_days]
            j = near.idxmin() if not near.empty else None
            rev = r['revenue']
            now_rev, prev_rev = mc.growth_pair(g, 'revenue', i, j)
            rows.append({
                'symbol': sym, 'period_end': r['period_end'], 'known_from': r['known_from'],
                'revenue_growth': (now_rev / prev_rev - 1.0
                                   if pd.notna(now_rev) and pd.notna(prev_rev) and prev_rev > 0
                                   else np.nan),
                'eps_growth': scaled_change(eps.iat[i], eps.iat[j]) if j is not None else np.nan,
                'fcf_margin': (r['free_cash_flow'] / rev
                               if pd.notna(rev) and rev > 0 else np.nan),
            })
    return pd.DataFrame(rows, columns=GROWTH_TABLE_COLUMNS)


# ============================================================
# Factor panels (date × symbol)
# ============================================================
def loo_universe_returns(returns: pd.DataFrame) -> pd.DataFrame:
    """Each stock's leave-one-out equal-weight universe return, per day.

    The same numbers as ``universe_returns(..., exclude=[sym])`` for every
    symbol at once: (day's sum − own) ÷ (day's count − own present).
    """
    total = returns.sum(axis=1, min_count=1)
    count = returns.notna().sum(axis=1)
    num = (-returns.fillna(0.0)).add(total, axis=0)
    den = (-returns.notna().astype(int)).add(count, axis=0)
    return num / den.where(den > 0)


def window_returns(returns: pd.DataFrame, as_of, offset: pd.DateOffset,
                   tolerance_days: int = mc.WINDOW_TOLERANCE_DAYS) -> pd.Series:
    """Compound return over ``(as_of − offset, as_of]`` for every column; NaN
    under the same coverage rules as ``market_comparison.window_return``."""
    as_of = pd.Timestamp(as_of)
    start = as_of - offset
    tol = pd.Timedelta(days=tolerance_days)
    r = returns.loc[(returns.index > start) & (returns.index <= as_of)]
    growth = (1.0 + r).prod(skipna=True) - 1.0
    first = returns.apply(lambda c: c.first_valid_index())
    last = r.apply(lambda c: c.last_valid_index())
    ok = (first.notna() & last.notna()
          & (pd.to_datetime(first) <= start + tol) & (pd.to_datetime(last) >= as_of - tol))
    return growth.where(ok)


def momentum_factors(data: mc.ComparisonData, as_of) -> pd.DataFrame:
    """``excess_<w>`` per stock on ``as_of``: own window return minus the
    leave-one-out universe's (matches ``relative_metrics(benchmark='universe')``)."""
    rets = data.returns.loc[:as_of]
    loo = loo_universe_returns(rets)
    out = {}
    for w in MOMENTUM_WINDOWS:
        off = mc.WINDOWS[w]
        out[f'excess_{w}'] = window_returns(rets, as_of, off) - window_returns(loo, as_of, off)
    return pd.DataFrame(out)


def value_panels(data: mc.ComparisonData,
                 peer_groups: Optional[pd.DataFrame] = None) -> dict:
    """Daily ``upside``, ``<m>_vs_peers`` and ``<m>_vs_history`` panels. Cached.

    ``vs_peers`` = multiple ÷ leave-one-out peer median − 1, kept only for
    stocks whose peer group is a real industry or sector (as fair value does);
    ``vs_history`` = multiple ÷ own trailing 5-year median − 1. Negative =
    cheaper.
    """
    key = 'valuation_score_value'
    if key in data._cache:
        return data._cache[key]
    panels = mc.multiples_panels(data)
    if peer_groups is None:
        peer_groups = mc.resolve_peer_groups(data.tags, data.prices.columns)
    real = set(peer_groups.loc[peer_groups['level'].isin(fv.PEER_REFERENCE_LEVELS), 'symbol'])
    out = {'upside': fv.fair_value_panels(data, peer_groups)['upside']}
    for m in VALUE_MULTIPLES:
        cur = panels[m]
        peer = fv.peer_median_panel(cur, peer_groups)
        peer.loc[:, ~peer.columns.isin(real)] = np.nan
        out[f'{m}_vs_peers'] = cur / peer - 1.0
        out[f'{m}_vs_history'] = cur / fv.history_median_panel(cur) - 1.0
    data._cache[key] = out
    return out


def growth_panels(data: mc.ComparisonData) -> dict:
    """Daily point-in-time ``revenue_growth`` / ``eps_growth`` / ``fcf_margin``. Cached."""
    key = 'valuation_score_growth'
    if key in data._cache:
        return data._cache[key]
    table = growth_table(data.fundamentals)
    dates, syms = data.prices.index, data.prices.columns
    out = {c: mc.asof_panel(table, c, dates, syms, mc.MAX_FUNDAMENTAL_AGE_DAYS)[0]
           for c in ('revenue_growth', 'eps_growth', 'fcf_margin')}
    data._cache[key] = out
    return out


def raw_factors(data: mc.ComparisonData, as_of) -> pd.DataFrame:
    """``RAW_COLUMNS`` per stock on the trading day at or before ``as_of``."""
    idx = data.prices.index
    day = idx[idx <= pd.Timestamp(as_of)].max()
    syms = data.prices.columns
    vals = {**value_panels(data), **growth_panels(data)}
    raw = pd.DataFrame({k: v.loc[day].reindex(syms) for k, v in vals.items()}, index=syms)
    raw = raw.join(momentum_factors(data, day))
    raw = raw.apply(pd.to_numeric, errors='coerce').replace([np.inf, -np.inf], np.nan)
    return raw[RAW_COLUMNS]


# ============================================================
# Ranking and combining (pure on one date's cross-section)
# ============================================================
def _rank(s: pd.Series) -> pd.Series:
    return mc.percentile_rank(s)


def factor_ranks(raw: pd.DataFrame) -> pd.DataFrame:
    """Percentile rank in (0, 1] per factor, oriented so high = attractive.

    The cheapness factors first rank each multiple's discount separately
    (lower multiple vs reference = better), average the ranks a stock has,
    then rank that average, so one extreme ratio can't dominate.
    """
    out = pd.DataFrame(index=raw.index)
    out['upside'] = _rank(raw['upside'])
    for ref in ('peers', 'history'):
        per = pd.DataFrame({m: _rank(-raw[f'{m}_vs_{ref}']) for m in VALUE_MULTIPLES})
        out[f'cheap_vs_{ref}'] = _rank(per.mean(axis=1, skipna=True))
    for w in MOMENTUM_WINDOWS:
        out[f'excess_{w}'] = _rank(raw[f'excess_{w}'])
    for c in ('revenue_growth', 'eps_growth', 'fcf_margin'):
        out[c] = _rank(raw[c])
    return out[list(FACTORS)]


def combine(ranks: pd.DataFrame, weights: Optional[dict] = None,
            min_coverage: float = MIN_WEIGHT_COVERAGE,
            required: Iterable[str] = REQUIRED_PILLARS) -> pd.DataFrame:
    """Pillar scores, the composite and each pillar's contribution.

    Returns per stock: ``<pillar>_score`` (mean factor rank, 0–1),
    ``<pillar>_points`` (renormalised weight × pillar score × 100; they sum to
    ``score``), ``score`` (0–100, NaN when unscored), ``score_rank`` (1 = best)
    and ``coverage`` (``full``, ``no <pillars>`` or ``unscored: …``).
    """
    w = normalise_weights(weights)
    required = tuple(required)
    out = pd.DataFrame(index=ranks.index)
    for p, fs in PILLARS.items():
        out[f'{p}_score'] = ranks[list(fs)].mean(axis=1, skipna=True)
    present = out[[f'{p}_score' for p in PILLARS]].notna()
    present.columns = list(PILLARS)
    wsum = sum(present[p] * w[p] for p in PILLARS)
    has_required = present[list(required)].all(axis=1) if required else True
    scored = (wsum >= min_coverage - 1e-12) & has_required & (wsum > 0)
    for p in PILLARS:
        pts = (w[p] / wsum.where(wsum > 0)) * out[f'{p}_score'] * 100.0
        # missing pillar on a scored stock contributes 0; unscored stocks get NaN
        out[f'{p}_points'] = pts.fillna(0.0).where(scored)
    out['score'] = sum(out[f'{p}_points'].fillna(0.0) for p in PILLARS).where(scored)
    out['score_rank'] = out['score'].rank(ascending=False, method='min')

    def label(sym):
        missing = [p for p in PILLARS if not present.at[sym, p]]
        if not scored.at[sym]:
            lacking = [p for p in required if p in missing]
            if lacking:
                return f"unscored: no {', '.join(lacking)}"
            return f'unscored: {wsum.at[sym]:.0%} of weight'
        return 'full' if not missing else f"no {', '.join(missing)}"

    out['coverage'] = [label(s) for s in out.index]
    return out


def entry_label(percentile) -> Optional[str]:
    """``stretched`` / ``normal`` / ``pulled back`` from the stretch percentile."""
    if pd.isna(percentile):
        return None
    if percentile >= STRETCHED_AT:
        return 'stretched'
    if percentile <= PULLED_BACK_AT:
        return 'pulled back'
    return 'normal'


# ============================================================
# Public tables
# ============================================================
def score_table(data: mc.ComparisonData, weights: Optional[dict] = None,
                as_of=None) -> pd.DataFrame:
    """One row per stock (``SCORE_COLUMNS``), best score first, unscored last.

    ``as_of`` defaults to the latest close in the data.
    """
    idx = data.prices.index
    if len(idx) == 0:
        return pd.DataFrame(columns=SCORE_COLUMNS)
    day = idx[idx <= pd.Timestamp(as_of)].max() if as_of is not None else idx.max()
    raw = raw_factors(data, day)
    ranks = factor_ranks(raw)
    scores = combine(ranks, weights)
    table = scores.join(ranks.add_suffix('_rank')).join(raw)
    table.index.name = 'symbol'
    table = table.reset_index()
    table['as_of'] = day

    peer_groups = mc.resolve_peer_groups(data.tags, data.prices.columns).set_index('symbol')
    band = fv.fair_value_panels(data)
    zcol, pcol = f'stretch_{STRETCH_WINDOW}', f'stretch_{STRETCH_WINDOW}_percentile'
    ctx = []
    for sym in table['symbol']:
        price = data.prices.at[day, sym]
        z = pr.stretch(data.prices[sym].loc[:day], STRETCH_WINDOW)
        zv = float(z.loc[day]) if day in z.index and pd.notna(z.loc[day]) else np.nan
        pct = pr.stretch_percentile(z, day) if pd.notna(zv) else np.nan
        ctx.append({
            'symbol': sym, 'price': price,
            'peer_level': peer_groups.at[sym, 'level'] if sym in peer_groups.index else None,
            'band_position': fv.band_position(price, band['low'].at[day, sym],
                                              band['high'].at[day, sym]),
            zcol: zv, pcol: pct, 'entry': entry_label(pct),
        })
    table = table.merge(pd.DataFrame(ctx), on='symbol', how='left')
    m = data.members.set_index('symbol')
    table['name'] = table['symbol'].map(m['name']) if 'name' in m else None
    table['lists'] = table['symbol'].map(m['lists']) if 'lists' in m else data.list_name
    table = table.sort_values(['score', 'symbol'], ascending=[False, True],
                              na_position='last', ignore_index=True)
    return table[SCORE_COLUMNS]


def score_panels(data: mc.ComparisonData, dates=None,
                 weights: Optional[dict] = None) -> dict:
    """Point-in-time ``score`` and ``<pillar>_score`` panels (date × symbol).

    ``dates`` default to every month-end in the price history. Each date uses
    only data known on it, so these feed ``score_backtest`` directly.
    """
    dates = bt.month_ends(data.prices.index) if dates is None else pd.DatetimeIndex(dates)
    keys = ['score'] + [f'{p}_score' for p in PILLARS]
    rows = {k: {} for k in keys}
    for day in dates:
        scores = combine(factor_ranks(raw_factors(data, day)), weights)
        for k in keys:
            rows[k][day] = scores[k]
    return {k: pd.DataFrame(v).T.reindex(columns=data.prices.columns).astype(float)
            for k, v in rows.items()}


def score_backtest(data: mc.ComparisonData, horizons: Iterable[int] = (21, 63, 126),
                   weights: Optional[dict] = None, start=None, end=None,
                   buckets: int = bt.BUCKETS,
                   min_stocks: int = bt.MIN_STOCKS_PER_DATE) -> pd.DataFrame:
    """Month-end rank backtest of the composite and each pillar (design D6).

    One row per (signal, horizon) with the ``rank_backtest`` summary: dates,
    mean IC, its t-statistic, share of positive ICs and the mean top-minus-
    bottom bucket spread. Reported, never used to tune the weights.
    """
    panels = score_panels(data, bt.month_ends(data.prices.index, start, end), weights)
    rows = []
    for name, panel in panels.items():
        for h in horizons:
            s = bt.rank_backtest(panel, data.prices, horizon_bars=h, buckets=buckets,
                                 start=start, end=end, min_stocks=min_stocks,
                                 signal_name=name)['summary']
            rows.append({'signal': name, 'horizon_bars': h, **s})
    return pd.DataFrame(rows)
