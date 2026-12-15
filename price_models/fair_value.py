"""Fair-value price model from the financials (read-only).

Turns the point-in-time valuation multiples in ``market_comparison`` into an
implied fair price **band** per stock per day. Design:
``project/design/price-models.md`` (D5: peer and own-history multiples only,
the DCF deferred).

Six methods, each an implied price = today's price × reference multiple ÷
today's multiple (the same as reference multiple × the stock's own TTM
figure per share):

- ``<m>_peers``: the stock's peer-group median multiple (leave-one-out, D2).
- ``<m>_history``: the stock's own trailing 5-year median multiple (mean
  reversion), using only values known on each day.

for ``m`` in P/E, P/S and P/FCF. A method is skipped on a day when the stock's
multiple or the reference is missing (losses, no peers, short history). The
band is the interquartile range of the valid methods, its mid their median,
and it needs at least ``MIN_METHODS`` of them.

Everything is built from data known on each day, so the history can be
backtested: ``fair_value_backtest`` asks whether a bigger discount to fair
value was followed by better returns than the rest of the universe. Forward
returns use a **bar-count** look-ahead on the daily panel, consistent with
``Asset.get_offset_growth``.

Read the output as one input among several, for a long-only book: a large
"upside" can also mean the financials or the stored price are wrong (see
``market_comparison.suspect_moves``).
"""
from __future__ import annotations

import warnings
from typing import Optional

import numpy as np
import pandas as pd

from price_models import market_comparison as mc
#: Multiples turned into implied prices (P/B and EV/Sales are not: book value
#: says little for most of this universe, and EV needs debt the data often lacks).
FV_MULTIPLES = ('pe', 'ps', 'pfcf')
#: Reference kinds per multiple.
REFERENCES = ('peers', 'history')
METHODS = tuple(f'{m}_{r}' for m in FV_MULTIPLES for r in REFERENCES)
#: A band needs at least this many valid methods ...
MIN_METHODS = 2
#: ... drawn from at least this many different multiples, so a loss-maker
#: valued on P/S alone gets no band rather than a falsely precise one.
MIN_MULTIPLES = 2
#: Peer references are only used for these peer-group levels: a stock whose
#: peer group fell back to the whole universe (e.g. AAL, F) has no real peers,
#: and an airline's P/S against pharma and tech says nothing.
PEER_REFERENCE_LEVELS = ('industry', 'sector')
#: Own-history reference: trailing window and minimum daily values.
HISTORY_WINDOW = f'{int(365.25 * mc.HISTORY_YEARS)}D'
#: Band position labels.
BELOW, INSIDE, ABOVE = 'below', 'inside', 'above'


# ============================================================
# Reference multiples
# ============================================================
def peer_median_panel(panel: pd.DataFrame, peer_groups: pd.DataFrame,
                      min_values: int = mc.MIN_PEER_VALUES) -> pd.DataFrame:
    """Each stock's leave-one-out peer median of a multiple, per day."""
    out = {}
    for sym, peers in zip(peer_groups['symbol'], peer_groups['peers']):
        if sym not in panel.columns:
            continue
        cols = [p for p in peers if p in panel.columns]
        sub = panel[cols]
        out[sym] = sub.median(axis=1).where(sub.notna().sum(axis=1) >= min_values)
    return pd.DataFrame(out, index=panel.index).reindex(columns=panel.columns)


def history_median_panel(panel: pd.DataFrame, window: str = HISTORY_WINDOW,
                         min_values: int = mc.MIN_HISTORY_DAYS) -> pd.DataFrame:
    """Each stock's trailing median of its own multiple (past values only)."""
    return panel.rolling(window, min_periods=min_values).median()


# ============================================================
# Implied prices and the band
# ============================================================
def implied_price_panels(data: mc.ComparisonData,
                         peer_groups: Optional[pd.DataFrame] = None) -> dict:
    """Implied price per method (``METHODS``), each date × symbol. Cached."""
    key = 'fair_value_methods'
    if key in data._cache:
        return data._cache[key]
    panels = mc.multiples_panels(data)
    if peer_groups is None:
        peer_groups = mc.resolve_peer_groups(data.tags, data.prices.columns)
    price = data.prices
    real_peers = set(peer_groups.loc[peer_groups['level'].isin(PEER_REFERENCE_LEVELS),
                                     'symbol'])
    out = {}
    for m in FV_MULTIPLES:
        cur = panels[m]
        peer_ref = peer_median_panel(cur, peer_groups)
        peer_ref.loc[:, ~peer_ref.columns.isin(real_peers)] = np.nan
        refs = {'peers': peer_ref, 'history': history_median_panel(cur)}
        for r, ref in refs.items():
            out[f'{m}_{r}'] = price * ref / cur
    data._cache[key] = out
    return out


def _multiple_of(method: str) -> str:
    """``'pe_peers'`` → ``'pe'``."""
    return method.rsplit('_', 1)[0]


def band_from_methods(methods: dict, min_methods: int = MIN_METHODS,
                      min_multiples: int = MIN_MULTIPLES) -> dict:
    """Combine method panels into ``low`` / ``mid`` / ``high`` / ``n_methods``.

    Per cell: the 25th, 50th and 75th percentiles of the valid (finite,
    positive) implied prices; NaN when fewer than ``min_methods`` are valid
    or they come from fewer than ``min_multiples`` different multiples
    (method names are ``<multiple>_<reference>``).
    """
    names = list(methods)
    first = methods[names[0]]
    cube = np.stack([methods[n].reindex_like(first).to_numpy(dtype=float) for n in names])
    cube = np.where(np.isfinite(cube) & (cube > 0), cube, np.nan)
    valid = ~np.isnan(cube)
    n = np.sum(valid, axis=0)
    multiples = sorted({_multiple_of(n_) for n_ in names})
    n_multiples = sum(
        np.any(valid[[i for i, n_ in enumerate(names) if _multiple_of(n_) == m]], axis=0)
        for m in multiples)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', RuntimeWarning)   # all-NaN cells
        q = np.nanquantile(cube, [0.25, 0.5, 0.75], axis=0)
    enough = (n >= min_methods) & (n_multiples >= min_multiples)
    frame = lambda a: pd.DataFrame(np.where(enough, a, np.nan),  # noqa: E731
                                   index=first.index, columns=first.columns)
    return {'low': frame(q[0]), 'mid': frame(q[1]), 'high': frame(q[2]),
            'n_methods': pd.DataFrame(n, index=first.index, columns=first.columns)}


def fair_value_panels(data: mc.ComparisonData,
                      peer_groups: Optional[pd.DataFrame] = None) -> dict:
    """Daily fair-value band (date × symbol), cached on ``data``.

    Keys: ``low``, ``mid``, ``high``, ``n_methods``, ``upside`` (mid ÷ price
    − 1; positive = the price is below fair value), and each method's
    implied price under its own name.
    """
    key = 'fair_value'
    if key in data._cache:
        return data._cache[key]
    methods = implied_price_panels(data, peer_groups)
    band = band_from_methods(methods)
    band['upside'] = band['mid'] / data.prices - 1.0
    band.update(methods)
    data._cache[key] = band
    return band


FAIR_VALUE_COLUMNS = (
    ['symbol', 'as_of', 'price', 'fv_low', 'fv_mid', 'fv_high', 'upside',
     'band_position', 'n_methods', 'methods']
    + [f'fv_{m}' for m in METHODS]
    + ['peer_group', 'fundamentals_age_days']
)


def band_position(price, low, high) -> Optional[str]:
    """``below`` / ``inside`` / ``above`` the band, or None without one."""
    if pd.isna(price) or pd.isna(low) or pd.isna(high):
        return None
    return BELOW if price < low else ABOVE if price > high else INSIDE


def fair_value_snapshot(data: mc.ComparisonData, as_of=None) -> pd.DataFrame:
    """One row per stock (``FAIR_VALUE_COLUMNS``) on ``as_of`` (default: latest close).

    ``upside`` is to the band's mid. ``methods`` lists the valid methods,
    so a band built from two methods is visibly thinner than one from six.
    """
    fv = fair_value_panels(data)
    idx = data.prices.index
    if len(idx) == 0:
        return pd.DataFrame(columns=FAIR_VALUE_COLUMNS)
    as_of = pd.Timestamp(as_of) if as_of is not None else idx.max()
    day = idx[idx <= as_of].max()
    snap = mc.multiples_snapshot(data, as_of=day).set_index('symbol')
    rows = []
    for sym in data.prices.columns:
        price = data.prices.at[day, sym]
        low, mid, high = (fv[k].at[day, sym] for k in ('low', 'mid', 'high'))
        implied = {m: fv[m].at[day, sym] for m in METHODS}
        valid = [m for m, v in implied.items() if np.isfinite(v) and v > 0]
        rows.append({
            'symbol': sym, 'as_of': day, 'price': price,
            'fv_low': low, 'fv_mid': mid, 'fv_high': high,
            'upside': mid / price - 1.0 if pd.notna(mid) and price else np.nan,
            'band_position': band_position(price, low, high),
            'n_methods': len(valid), 'methods': ', '.join(valid),
            **{f'fv_{m}': (v if m in valid else np.nan) for m, v in implied.items()},
            'peer_group': snap.at[sym, 'peer_group'] if sym in snap.index else None,
            'fundamentals_age_days': (snap.at[sym, 'fundamentals_age_days']
                                      if sym in snap.index else np.nan),
        })
    return pd.DataFrame(rows)[FAIR_VALUE_COLUMNS]


def fair_value_history(data: mc.ComparisonData, symbol: str) -> pd.DataFrame:
    """One stock's daily price beside its band and each method (for charts)."""
    if symbol not in data.prices.columns:
        raise KeyError(f"{symbol!r} has no prices in watchlist {data.list_name!r}")
    fv = fair_value_panels(data)
    cols = {'price': data.prices[symbol]}
    for k in ('low', 'mid', 'high', 'n_methods', 'upside') + METHODS:
        cols[k] = fv[k][symbol]
    return pd.DataFrame(cols)


# ============================================================
# Backtest (light)
# ============================================================
#: Forward horizon in daily bars (~3 months).
BACKTEST_HORIZON_BARS = 63
#: Rebalance dates: the last trading day of each month.
BACKTEST_FREQ = 'ME'
#: Upside buckets per date (quintiles).
BACKTEST_BUCKETS = 5
#: A date needs at least this many stocks with a band to be scored.
MIN_STOCKS_PER_DATE = 20


def forward_returns(prices: pd.DataFrame, bars: int) -> pd.DataFrame:
    """Return from each close to the close ``bars`` rows later (NaN past the end)."""
    return prices.shift(-bars) / prices - 1.0


def fair_value_backtest(data: mc.ComparisonData,
                        horizon_bars: int = BACKTEST_HORIZON_BARS,
                        buckets: int = BACKTEST_BUCKETS,
                        start=None, end=None,
                        min_stocks: int = MIN_STOCKS_PER_DATE) -> dict:
    """Did a bigger discount to fair value precede better relative returns?

    On each month-end: rank the stocks with a band by ``upside``, split them
    into ``buckets`` (1 = most expensive, ``buckets`` = cheapest), and take
    each stock's forward return over ``horizon_bars`` minus the cross-section's
    mean (so market moves cancel out). Everything used on a date was known
    on that date.

    Returns ``{'by_bucket': DataFrame, 'by_date': DataFrame, 'summary': dict}``:
    mean / median excess return and hit rate per bucket; per date the rank
    correlation (Spearman IC) between upside and forward return and the
    cheapest-minus-dearest spread; and the averages with a t-statistic for
    the IC. Overlapping horizons make consecutive dates correlated, so read
    the t-statistic as rough.
    """
    fv = fair_value_panels(data)
    upside = fv['upside']
    fwd = forward_returns(data.prices, horizon_bars)
    idx = data.prices.index
    if start is not None:
        idx = idx[idx >= pd.Timestamp(start)]
    if end is not None:
        idx = idx[idx <= pd.Timestamp(end)]
    month_ends = pd.Series(idx, index=idx).groupby(idx.to_period('M')).max()
    records, by_date = [], []
    for day in month_ends:
        u, f = upside.loc[day], fwd.loc[day]
        ok = u.notna() & f.notna() & np.isfinite(u)
        if ok.sum() < min_stocks:
            continue
        u, f = u[ok], f[ok]
        excess = f - f.mean()
        bucket = pd.qcut(u.rank(method='first'), buckets, labels=False) + 1
        ic = u.rank().corr(f.rank())
        top, bottom = excess[bucket == buckets].mean(), excess[bucket == 1].mean()
        by_date.append({'date': day, 'n': int(ok.sum()), 'ic': ic,
                        'spread': top - bottom})
        records.append(pd.DataFrame({'date': day, 'symbol': u.index, 'upside': u.values,
                                     'bucket': bucket.values, 'excess': excess.values}))
    if not records:
        empty = pd.DataFrame(columns=['bucket', 'n', 'mean_excess', 'median_excess', 'hit_rate'])
        return {'by_bucket': empty, 'by_date': pd.DataFrame(columns=['date', 'n', 'ic', 'spread']),
                'summary': {'dates': 0}}
    obs = pd.concat(records, ignore_index=True)
    by_bucket = obs.groupby('bucket').agg(
        n=('excess', 'size'), mean_upside=('upside', 'mean'),
        mean_excess=('excess', 'mean'), median_excess=('excess', 'median'),
        hit_rate=('excess', lambda s: float((s > 0).mean()))).reset_index()
    dates = pd.DataFrame(by_date)
    ics = dates['ic'].dropna()
    summary = {
        'dates': int(len(dates)),
        'horizon_bars': horizon_bars,
        'mean_ic': float(ics.mean()) if len(ics) else np.nan,
        'ic_t_stat': (float(ics.mean() / ics.std(ddof=1) * np.sqrt(len(ics)))
                      if len(ics) > 1 and ics.std(ddof=1) > 0 else np.nan),
        'ic_positive_share': float((ics > 0).mean()) if len(ics) else np.nan,
        'mean_spread': float(dates['spread'].mean()),
        'first_date': dates['date'].min(), 'last_date': dates['date'].max(),
    }
    return {'by_bucket': by_bucket, 'by_date': dates, 'summary': summary}
