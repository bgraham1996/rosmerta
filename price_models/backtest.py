"""Cross-sectional rank backtest shared by the price models.

On each month-end: rank the stocks by a signal, split them into buckets
(1 = lowest signal, ``buckets`` = highest), and take each stock's forward
return over ``horizon_bars`` minus the cross-section's mean, so market moves
cancel out. The caller is responsible for the signal being point-in-time
(only what was known on each date). Used by ``fair_value.fair_value_backtest``
(signal = upside) and ``valuation_score.score_backtest`` (signal = score).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

#: Forward horizon in daily bars (~3 months).
HORIZON_BARS = 63
#: Signal buckets per date (quintiles).
BUCKETS = 5
#: A date needs at least this many stocks with a signal to be scored.
MIN_STOCKS_PER_DATE = 20


def forward_returns(prices: pd.DataFrame, bars: int) -> pd.DataFrame:
    """Return from each close to the close ``bars`` rows later (NaN past the end)."""
    return prices.shift(-bars) / prices - 1.0


def month_ends(index: pd.DatetimeIndex, start=None, end=None) -> pd.DatetimeIndex:
    """The last date of each calendar month in ``index`` (within start/end)."""
    idx = index
    if start is not None:
        idx = idx[idx >= pd.Timestamp(start)]
    if end is not None:
        idx = idx[idx <= pd.Timestamp(end)]
    if len(idx) == 0:
        return pd.DatetimeIndex([])
    return pd.DatetimeIndex(pd.Series(idx, index=idx).groupby(idx.to_period('M')).max().values)


def rank_backtest(signal: pd.DataFrame, prices: pd.DataFrame,
                  horizon_bars: int = HORIZON_BARS, buckets: int = BUCKETS,
                  start=None, end=None, min_stocks: int = MIN_STOCKS_PER_DATE,
                  signal_name: str = 'signal') -> dict:
    """Did a higher ``signal`` precede better relative returns?

    ``signal`` is date × symbol; only its values on ``prices``' month-ends are
    used (dates it lacks are skipped). Returns ``{'by_bucket', 'by_date',
    'summary'}``: per bucket the count, mean signal (``mean_<signal_name>``),
    mean / median excess return and hit rate; per date the Spearman IC and the
    top-minus-bottom bucket spread; and the averages with a t-statistic for the
    IC. Overlapping horizons make consecutive dates correlated, so read the
    t-statistic as rough.
    """
    fwd = forward_returns(prices, horizon_bars)
    records, by_date = [], []
    for day in month_ends(prices.index, start, end):
        if day not in signal.index:
            continue
        u, f = signal.loc[day].reindex(fwd.columns), fwd.loc[day]
        u = pd.to_numeric(u, errors='coerce')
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
        records.append(pd.DataFrame({'date': day, 'symbol': u.index, signal_name: u.values,
                                     'bucket': bucket.values, 'excess': excess.values}))
    if not records:
        empty = pd.DataFrame(columns=['bucket', 'n', f'mean_{signal_name}', 'mean_excess',
                                      'median_excess', 'hit_rate'])
        return {'by_bucket': empty, 'by_date': pd.DataFrame(columns=['date', 'n', 'ic', 'spread']),
                'summary': {'dates': 0}}
    obs = pd.concat(records, ignore_index=True)
    by_bucket = obs.groupby('bucket').agg(
        n=('excess', 'size'), **{f'mean_{signal_name}': (signal_name, 'mean')},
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
