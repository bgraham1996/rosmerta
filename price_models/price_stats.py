"""Goals-oriented price stats: concrete numbers per stock and across the book.

The 2026-04-24 log asked for *goals, not just features*: numbers to look at
for each stock and for the whole watchlist. This module computes them from
daily closes (read-only, pure functions; no DB):

- **52-week**: high, low, average close, distance from the high and the low,
  and where today's price sits in that range.
- **Year to date**: return from the last close of the previous year, and the
  YTD high / low.
- **Typical moves**: average absolute weekly and monthly return over the last
  year, and the share of up weeks.
- **Volatility**: annualised realised volatility over 1 month, 3 months and
  1 year, and today's 3-month volatility as a percentile of its own 5 years.
- **Drawdowns**: distance below the highest close in the data, and the worst
  peak-to-trough fall over the last year.
- **20-day moves** (formalising ``workflows/macro_stats/running_20d_returns``
  at daily resolution): the distribution of past 20-trading-day returns over
  5 years: median, 10th / 90th percentile, share positive.
- **Trend**: whether the price is above its 200-day average.

``stats_table`` gives one row per stock with cross-sectional percentile
ranks; ``breadth`` summarises the watchlist (how many stocks are near highs,
above trend, up on the year). ``with_dividend_stats`` joins the dividend
metrics from ``dividend_analysis``. ``Asset.get_price_stats`` and
``Market.get_stats_table`` wrap these for the analysis classes.
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from utils.bars import session_day

TRADING_DAYS = 252
#: A 52-week figure needs a first close at least this many days before as_of.
MIN_52W_DAYS = 350
VOL_WINDOWS = {'1m': 21, '3m': 63, '1y': 252}
#: Own-history look-back for the volatility percentile and 20-day moves.
HISTORY_YEARS = 5
MOVE_DAYS = 20
#: Within this of the 52-week high / low counts as "near" it (breadth).
NEAR_EXTREME = 0.05

STAT_COLUMNS = [
    'symbol', 'as_of', 'last', 'history_days',
    'high_52w', 'low_52w', 'avg_52w', 'pct_from_52w_high', 'pct_above_52w_low',
    'range_position_52w',
    'ytd_return', 'ytd_high', 'ytd_low',
    'avg_weekly_move', 'avg_monthly_move', 'up_weeks_share',
    'vol_1m', 'vol_3m', 'vol_1y', 'vol_3m_percentile',
    'drawdown_from_high', 'max_drawdown_1y',
    'move_20d_median', 'move_20d_p10', 'move_20d_p90', 'move_20d_positive',
    'above_200d',
]
#: Columns ranked across the watchlist (``<col>_rank``, 1 = highest value).
RANKED = ['ytd_return', 'pct_from_52w_high', 'range_position_52w', 'vol_3m',
          'avg_weekly_move', 'move_20d_median']


def daily_closes_from_bars(bars: pd.DataFrame, sec_type: str | None = None) -> pd.Series:
    """Bars with ``timestamp, close`` → the last close of each day, indexed by
    naive dates.

    Pass ``sec_type`` for intraday bars: days are then trading sessions
    (``utils.bars.session_day``), so a futures Sunday evening belongs to Monday.
    Without it days are UTC dates, which is right for daily bars (already
    labelled with their trading day)."""
    if bars.empty:
        return pd.Series(dtype=float)
    ts = pd.to_datetime(bars['timestamp'], utc=True)
    s = pd.Series(bars['close'].astype(float).to_numpy(), index=ts).sort_index()
    if sec_type is None:
        days = s.index.tz_convert('UTC').normalize()
    else:
        days = pd.DatetimeIndex(session_day(s.index, sec_type))
    daily = s.groupby(days.tz_localize(None)).last()
    daily.index.name = None
    return daily


def _vol(log_r: pd.Series, n: int) -> float:
    tail = log_r.iloc[-n:].dropna()
    return float(tail.std() * np.sqrt(TRADING_DAYS)) if len(tail) >= max(10, n // 2) else np.nan


def stock_stats(closes: pd.Series, as_of=None, symbol: Optional[str] = None) -> dict:
    """``STAT_COLUMNS`` for one stock from its daily closes, up to ``as_of``
    (default: its last close). Figures without enough history are NaN."""
    row = {c: np.nan for c in STAT_COLUMNS}
    row['symbol'] = symbol
    c = closes.dropna().astype(float).sort_index()
    if as_of is not None:
        c = c.loc[:pd.Timestamp(as_of)]
    if c.empty:
        return row
    as_of = c.index[-1]
    last = float(c.iloc[-1])
    row.update(as_of=as_of, last=last, history_days=int((as_of - c.index[0]).days))

    # 52-week
    y1 = c.loc[c.index > as_of - pd.DateOffset(years=1)]
    if row['history_days'] >= MIN_52W_DAYS:
        hi, lo = float(y1.max()), float(y1.min())
        row.update(high_52w=hi, low_52w=lo, avg_52w=float(y1.mean()),
                   pct_from_52w_high=last / hi - 1.0, pct_above_52w_low=last / lo - 1.0,
                   range_position_52w=(last - lo) / (hi - lo) if hi > lo else np.nan)

    # Year to date
    year_start = pd.Timestamp(year=as_of.year, month=1, day=1)
    before = c.loc[c.index < year_start]
    ytd = c.loc[c.index >= year_start]
    if not before.empty and (year_start - before.index[-1]).days <= 10:
        row['ytd_return'] = last / float(before.iloc[-1]) - 1.0
    if not ytd.empty:
        row.update(ytd_high=float(ytd.max()), ytd_low=float(ytd.min()))

    # Typical weekly / monthly moves over the last year
    weekly = c.resample('W-FRI').last().pct_change().dropna()
    weekly = weekly.loc[weekly.index > as_of - pd.DateOffset(years=1)]
    if len(weekly) >= 26:
        row['avg_weekly_move'] = float(weekly.abs().mean())
        row['up_weeks_share'] = float((weekly > 0).mean())
    monthly = c.resample('ME').last().pct_change().dropna()
    monthly = monthly.loc[monthly.index > as_of - pd.DateOffset(years=1)]
    if len(monthly) >= 6:
        row['avg_monthly_move'] = float(monthly.abs().mean())

    # Volatility
    log_r = np.log(c).diff()
    for k, n in VOL_WINDOWS.items():
        row[f'vol_{k}'] = _vol(log_r, n)
    rolling = log_r.rolling(VOL_WINDOWS['3m'], min_periods=VOL_WINDOWS['3m'] // 2).std()
    hist = rolling.loc[rolling.index > as_of - pd.DateOffset(years=HISTORY_YEARS)].dropna()
    if len(hist) >= TRADING_DAYS:
        row['vol_3m_percentile'] = float((hist <= hist.iloc[-1]).mean())

    # Drawdowns
    row['drawdown_from_high'] = last / float(c.max()) - 1.0
    if len(y1) >= 2:
        row['max_drawdown_1y'] = float((y1 / y1.cummax() - 1.0).min())

    # 20-trading-day moves over the last 5 years
    c5 = c.loc[c.index > as_of - pd.DateOffset(years=HISTORY_YEARS)]
    moves = (c5.shift(-MOVE_DAYS) / c5 - 1.0).dropna()
    if len(moves) >= TRADING_DAYS // 2:
        row.update(move_20d_median=float(moves.median()),
                   move_20d_p10=float(moves.quantile(0.10)),
                   move_20d_p90=float(moves.quantile(0.90)),
                   move_20d_positive=float((moves > 0).mean()))

    # Trend
    if len(c) >= 200:
        row['above_200d'] = bool(last > c.iloc[-200:].mean())
    return row


def stats_table(prices: pd.DataFrame, as_of=None) -> pd.DataFrame:
    """One ``STAT_COLUMNS`` row per column of a date × symbol close panel,
    plus ``<col>_rank`` percentile ranks for ``RANKED``."""
    rows = [stock_stats(prices[s], as_of, s) for s in prices.columns]
    df = pd.DataFrame(rows, columns=STAT_COLUMNS)
    for col in RANKED:
        df[f'{col}_rank'] = pd.to_numeric(df[col], errors='coerce').rank(pct=True)
    return df


def breadth(table: pd.DataFrame, near: float = NEAR_EXTREME) -> dict:
    """Watchlist-level goal numbers from a ``stats_table``.

    Shares are over the stocks with that figure; ``n`` counts all rows.
    """
    def share(mask, valid):
        v = valid.sum()
        return float(mask[valid].mean()) if v else np.nan

    hi, lo = table['pct_from_52w_high'], table['pct_above_52w_low']
    above = table['above_200d']
    ytd = pd.to_numeric(table['ytd_return'], errors='coerce')
    return {
        'n': int(len(table)),
        'near_52w_high': share(hi >= -near, hi.notna()),
        'near_52w_low': share(lo <= near, lo.notna()),
        'above_200d': share(above == True, above.notna()),  # noqa: E712
        'up_ytd': share(ytd > 0, ytd.notna()),
        'median_ytd': float(ytd.median()) if ytd.notna().any() else np.nan,
        'median_vol_3m': float(table['vol_3m'].median()),
        'median_weekly_move': float(table['avg_weekly_move'].median()),
        'median_drawdown_from_high': float(table['drawdown_from_high'].median()),
    }


#: Dividend metrics joined in from ``dividend_analysis.compute_metrics``.
DIVIDEND_COLUMNS = ['ttm_yield', 'forward_yield', 'cagr_5y', 'frequency', 'no_cut_streak',
                    'payout_ratio']


def with_dividend_stats(table: pd.DataFrame, dividend_metrics: pd.DataFrame) -> pd.DataFrame:
    """Left-join ``DIVIDEND_COLUMNS`` from ``dividend_analysis.compute_metrics``
    (stocks without dividends get NaN / None)."""
    cols = [c for c in DIVIDEND_COLUMNS if c in dividend_metrics.columns]
    return table.merge(dividend_metrics[['symbol'] + cols], on='symbol', how='left')
