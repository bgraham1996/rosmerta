"""Features from one stock's own prices: returns, volatility, stretch, range.

Windows count that stock's bars (``bars=21`` on ``daily`` is 21 trading days, on
``weekly`` 21 weeks). The maths matches the snapshot models it comes from
(``price_stats``, ``price_ranges``), which ``tests/test_feature_v1.py`` pins.
"""

import numpy as np
import pandas as pd
from pandas.api.indexers import BaseIndexer

import indicators
from features.registry import feature
from price_models import price_ranges as pr
from price_models import price_stats as ps

DAILY = ("daily",)


class CalendarWindow(BaseIndexer):
    """Rolling window over the dates in ``(t − years, t]``, as the snapshot
    models slice them (a fixed ``"365D"`` is a day off in leap years)."""

    def __init__(self, index, years):
        super().__init__()
        self.index, self.years = index, years

    def get_window_bounds(self, num_values=0, min_periods=None, center=None, closed=None, step=None):
        start = self.index.searchsorted(self.index - pd.DateOffset(years=self.years), side="right")
        return start.astype(np.int64), np.arange(1, num_values + 1, dtype=np.int64)


def _past_year(close):
    """Rolling 1-year window, and whether the history covers one."""
    covered = (close.index - close.index[0]).days >= ps.MIN_52W_DAYS if len(close) else []
    return close.rolling(CalendarWindow(close.index, 1), min_periods=1), covered


def _log_returns(close):
    return np.log(close).diff()


@feature("ret")
def ret(close, bars):
    """Return over the last N ``bars``."""
    return close / close.shift(bars) - 1.0


@feature("vol", timeframes=DAILY)
def vol(close, bars):
    """Annualised volatility of daily log returns (``price_stats`` ``vol_*``)."""
    std = _log_returns(close).rolling(bars, min_periods=max(10, bars // 2)).std()
    return std * np.sqrt(ps.TRADING_DAYS)


@feature("log_vol", timeframes=DAILY)
def log_vol(close, bars=63):
    """Natural log of ``vol``, so doubling counts the same for calm and wild stocks."""
    v = vol(close, bars)
    return np.log(v.where(v > 0))


@feature("vol_pct_5y", timeframes=DAILY)
def vol_pct_5y(close):
    """3-month volatility as a percentile of the stock's own 5 years."""
    n = ps.VOL_WINDOWS["3m"]
    rolling = _log_returns(close).rolling(n, min_periods=n // 2).std()
    history = rolling.rolling(CalendarWindow(close.index, ps.HISTORY_YEARS),
                              min_periods=ps.TRADING_DAYS)
    return history.rank(method="max", pct=True)


@feature("atr_pct", inputs="ohlcv")
def atr_pct(ohlcv, window=14):
    """Average True Range as a share of the price."""
    return indicators.atr(ohlcv, window=window) / ohlcv["close"]


@feature("macd_hist_pct")
def macd_hist_pct(close, fast=12, slow=26, signal=9):
    """MACD histogram as a share of the price. The raw one is in dollars, so it
    would mostly tell a model how expensive one share is."""
    return indicators.macd(close, fast=fast, slow=slow, signal=signal)["histogram"] / close


@feature("stretch", timeframes=DAILY)
def stretch(close, bars):
    """Distance from the ``bars``-day average in σ (``price_ranges.stretch``)."""
    return pr.stretch(close, bars)


@feature("pct_from_52w_high", timeframes=DAILY)
def pct_from_52w_high(close):
    """Distance below the highest close of the past year (0 = at the high)."""
    window, covered = _past_year(close)
    return (close / window.max() - 1.0).where(covered)


@feature("range_position_52w", timeframes=DAILY)
def range_position_52w(close):
    """Where the close sits in its 1-year range: 0 = the low, 1 = the high."""
    window, covered = _past_year(close)
    low, high = window.min(), window.max()
    return ((close - low) / (high - low).where(high > low)).where(covered)
