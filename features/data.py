"""Data for the feature builder (design ``project/design/feature-sets.md`` D3).

``UniverseSource`` holds one universe's stored data: daily closes, benchmarks,
tags and fundamentals up front, and OHLCV and hourly bars only when a feature
asks. ``FeatureData`` is a view of it on one timeframe; the builder keeps one
per timeframe a set needs, all over the same source. Read-only.

Dates: daily, weekly and monthly panels are indexed by naive trading day
(weekly bars by their Friday, monthly by the last business day). Hourly panels
are indexed by the bar's UTC start.
"""

from functools import cached_property

import numpy as np
import pandas as pd

from features.registry import INPUTS, TIMEFRAMES
from price_models import fundamental_metrics as fm
from price_models import market_comparison as mc
from utils.bars import OHLCV_AGG, RESAMPLE_RULES, session_day, session_day_sql

FIELDS = tuple(OHLCV_AGG)

_DAY = session_day_sql("pb.timestamp", "s.sec_type")
_FROM = """
FROM price_bars pb
JOIN stocks s ON s.stock_id = pb.stock_id
WHERE pb.bar_size = '1 hour' AND s.symbol = ANY(%s)
"""
# One row per stock and trading day, from the stored hourly bars. The close is
# the same bar ``dividend_analysis.load_daily_closes`` picks.
_DAILY_OHLCV_SQL = f"""
SELECT s.symbol, {_DAY} AS day,
       (array_agg(pb.open ORDER BY pb.timestamp))[1]::float8,
       MAX(pb.high)::float8, MIN(pb.low)::float8,
       (array_agg(pb.close ORDER BY pb.timestamp DESC))[1]::float8,
       SUM(pb.volume)::float8
{_FROM}
GROUP BY s.symbol, 2
"""
_HOURLY_OHLCV_SQL = f"""
SELECT s.symbol, pb.timestamp, pb.open::float8, pb.high::float8, pb.low::float8,
       pb.close::float8, pb.volume::float8
{_FROM}
"""


def _load_bars(conn, sql, symbols):
    with conn.cursor() as cur:
        cur.execute(sql, (list(symbols),))
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=["symbol", "time", *FIELDS])


def ohlcv_panels(bars, utc=False):
    """Long ``symbol, time, open…volume`` → ``{field: time × symbol panel}``."""
    bars = bars.assign(time=pd.to_datetime(bars["time"], utc=utc))
    wide = bars.pivot(index="time", columns="symbol", values=list(FIELDS)).sort_index()
    out = {f: wide[f].astype(float) for f in FIELDS}
    for panel in out.values():
        panel.columns.name = panel.index.name = None
    return out


def _resample(panel, field, timeframe):
    """Daily panel → weekly or monthly, by the ``utils.bars`` conventions."""
    grouped = panel.resample(RESAMPLE_RULES[timeframe])
    # min_count: a period without bars is NaN, not zero volume
    out = grouped.sum(min_count=1) if OHLCV_AGG[field] == "sum" else grouped.agg(OHLCV_AGG[field])
    return out.dropna(how="all")


class UniverseSource:
    """One universe's stored data, whatever the timeframe.

    ``end`` is the last trading day it covers. ``load_daily`` and
    ``load_hourly`` return ``{field: panel}`` and are called at most once, on
    first use. Build one with ``load_source``.
    """

    def __init__(self, comparison, load_daily=None, load_hourly=None, end=None):
        self.comparison = comparison
        self._load_daily = load_daily
        self._load_hourly = load_hourly
        self.end = end if end is not None else comparison.prices.index.max()

    @cached_property
    def daily(self):
        if self._load_daily is None:
            raise ValueError("This source has no daily OHLCV bars")
        return self._load_daily()

    @cached_property
    def hourly(self):
        if self._load_hourly is None:
            raise ValueError("This source has no hourly bars")
        return self._load_hourly()

    @cached_property
    def fundamentals(self):
        """Fundamentals rows with ``known_from``, the day each counts as public."""
        f = self.comparison.fundamentals
        return f.assign(known_from=mc.known_from(f))

    @cached_property
    def metrics(self):
        """``{metric: date × symbol}``: derived fundamentals from each stock's
        newest filing known that day. Like ``metrics_snapshot``, a figure the
        newest filing lacks is NaN, not taken from an older one."""
        prices = self.comparison.prices
        table = fm.metrics_table(self.comparison.fundamentals).reset_index(drop=True)
        table["row"] = np.arange(len(table), dtype=float)
        row, _ = mc.asof_panel(table, "row", prices.index, prices.columns,
                               mc.MAX_FUNDAMENTAL_AGE_DAYS)
        known = row.notna().to_numpy()
        at = row.to_numpy()[known].astype(int)
        out = {}
        for metric in fm.METRICS:
            values = np.full(row.shape, np.nan)
            values[known] = table[metric].to_numpy(float)[at]
            out[metric] = pd.DataFrame(values, index=row.index, columns=row.columns)
        return out

    def cut(self, as_of):
        """The same data as it stood at the close of ``as_of``.

        Fundamentals go by ``known_from``. Tags and membership aren't dated, so
        they stay as they are today.
        """
        as_of = pd.Timestamp(as_of).normalize()
        c = self.comparison
        f = self.fundamentals
        comparison = mc.ComparisonData(
            list_name=c.list_name, members=c.members, tags=c.tags,
            closes=c.closes[c.closes["date"] <= as_of],
            benchmark_closes=c.benchmark_closes[c.benchmark_closes["date"] <= as_of],
            fundamentals=f[f["known_from"] <= as_of].drop(columns="known_from"))

        def daily():
            return {k: p[p.index <= as_of] for k, p in self.daily.items()}

        def hourly():
            keep = _trading_days(self.hourly["close"].index) <= as_of
            return {k: p[keep] for k, p in self.hourly.items()}

        return UniverseSource(comparison, daily, hourly, end=min(as_of, self.end))


def _trading_days(index):
    """Naive New York trading day of each UTC instant."""
    return pd.DatetimeIndex(session_day(index)).tz_localize(None)


def load_source(conn, universe):
    """``UniverseSource`` for watchlists joined with ``+`` (``"core+holdings"``)."""
    from price_models.valuation_score import load_universe

    c = load_universe(conn, [name.strip() for name in universe.split("+")])
    if c.members.empty or c.closes.empty:
        raise ValueError(f"Universe {universe!r} has no stocks with stored prices")
    # Stored prices are on today's split basis. Put share counts on it now,
    # from the full history: after a cut, a later split could no longer be seen.
    comparison = mc.ComparisonData(
        list_name=c.list_name, members=c.members, closes=c.closes,
        benchmark_closes=c.benchmark_closes, tags=c.tags,
        fundamentals=mc.clean_shares(c.fundamentals))
    symbols = list(c.members["symbol"])
    return UniverseSource(
        comparison,
        lambda: ohlcv_panels(_load_bars(conn, _DAILY_OHLCV_SQL, symbols)),
        lambda: ohlcv_panels(_load_bars(conn, _HOURLY_OHLCV_SQL, symbols), utc=True))


class FeatureData:
    """A universe on one timeframe: the inputs feature functions take."""

    def __init__(self, source, timeframe):
        if timeframe not in TIMEFRAMES:
            raise ValueError(f"timeframe must be one of {', '.join(TIMEFRAMES)}; got {timeframe!r}")
        self.source = source
        self.timeframe = timeframe
        self.computed = {}      # base_key -> panel, filled by build.compute

    def _on_timeframe(self, daily, field):
        if self.timeframe in ("hourly", "daily"):
            return daily
        out = _resample(daily, field, self.timeframe)
        # A period labelled after the data ends is still running: not a bar yet.
        return out[out.index <= self.source.end]

    @cached_property
    def close(self):
        """Closes, time × symbol."""
        if self.timeframe == "hourly":
            return self.source.hourly["close"]
        return self._on_timeframe(self.source.comparison.prices, "close")

    @cached_property
    def ohlcv(self):
        """``{field: time × symbol panel}``."""
        if self.timeframe == "hourly":
            return self.source.hourly
        return {f: self._on_timeframe(p, f) for f, p in self.source.daily.items()}

    @cached_property
    def benchmarks(self):
        """Benchmark ETF closes, time × ETF. Not on ``hourly``: only daily closes
        are loaded, and those would be known hours early."""
        if self.timeframe == "hourly":
            raise ValueError("Benchmarks aren't available on the hourly timeframe")
        return self._on_timeframe(self.source.comparison.benchmark_prices, "close")

    def _daily_panels(self, panels):
        """Panels built on daily dates, read as of this timeframe's bars."""
        if self.timeframe == "hourly":
            raise ValueError("Fundamentals panels aren't available on the hourly timeframe")
        if self.timeframe == "daily":
            return panels
        return {k: p.reindex(self.close.index, method="ffill") for k, p in panels.items()}

    @cached_property
    def multiples(self):
        """``market_comparison.multiples_panels``: P/E, P/S, yields and so on,
        shared by every value feature."""
        return self._daily_panels(mc.multiples_panels(self.source.comparison))

    @cached_property
    def metrics(self):
        """``UniverseSource.metrics`` on this timeframe."""
        return self._daily_panels(self.source.metrics)

    @property
    def fundamentals(self):
        """Long fundamentals with ``known_from``; features must respect it."""
        return self.source.fundamentals

    @property
    def tags(self):
        """``symbol, category, tag``, as they are today (not dated)."""
        return self.source.comparison.tags

    def input(self, name, symbol=None):
        """An input by its ``INPUTS`` name; with ``symbol``, that stock's part of
        it on its own bars (days it didn't trade are left out)."""
        if name not in INPUTS:
            raise ValueError(f"Unknown input {name!r}")
        value = getattr(self, name)
        if symbol is None or name == "benchmarks":
            return value
        if name in ("multiples", "metrics"):
            raise ValueError(f"{name} is only for scope='panel' features")
        if name == "close":
            return value[symbol].dropna()
        if name == "ohlcv":
            return pd.DataFrame({f: p[symbol] for f, p in value.items()}).dropna(subset=["close"])
        return value[value["symbol"] == symbol]
