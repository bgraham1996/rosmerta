"""Market vs asset comparison over data already stored in PostgreSQL.

Read-only, like ``dividend_analysis``: it loads daily closes, tags and
fundamentals that the ``price_retrival`` fetchers have persisted, and builds
the **averages a stock is compared against**. It never writes to the DB.
Design: ``project/design/price-models.md``.

Three kinds of benchmark (design decision D1):

- **External index ETFs** (SPY, XLV): ordinary ``stocks`` rows in the
  ``benchmarks`` watchlist, never in ``core``, so they never count towards the
  universe average. Seed them with ``db/db_scripts/benchmarks_watchlist.sql``,
  then fetch their bars like any ticker.
- **Universe index**: the average daily return of a watchlist's members.
- **Peer indices**: the same per ``industry`` / ``sector`` tag. A stock's own
  peer average always leaves the stock out (leave-one-out).

Two layers, as in ``dividend_analysis``:

- **Loaders** run one query per table for a whole watchlist and cache the
  result in-process (``load_comparison_data``).
- **Pure functions** work on plain DataFrames, so they are unit-tested
  without a DB.

Averaging (D3): returns are averaged per day over the members that have a
return that day, so stocks with shorter histories join the index when their
data starts. ``equal`` (mean, the default), ``median`` and ``cap`` (weighted
by the *previous* day's market cap, so a day's weights never use that day's
price) are supported. Cap weights use ``shares_outstanding`` from fundamentals,
counted as known only after a filing lag (D7). All prod ``core`` members are
USD-quoted, so no currency conversion is done.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Iterable, Optional

import numpy as np
import pandas as pd

import dividend_analysis as da

#: Watchlist holding the external benchmark ETFs (D1).
BENCHMARK_LIST = 'benchmarks'
#: Benchmark ETFs and what they stand for.
BENCHMARK_SYMBOLS = {
    'SPY': 'S&P 500 (market)',
    'XLV': 'Health Care Select Sector (healthcare)',
}
#: Averaging methods for return indices (D3).
METHODS = ('equal', 'median', 'cap')
#: A tag group needs at least this many members (the stock included) to be
#: used as a peer group; otherwise fall back a level (D2).
MIN_GROUP_SIZE = 5
#: Peer-group levels, most specific first; ``universe`` is the final fallback.
PEER_LEVELS = ('industry', 'sector')
#: Days after ``period_end`` before a quarter's / a fiscal year's figures
#: count as public (D7), until real filing dates are stored.
FILING_LAG_DAYS = {'Q': 45, 'FY': 75}
#: Index level on the first day.
INDEX_BASE = 100.0


# ============================================================
# Loaders
# ============================================================
_TAGS_SQL = """
SELECT s.symbol, st.category, st.tag
FROM stock_tags st
JOIN watchlist_members wm ON wm.stock_id = st.stock_id AND wm.list_name = %s
JOIN stocks s ON s.stock_id = st.stock_id
WHERE st.valid_to IS NULL
  AND st.category IN ('industry', 'sector')
ORDER BY s.symbol, st.category, st.tag
"""


def load_tags(conn, list_name: str) -> pd.DataFrame:
    """Active ``industry`` / ``sector`` tags: ``symbol, category, tag``."""
    return da._query(conn, _TAGS_SQL, (list_name,), ['symbol', 'category', 'tag'])


@dataclass
class ComparisonData:
    """Everything the comparison layer needs for one watchlist."""
    list_name: str
    members: pd.DataFrame
    closes: pd.DataFrame            # long: symbol, date, close (members)
    benchmark_closes: pd.DataFrame  # long: symbol, date, close (benchmark ETFs)
    tags: pd.DataFrame
    fundamentals: pd.DataFrame
    _cache: dict = field(default_factory=dict, repr=False)

    @property
    def prices(self) -> pd.DataFrame:
        """Wide daily closes, date × member symbol."""
        if 'prices' not in self._cache:
            self._cache['prices'] = close_panel(self.closes)
        return self._cache['prices']

    @property
    def returns(self) -> pd.DataFrame:
        """Wide daily returns, date × member symbol."""
        if 'returns' not in self._cache:
            self._cache['returns'] = daily_returns(self.prices)
        return self._cache['returns']

    @property
    def benchmark_prices(self) -> pd.DataFrame:
        """Wide daily closes of the benchmark ETFs."""
        if 'benchmark_prices' not in self._cache:
            self._cache['benchmark_prices'] = close_panel(self.benchmark_closes)
        return self._cache['benchmark_prices']


#: (list_name, benchmark_list) -> (loaded_at, ComparisonData)
_CACHE: dict[tuple[str, str], tuple[float, ComparisonData]] = {}
#: Same TTL as the dividend view: prod data changes a few times a day at most.
CACHE_TTL_SECONDS = da.CACHE_TTL_SECONDS


def load_comparison_data(conn, list_name: str = 'core',
                         benchmark_list: str = BENCHMARK_LIST,
                         use_cache: bool = True) -> ComparisonData:
    """Load members, daily closes, benchmark closes, tags and fundamentals.

    Cached in-process per ``(list_name, benchmark_list)`` for
    ``CACHE_TTL_SECONDS``; pass ``use_cache=False`` or call ``clear_cache``
    after a data refresh. An empty or missing benchmark watchlist gives empty
    ``benchmark_closes`` (the internal indices still work).
    """
    key = (list_name, benchmark_list)
    now = time.monotonic()
    if use_cache and key in _CACHE:
        loaded_at, data = _CACHE[key]
        if now - loaded_at < CACHE_TTL_SECONDS:
            return data
    data = ComparisonData(
        list_name=list_name,
        members=da.load_members(conn, list_name),
        closes=da.load_daily_closes(conn, list_name),
        benchmark_closes=da.load_daily_closes(conn, benchmark_list),
        tags=load_tags(conn, list_name),
        fundamentals=da.load_fundamentals(conn, list_name),
    )
    _CACHE[key] = (now, data)
    return data


def clear_cache() -> None:
    """Drop every cached load."""
    _CACHE.clear()


# ============================================================
# Panels
# ============================================================
def close_panel(closes: pd.DataFrame) -> pd.DataFrame:
    """Long ``symbol, date, close`` → wide date × symbol, sorted by date.

    Missing days stay NaN (no forward fill): a stock that didn't trade, or had
    no data yet, simply isn't part of that day's averages.
    """
    if closes.empty:
        return pd.DataFrame(dtype=float)
    wide = closes.pivot_table(index='date', columns='symbol', values='close',
                              aggfunc='last')
    wide.columns.name = None
    return wide.sort_index().astype(float)


def daily_returns(prices: pd.DataFrame) -> pd.DataFrame:
    """Simple daily returns. A return needs closes on both days (no bridging
    over gaps), so the first row and any day after a gap are NaN."""
    return prices.pct_change(fill_method=None)


#: Single-day moves bigger than this (either way) are reported by
#: ``suspect_moves``. Prod has a few, e.g. CTVA −82% on 2026-07-17, which looks
#: like an unadjusted corporate action rather than a real move.
SUSPECT_DAILY_MOVE = 0.5


def suspect_moves(returns: pd.DataFrame,
                  threshold: float = SUSPECT_DAILY_MOVE) -> pd.DataFrame:
    """Single-day returns beyond ``±threshold``: ``date, symbol, return``.

    Nothing is filtered out of the averages (a +60% day can be real news); this
    makes the outliers visible so bad data can be fixed at the source.
    """
    s = returns.stack()
    s = s[s.abs() > threshold]
    out = s.rename('return').reset_index()
    out.columns = ['date', 'symbol', 'return']
    return out.sort_values('return', key=abs, ascending=False, ignore_index=True)


def index_from_returns(returns: pd.Series, base: float = INDEX_BASE) -> pd.Series:
    """Compound a daily-return series into an index that starts at ``base``.

    The index sits at ``base`` on the day before the first valid return (the
    day of the first close), then compounds. If the first valid return is on
    the series' first row (a window cut from a longer series), that row is the
    base and its return, the move *into* the window, is ignored. Earlier rows
    are NaN; later days with no return hold the level flat.
    """
    r = returns.astype(float)
    out = pd.Series(np.nan, index=r.index, name=r.name, dtype=float)
    valid = r.dropna()
    if valid.empty:
        return out
    pos = r.index.get_loc(valid.index[0])
    if pos == 0:
        pos = 1
    out.iloc[pos - 1] = base
    if pos < len(r):
        out.iloc[pos:] = base * (1.0 + r.iloc[pos:].fillna(0.0)).cumprod().values
    return out


def rebase(prices: pd.DataFrame | pd.Series, base: float = INDEX_BASE):
    """Rebase price series to ``base`` at each column's first valid value."""
    def _one(s: pd.Series) -> pd.Series:
        valid = s.dropna()
        return s * (base / valid.iloc[0]) if not valid.empty else s
    if isinstance(prices, pd.Series):
        return _one(prices)
    return prices.apply(_one)


# ============================================================
# Cap weights
# ============================================================
def shares_panel(fundamentals: pd.DataFrame, dates: pd.DatetimeIndex,
                 symbols: Iterable[str],
                 lag_days: Optional[dict] = None) -> pd.DataFrame:
    """Shares outstanding known on each date (date × symbol).

    Each fundamentals row counts from ``period_end`` + its filing lag
    (``FILING_LAG_DAYS``: quarters 45 days, ``FY`` 75 days) and is carried
    forward until a newer one is known. Before the first known figure the
    value is NaN.
    """
    lag_days = lag_days or FILING_LAG_DAYS
    symbols = list(symbols)
    out = pd.DataFrame(np.nan, index=dates, columns=symbols, dtype=float)
    if fundamentals.empty or len(dates) == 0:
        return out
    f = fundamentals.dropna(subset=['shares_outstanding']).copy()
    f = f[f['shares_outstanding'] > 0]
    if f.empty:
        return out
    lag = np.where(f['period_type'] == 'FY', lag_days['FY'], lag_days['Q'])
    f['known_from'] = f['period_end'] + pd.to_timedelta(lag, unit='D')
    for sym, g in f.groupby('symbol'):
        if sym not in out.columns:
            continue
        # Latest-known value per day: the newest period_end among rows known
        # by then (a late FY filing must not overwrite a newer quarter).
        g = g.sort_values(['known_from', 'period_end'])
        best = g.assign(rank_end=g['period_end'].cummax())
        best = best[best['period_end'] == best['rank_end']]
        s = best.groupby('known_from')['shares_outstanding'].last()
        out[sym] = s.reindex(dates.union(s.index)).sort_index().ffill().reindex(dates)
    return out


def market_caps(prices: pd.DataFrame, shares: pd.DataFrame) -> pd.DataFrame:
    """Market cap per day = close × shares known that day."""
    return prices * shares.reindex(index=prices.index, columns=prices.columns)


# ============================================================
# Averages
# ============================================================
def average_returns(returns: pd.DataFrame, method: str = 'equal',
                    caps: Optional[pd.DataFrame] = None,
                    exclude: Optional[Iterable[str]] = None,
                    min_constituents: int = 1) -> pd.Series:
    """Average daily return across the columns of ``returns``.

    ``method``: ``equal`` (mean), ``median``, or ``cap`` (weighted by the
    previous day's market cap from ``caps``; members with no known cap that
    day are left out). ``exclude`` drops symbols first (leave-one-out). Days
    with fewer than ``min_constituents`` returns are NaN.
    """
    if method not in METHODS:
        raise ValueError(f"method must be one of {METHODS}, got {method!r}")
    cols = [c for c in returns.columns if c not in set(exclude or ())]
    r = returns[cols]
    if method == 'cap':
        if caps is None:
            raise ValueError("method='cap' needs caps (see market_caps)")
        w = caps.reindex(index=r.index, columns=cols).shift(1)
        w = w.where(r.notna())
        r = r.where(w.notna())
        total = w.sum(axis=1, min_count=1)
        out = (r * w).sum(axis=1, min_count=1) / total
    elif method == 'median':
        out = r.median(axis=1, skipna=True)
    else:
        out = r.mean(axis=1, skipna=True)
    out = out.where(r.notna().sum(axis=1) >= min_constituents)
    return out.astype(float)


def universe_returns(data_or_returns, method: str = 'equal',
                     caps: Optional[pd.DataFrame] = None,
                     exclude: Optional[Iterable[str]] = None) -> pd.Series:
    """Average daily return of the whole watchlist (optionally leave-one-out)."""
    returns = getattr(data_or_returns, 'returns', data_or_returns)
    out = average_returns(returns, method=method, caps=caps, exclude=exclude)
    out.name = 'universe' if not exclude else 'universe_ex'
    return out


# ============================================================
# Peer groups (D2)
# ============================================================
PEER_GROUP_COLUMNS = ['symbol', 'level', 'group', 'group_size', 'peers']


def group_members(tags: pd.DataFrame, level: str) -> dict[str, list[str]]:
    """``{tag: [symbols]}`` for one tag category (``industry`` or ``sector``)."""
    t = tags[tags['category'] == level]
    return {tag: sorted(g['symbol'].unique()) for tag, g in t.groupby('tag')}


def resolve_peer_groups(tags: pd.DataFrame, symbols: Iterable[str],
                        min_size: int = MIN_GROUP_SIZE) -> pd.DataFrame:
    """Choose each stock's peer group (D2).

    Industry if one of the stock's industry groups has at least ``min_size``
    members (the stock included); else its sector on the same test; else the
    whole universe. A stock with several qualifying tags at a level takes the
    largest group (ties: alphabetical). ``peers`` never contains the stock
    itself.

    Returns one row per symbol: ``symbol, level, group, group_size, peers``
    where ``group`` is the tag (or ``'all'``), ``group_size`` counts the stock,
    and ``peers`` is a tuple of the other members.
    """
    symbols = sorted(set(symbols))
    universe = set(symbols)
    by_level = {
        level: {tag: [s for s in members if s in universe]
                for tag, members in group_members(tags, level).items()}
        for level in PEER_LEVELS
    }
    rows = []
    for sym in symbols:
        chosen = None
        for level in PEER_LEVELS:
            own = [(tag, m) for tag, m in by_level[level].items()
                   if sym in m and len(m) >= min_size]
            if own:
                tag, members = sorted(own, key=lambda tm: (-len(tm[1]), tm[0]))[0]
                chosen = (level, tag, members)
                break
        if chosen is None:
            chosen = ('universe', 'all', symbols)
        level, tag, members = chosen
        rows.append({
            'symbol': sym, 'level': level, 'group': tag,
            'group_size': len(members),
            'peers': tuple(s for s in members if s != sym),
        })
    return pd.DataFrame(rows, columns=PEER_GROUP_COLUMNS)


def peer_returns(returns: pd.DataFrame, peer_groups: pd.DataFrame, symbol: str,
                 method: str = 'equal',
                 caps: Optional[pd.DataFrame] = None) -> pd.Series:
    """Daily average return of ``symbol``'s peers (the stock itself left out)."""
    row = peer_groups.loc[peer_groups['symbol'] == symbol]
    if row.empty:
        raise KeyError(f"{symbol!r} has no resolved peer group")
    peers = [p for p in row.iloc[0]['peers'] if p in returns.columns]
    out = average_returns(returns[peers], method=method, caps=caps) if peers \
        else pd.Series(np.nan, index=returns.index, dtype=float)
    out.name = symbol
    return out


def peer_return_panel(returns: pd.DataFrame, peer_groups: pd.DataFrame,
                      method: str = 'equal',
                      caps: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """Each stock's leave-one-out peer-average return (date × symbol)."""
    cols = {sym: peer_returns(returns, peer_groups, sym, method=method, caps=caps)
            for sym in peer_groups['symbol'] if sym in returns.columns}
    return pd.DataFrame(cols, index=returns.index)


def group_return_panel(returns: pd.DataFrame, tags: pd.DataFrame, level: str,
                       method: str = 'equal',
                       caps: Optional[pd.DataFrame] = None,
                       min_size: int = MIN_GROUP_SIZE) -> pd.DataFrame:
    """Average return of every tag group at ``level`` with at least
    ``min_size`` members (all members included; for charts and sector/industry
    overviews, not for comparing a member with its own group)."""
    cols = {}
    for tag, members in group_members(tags, level).items():
        members = [m for m in members if m in returns.columns]
        if len(members) >= min_size:
            cols[tag] = average_returns(returns[members], method=method, caps=caps)
    return pd.DataFrame(cols, index=returns.index)


# ============================================================
# Putting it together
# ============================================================
def _caps_for(data: ComparisonData, method: str) -> Optional[pd.DataFrame]:
    if method != 'cap':
        return None
    key = 'caps'
    if key not in data._cache:
        shares = shares_panel(data.fundamentals, data.prices.index, data.prices.columns)
        data._cache[key] = market_caps(data.prices, shares)
    return data._cache[key]


def benchmark_returns(data: ComparisonData, method: str = 'equal') -> pd.DataFrame:
    """Daily returns of every benchmark, date × benchmark name.

    Columns: each benchmark ETF by symbol (when stored), ``universe``, and one
    column per qualifying industry and sector group (``industry:<tag>``,
    ``sector:<tag>``). Dates are the union of member and ETF trading days.
    """
    caps = _caps_for(data, method)
    cols = {}
    etf = daily_returns(data.benchmark_prices)
    for sym in etf.columns:
        cols[sym] = etf[sym]
    cols['universe'] = universe_returns(data.returns, method=method, caps=caps)
    for level in PEER_LEVELS:
        grp = group_return_panel(data.returns, data.tags, level, method=method, caps=caps)
        for tag in grp.columns:
            cols[f'{level}:{tag}'] = grp[tag]
    out = pd.DataFrame(cols)
    return out.sort_index()


def benchmark_indices(data: ComparisonData, method: str = 'equal',
                      start=None, end=None) -> pd.DataFrame:
    """Benchmark index levels (base 100) over ``[start, end]``.

    Each column is rebased to ``INDEX_BASE`` at its first value inside the
    window, so lines are comparable from the window start.
    """
    r = benchmark_returns(data, method=method)
    if start is not None or end is not None:
        r = r.loc[start:end]
    return pd.DataFrame({c: index_from_returns(r[c]) for c in r.columns}, index=r.index)


def stock_vs_benchmarks(data: ComparisonData, symbol: str, method: str = 'equal',
                        peer_groups: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """Daily returns of one stock beside the series it is compared against.

    Columns: ``stock``, each benchmark ETF, ``universe`` (the stock left out)
    and ``peers`` (its resolved peer group, the stock left out). Use
    ``index_from_returns`` on any column for a chart line.
    """
    if symbol not in data.returns.columns:
        raise KeyError(f"{symbol!r} has no prices in watchlist {data.list_name!r}")
    caps = _caps_for(data, method)
    if peer_groups is None:
        peer_groups = resolve_peer_groups(data.tags, data.returns.columns)
    cols = {'stock': data.returns[symbol]}
    etf = daily_returns(data.benchmark_prices)
    for sym in etf.columns:
        cols[sym] = etf[sym]
    cols['universe'] = universe_returns(data.returns, method=method, caps=caps,
                                        exclude=[symbol])
    cols['peers'] = peer_returns(data.returns, peer_groups, symbol, method=method,
                                 caps=caps)
    return pd.DataFrame(cols).sort_index()
