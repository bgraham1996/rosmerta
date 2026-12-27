"""Market vs asset comparison over data already stored in PostgreSQL.

Read-only, like ``dividend_analysis``: it loads daily closes, tags and
fundamentals that the ``price_retrival`` fetchers have persisted, and builds
the **averages a stock is compared against**. It never writes to the DB.
Design: ``project/design/price-models.md``.

Three kinds of benchmark (design decision D1):

- **External index ETFs** (SPY, XLV): ordinary ``stocks`` rows in the
  ``benchmarks`` watchlist, never in ``core``, so they never count towards the
  universe average. Seed them with ``db/db_scripts/seeds/benchmarks_watchlist.sql``,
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

import logging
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
    'XLK': 'Technology Select Sector (technology)',
    'XLF': 'Financial Select Sector (financials)',
    'XLE': 'Energy Select Sector (energy)',
    'XLI': 'Industrial Select Sector (industrials)',
    'XLB': 'Materials Select Sector (materials)',
    'XLU': 'Utilities Select Sector (utilities)',
    'XLP': 'Consumer Staples Select Sector (consumer staples)',
    'XLY': 'Consumer Discretionary Select Sector (consumer discretionary)',
    'XLRE': 'Real Estate Select Sector (real estate, from 2015)',
    'XLC': 'Communication Services Select Sector (communication services, from 2018)',
}
#: ETFs every stock is compared against in ``stock_vs_benchmarks``: the market,
#: plus XLV because ~40% of ``core`` is healthcare.
CORE_BENCHMARKS = ('SPY', 'XLV')
#: ``sector`` tag -> its SPDR Select Sector ETF (all stored in ``benchmarks``).
SECTOR_ETFS = {
    'communication_services': 'XLC',
    'consumer_discretionary': 'XLY',
    'consumer_staples': 'XLP',
    'energy': 'XLE',
    'financials': 'XLF',
    'healthcare': 'XLV',
    'industrials': 'XLI',
    'materials': 'XLB',
    'real_estate': 'XLRE',
    'technology': 'XLK',
    'utilities': 'XLU',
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


#: Fundamentals columns the valuation multiples use (a superset of what
#: ``dividend_analysis.load_fundamentals`` reads).
FUNDAMENTAL_COLUMNS = [
    'symbol', 'period_end', 'period_type', 'fiscal_year',
    'revenue', 'net_income', 'eps_diluted', 'operating_cash_flow', 'capex',
    'free_cash_flow', 'total_equity', 'total_debt', 'cash_and_equivalents',
    'shares_outstanding',
    # read by price_models/fundamental_metrics.py (financials-coverage D8)
    'gross_profit', 'operating_income', 'total_assets',
]

_FUNDAMENTALS_SQL = f"""
SELECT s.symbol, {', '.join('f.' + c for c in FUNDAMENTAL_COLUMNS[1:])}
FROM fundamentals f
JOIN watchlist_members wm ON wm.stock_id = f.stock_id AND wm.list_name = %s
JOIN stocks s ON s.stock_id = f.stock_id
ORDER BY s.symbol, f.period_end
"""


def load_fundamentals(conn, list_name: str) -> pd.DataFrame:
    """Every fundamentals row for a watchlist (``FUNDAMENTAL_COLUMNS``)."""
    df = da._query(conn, _FUNDAMENTALS_SQL, (list_name,), FUNDAMENTAL_COLUMNS)
    df['period_end'] = pd.to_datetime(df['period_end'])
    for col in FUNDAMENTAL_COLUMNS[4:]:
        df[col] = da._to_float(df[col])
    return df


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
        fundamentals=load_fundamentals(conn, list_name),
    )
    warn_mixed_currencies(data.members, list_name)
    _CACHE[key] = (now, data)
    return data


def member_currencies(members: pd.DataFrame) -> dict:
    """``{currency: [symbols]}`` over a watchlist's members (missing = ``'?'``)."""
    if members.empty or 'currency' not in members:
        return {}
    cur = members['currency'].fillna('?').astype(str).str.upper()
    return {c: sorted(members.loc[cur == c, 'symbol']) for c in sorted(cur.unique())}


def warn_mixed_currencies(members: pd.DataFrame, list_name: str = '') -> Optional[str]:
    """Log (and return) a warning when a watchlist's members trade in more than
    one currency. Averages, ranks and multiples across currencies would mix
    units silently, so nothing here converts; the guard makes it visible
    (design cross-currency.md D6). None when they all share one."""
    by = member_currencies(members)
    if len(by) <= 1:
        return None
    main = max(by, key=lambda c: len(by[c]))
    odd = {c: syms for c, syms in by.items() if c != main}
    msg = (f"watchlist {list_name!r} mixes currencies: most members are {main}, but "
           + '; '.join(f"{c}: {', '.join(syms)}" for c, syms in odd.items())
           + ". Cross-sectional comparisons don't convert currencies.")
    logging.getLogger(__name__).warning(msg)
    return msg


def combine_comparison_data(datas: Iterable[ComparisonData],
                            list_name: Optional[str] = None) -> ComparisonData:
    """Union of several watchlists' data, each symbol once.

    ``members`` gains a ``lists`` column naming every watchlist a symbol is in
    (e.g. ``'core, holdings'``). Benchmark closes come from the first. Pure.
    """
    datas = list(datas)
    if not datas:
        raise ValueError('combine_comparison_data needs at least one ComparisonData')
    name = list_name or '+'.join(d.list_name for d in datas)
    members = []
    for d in datas:
        m = d.members.copy()
        m['lists'] = d.list_name
        members.append(m)
    members = pd.concat(members, ignore_index=True)
    lists = members.groupby('symbol', sort=False)['lists'].agg(
        lambda s: ', '.join(dict.fromkeys(s)))
    members = members.drop_duplicates('symbol').drop(columns='lists')
    members['lists'] = members['symbol'].map(lists)

    def union(frames):
        # Whole-row de-dup: a symbol in two lists has identical rows in both,
        # while distinct rows within one list (e.g. restated periods) survive.
        out = pd.concat([f for f in frames if not f.empty] or [frames[0]], ignore_index=True)
        return out.drop_duplicates().reset_index(drop=True)

    return ComparisonData(
        list_name=name,
        members=members.reset_index(drop=True),
        closes=union([d.closes for d in datas]),
        benchmark_closes=datas[0].benchmark_closes,
        tags=union([d.tags for d in datas]),
        fundamentals=union([d.fundamentals for d in datas]),
    )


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
    if fundamentals.empty:
        return pd.DataFrame(np.nan, index=dates, columns=list(symbols), dtype=float)
    f = clean_shares(fundamentals)
    f = f.assign(known_from=known_from(f, lag_days))
    f = f[f['shares_outstanding'] > 0]
    values, _ = asof_panel(f, 'shares_outstanding', dates, symbols)
    return values


def asof_panel(table: pd.DataFrame, column: str, dates: pd.DatetimeIndex,
               symbols: Iterable[str], max_age_days: Optional[int] = None):
    """Point-in-time panel of one fundamentals column (date × symbol).

    ``table`` needs ``symbol, period_end, known_from`` and ``column``. On each
    date the value is the one from the **newest period_end** among rows known
    by then (a late annual filing never overwrites a newer quarter), carried
    forward. With ``max_age_days``, values whose ``period_end`` is older than
    that on a given date are dropped (NaN) rather than used stale.

    Returns ``(values, period_ends)``, both date × symbol.
    """
    symbols = list(symbols)
    values = pd.DataFrame(np.nan, index=dates, columns=symbols, dtype=object)
    ends = pd.DataFrame(pd.NaT, index=dates, columns=symbols, dtype='datetime64[ns]')
    t = table.dropna(subset=[column, 'known_from']) if not table.empty else table
    for sym, g in (t.groupby('symbol') if not t.empty else []):
        if sym not in values.columns:
            continue
        g = g.sort_values(['known_from', 'period_end'])
        g = g[g['period_end'] == g['period_end'].cummax()]
        last = g.groupby('known_from')[[column, 'period_end']].last()
        idx = dates.union(last.index)
        values[sym] = last[column].reindex(idx).ffill().reindex(dates).values
        ends[sym] = last['period_end'].reindex(idx).ffill().reindex(dates).values
    if max_age_days is not None:
        age = ends.apply(lambda col: (col.index - col).dt.days)
        stale = age > max_age_days
        values = values.mask(stale)
        ends = ends.mask(stale)
    numeric = pd.api.types.is_numeric_dtype(t[column]) if not t.empty else True
    if numeric:
        values = values.astype(float)
    return values, ends


#: Share counts below this are placeholders (prod has rows of exactly 100, e.g.
#: GEHC and VTRS before their spin-off / merger closed) and are dropped.
MIN_SHARES = 1e6
#: Split ratios recognised in the share-count history (and their reverses).
SPLIT_RATIOS = (2, 3, 4, 5, 6, 8, 10, 15, 20, 25, 30, 40, 50)
#: A period-to-period share ratio within this of a split ratio counts as a split.
SPLIT_TOLERANCE = 0.03
#: After split adjustment, counts more than this factor from the stock's median
#: are treated as bad data and dropped.
SHARE_OUTLIER_FACTOR = 3.0


def clean_shares(fundamentals: pd.DataFrame) -> pd.DataFrame:
    """Put ``shares_outstanding`` on today's split basis and drop bad counts.

    Prices from IB are split-adjusted, but stored share counts mix bases:
    EDGAR sometimes restates them after a split and sometimes doesn't (prod:
    GOOGL's Q1-2022 row is pre-split while its 2021 rows are post-split;
    NVDA's 2021 rows predate its 2024 10:1 split). Walking each stock's
    history from newest to oldest, a period-to-period jump matching a split
    ratio in ``SPLIT_RATIOS`` (within ``SPLIT_TOLERANCE``) rescales every
    earlier count. Placeholders below ``MIN_SHARES`` and counts still more than
    ``SHARE_OUTLIER_FACTOR`` from the stock's median afterwards become NaN.

    Limitation: a merger that exactly doubles the share count (VTRS 2020:
    601M → 1,208M) looks like a 2:1 split and gets the same rescaling.
    """
    if fundamentals.empty or 'shares_outstanding' not in fundamentals.columns:
        return fundamentals
    f = fundamentals.copy()
    sh = f['shares_outstanding'].where(f['shares_outstanding'] >= MIN_SHARES)
    f['shares_outstanding'] = sh
    for sym, g in f.dropna(subset=['shares_outstanding']).groupby('symbol'):
        per_end = g.groupby('period_end')['shares_outstanding'].last().sort_index()
        factors = pd.Series(1.0, index=per_end.index)
        cum = 1.0
        vals = per_end.to_numpy()
        for i in range(len(vals) - 1, 0, -1):
            r = vals[i] / vals[i - 1]
            for k in SPLIT_RATIOS:
                if abs(r / k - 1.0) <= SPLIT_TOLERANCE:
                    cum *= k
                    break
                if abs(r * k - 1.0) <= SPLIT_TOLERANCE:
                    cum /= k
                    break
            factors.iloc[i - 1] = cum
        rows = f['symbol'] == sym
        f.loc[rows, 'shares_outstanding'] = (
            f.loc[rows, 'shares_outstanding']
            * f.loc[rows, 'period_end'].map(factors).fillna(1.0).to_numpy())
        adj = f.loc[rows, 'shares_outstanding']
        med = adj.median()
        if pd.notna(med) and med > 0:
            off = (adj > med * SHARE_OUTLIER_FACTOR) | (adj < med / SHARE_OUTLIER_FACTOR)
            f.loc[adj[off].index, 'shares_outstanding'] = np.nan
    return f


def known_from(fundamentals: pd.DataFrame, lag_days: Optional[dict] = None) -> pd.Series:
    """Date each fundamentals row counts as public (design decision D7).

    ``period_end`` + the 10-K lag for annual figures, else the 10-Q lag. A
    quarterly row sharing its ``period_end`` with an ``FY`` row of the same
    stock is the fourth quarter, published (or derived) from the 10-K, so it
    gets the annual lag too.
    """
    lag_days = lag_days or FILING_LAG_DAYS
    f = fundamentals
    if f.empty:
        return pd.Series(pd.NaT, index=f.index, dtype='datetime64[ns]')
    fy_ends = set(zip(f.loc[f['period_type'] == 'FY', 'symbol'],
                      f.loc[f['period_type'] == 'FY', 'period_end']))
    annual = [pt == 'FY' or (sym, pe) in fy_ends
              for sym, pe, pt in zip(f['symbol'], f['period_end'], f['period_type'])]
    lag = np.where(annual, lag_days['FY'], lag_days['Q'])
    return f['period_end'] + pd.to_timedelta(lag, unit='D')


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


def sector_etf_for(tags: pd.DataFrame, symbol: str) -> Optional[str]:
    """The SPDR sector ETF for ``symbol``'s ``sector`` tag, or None.

    A stock with several sector tags takes the alphabetically first one that
    has an ETF in ``SECTOR_ETFS``.
    """
    if tags is None or tags.empty or 'category' not in tags.columns:
        return None
    for tag, members in sorted(group_members(tags, 'sector').items()):
        if symbol in members and tag in SECTOR_ETFS:
            return SECTOR_ETFS[tag]
    return None


def stock_vs_benchmarks(data: ComparisonData, symbol: str, method: str = 'equal',
                        peer_groups: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """Daily returns of one stock beside the series it is compared against.

    Columns: ``stock``, the stored ``CORE_BENCHMARKS`` ETFs (SPY, XLV) and the
    stock's own sector ETF (``sector_etf_for``), ``universe`` (the stock left
    out) and ``peers`` (its resolved peer group, the stock left out). The other
    sector ETFs are left out so the chart stays readable; ``benchmark_returns``
    has them all. Use ``index_from_returns`` on any column for a chart line.
    """
    if symbol not in data.returns.columns:
        raise KeyError(f"{symbol!r} has no prices in watchlist {data.list_name!r}")
    caps = _caps_for(data, method)
    if peer_groups is None:
        peer_groups = resolve_peer_groups(data.tags, data.returns.columns)
    cols = {'stock': data.returns[symbol]}
    etf = daily_returns(data.benchmark_prices)
    wanted = list(CORE_BENCHMARKS)
    own = sector_etf_for(data.tags, symbol)
    if own and own not in wanted:
        wanted.append(own)
    for sym in wanted:
        if sym in etf.columns:
            cols[sym] = etf[sym]
    cols['universe'] = universe_returns(data.returns, method=method, caps=caps,
                                        exclude=[symbol])
    cols['peers'] = peer_returns(data.returns, peer_groups, symbol, method=method,
                                 caps=caps)
    return pd.DataFrame(cols).sort_index()


# ============================================================
# Asset vs benchmark: relative metrics
# ============================================================
#: Excess-return windows, as calendar offsets back from ``as_of``.
WINDOWS = {
    '1m': pd.DateOffset(months=1),
    '3m': pd.DateOffset(months=3),
    '6m': pd.DateOffset(months=6),
    '1y': pd.DateOffset(years=1),
    '3y': pd.DateOffset(years=3),
}
#: A window return needs data from within this many days of the window's
#: start and end; otherwise it is NaN rather than a partial-window figure.
WINDOW_TOLERANCE_DAYS = 7
#: Look-back for beta, alpha, correlation, capture, volatility ratio and
#: drawdowns, on weekly returns (design decision D4).
RISK_YEARS = 2
#: Fewer aligned weeks than this in the look-back gives NaN risk metrics.
MIN_WEEKS = 52
WEEKS_PER_YEAR = 52
#: Weekly bars end on Friday (the US trading week).
WEEK_RULE = 'W-FRI'

RELATIVE_COLUMNS = (
    ['symbol', 'benchmark', 'as_of']
    + [f'excess_{k}' for k in WINDOWS]
    + ['return_1y', 'benchmark_return_1y', 'rs_percentile_1y',
       'beta', 'alpha', 'correlation', 'r_squared', 'volatility_ratio',
       'up_capture', 'down_capture', 'max_drawdown', 'benchmark_max_drawdown',
       'weeks']
    + [f'excess_{k}_rank' for k in WINDOWS]
    + ['alpha_rank']
)


def benchmark_series(data: ComparisonData, symbol: str, benchmark: str = 'universe',
                     method: str = 'equal',
                     peer_groups: Optional[pd.DataFrame] = None) -> pd.Series:
    """Daily returns of what ``symbol`` is measured against.

    ``benchmark``: ``'universe'`` (the watchlist average, the stock left out),
    ``'peers'`` (its resolved peer group, the stock left out), or a benchmark
    ETF symbol such as ``'SPY'`` (must be stored in the benchmarks watchlist).
    """
    caps = _caps_for(data, method)
    if benchmark == 'universe':
        out = universe_returns(data.returns, method=method, caps=caps, exclude=[symbol])
    elif benchmark == 'peers':
        if peer_groups is None:
            peer_groups = resolve_peer_groups(data.tags, data.returns.columns)
        out = peer_returns(data.returns, peer_groups, symbol, method=method, caps=caps)
    else:
        etf = daily_returns(data.benchmark_prices)
        if benchmark not in etf.columns:
            raise KeyError(
                f"benchmark {benchmark!r} has no stored prices: seed "
                f"db/db_scripts/seeds/benchmarks_watchlist.sql and fetch the "
                f"{BENCHMARK_LIST!r} watchlist")
        out = etf[benchmark]
    return out.rename(benchmark)


def window_return(returns: pd.Series, start, end,
                  tolerance_days: int = WINDOW_TOLERANCE_DAYS) -> float:
    """Compound return over ``(start, end]``.

    NaN when the series doesn't cover the window: its first return is more
    than ``tolerance_days`` after ``start`` (history too short) or its last
    return in the window is more than ``tolerance_days`` before ``end``
    (stale or delisted).
    """
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    tol = pd.Timedelta(days=tolerance_days)
    first = returns.first_valid_index()
    r = returns.loc[(returns.index > start) & (returns.index <= end)].dropna()
    if first is None or r.empty or first > start + tol or r.index[-1] < end - tol:
        return float('nan')
    return float((1.0 + r).prod() - 1.0)


def aligned_returns(stock: pd.Series, bench: pd.Series) -> pd.DataFrame:
    """Daily returns on the days both series have one: columns ``stock, bench``."""
    return pd.concat([stock.rename('stock'), bench.rename('bench')], axis=1).dropna()


def weekly_returns(daily, rule: str = WEEK_RULE):
    """Compound daily returns into weekly ones (weeks ending Friday).

    Weeks with no daily return are dropped, not counted as flat.
    """
    out = (1.0 + daily).resample(rule).prod(min_count=1) - 1.0
    return out.dropna(how='all')


def relative_strength(stock: pd.Series, bench: pd.Series, start=None,
                      end=None) -> pd.Series:
    """Relative-strength line: stock growth ÷ benchmark growth × 100.

    Built on the days both have a return, over ``(start, end]`` (the same
    half-open window as ``window_return``): 100 means level with the
    benchmark since the close before the first day, and a rising line means
    the stock is beating it.
    """
    d = _window(aligned_returns(stock, bench), start, end)
    if d.empty:
        return pd.Series(dtype=float, name='relative_strength')
    rs = _growth(d['stock']) / _growth(d['bench']) * INDEX_BASE
    return rs.rename('relative_strength')


def _window(df, start=None, end=None):
    """Rows in ``(start, end]``; either bound may be None."""
    mask = pd.Series(True, index=df.index)
    if start is not None:
        mask &= df.index > pd.Timestamp(start)
    if end is not None:
        mask &= df.index <= pd.Timestamp(end)
    return df.loc[mask.values]


def _growth(returns: pd.Series) -> pd.Series:
    """Growth of 1 from the close before the first return (every return counts)."""
    return (1.0 + returns.fillna(0.0)).cumprod()


def _drawdown_from_returns(returns: pd.Series) -> float:
    """Max drawdown of the growth path, counting falls from the starting 1."""
    level = _growth(returns)
    return float(min(0.0, (level / np.maximum(level.cummax(), 1.0) - 1.0).min()))


def max_drawdown(level: pd.Series) -> float:
    """Largest peak-to-trough fall of an index or price series (≤ 0)."""
    s = level.dropna()
    if s.empty:
        return float('nan')
    return float((s / s.cummax() - 1.0).min())


def risk_metrics(stock: pd.Series, bench: pd.Series, as_of,
                 years: int = RISK_YEARS, min_weeks: int = MIN_WEEKS) -> dict:
    """Beta, annualised alpha, correlation, R², volatility ratio, up/down
    capture and drawdowns over the ``years`` up to ``as_of``.

    Regressions use weekly returns on aligned days (D4). Capture ratios are
    the stock's mean weekly return in the benchmark's up (down) weeks over the
    benchmark's mean in those weeks: above 1 up and below 1 down is the
    profile a long-only buyer wants. Drawdowns are on daily data.
    """
    as_of = pd.Timestamp(as_of)
    start = as_of - pd.DateOffset(years=years)
    d = _window(aligned_returns(stock, bench), start, as_of)
    w = weekly_returns(d).dropna()
    out = {k: float('nan') for k in (
        'beta', 'alpha', 'correlation', 'r_squared', 'volatility_ratio',
        'up_capture', 'down_capture', 'max_drawdown', 'benchmark_max_drawdown')}
    out['weeks'] = int(len(w))
    if not d.empty:
        out['max_drawdown'] = _drawdown_from_returns(d['stock'])
        out['benchmark_max_drawdown'] = _drawdown_from_returns(d['bench'])
    if len(w) < min_weeks:
        return out
    s, b = w['stock'], w['bench']
    var_b = b.var()
    if var_b > 0:
        beta = s.cov(b) / var_b
        out['beta'] = float(beta)
        out['alpha'] = float((s.mean() - beta * b.mean()) * WEEKS_PER_YEAR)
        corr = s.corr(b)
        out['correlation'] = float(corr)
        out['r_squared'] = float(corr ** 2)
        out['volatility_ratio'] = float(s.std() / b.std())
    up, down = b > 0, b < 0
    if up.any():
        out['up_capture'] = float(s[up].mean() / b[up].mean())
    if down.any():
        out['down_capture'] = float(s[down].mean() / b[down].mean())
    return out


def rolling_beta(stock: pd.Series, bench: pd.Series,
                 weeks: int = RISK_YEARS * WEEKS_PER_YEAR,
                 min_weeks: int = MIN_WEEKS) -> pd.Series:
    """Beta on a rolling window of weekly returns (for charts)."""
    w = weekly_returns(aligned_returns(stock, bench)).dropna()
    cov = w['stock'].rolling(weeks, min_periods=min_weeks).cov(w['bench'])
    var = w['bench'].rolling(weeks, min_periods=min_weeks).var()
    return (cov / var.where(var > 0)).rename('beta')


def percentile_rank(values: pd.Series) -> pd.Series:
    """Cross-sectional percentile rank in (0, 1], highest value = 1; NaN stays NaN."""
    return values.rank(pct=True)


def relative_metrics(data: ComparisonData, benchmark: str = 'universe',
                     method: str = 'equal', as_of=None,
                     symbols: Optional[Iterable[str]] = None) -> pd.DataFrame:
    """One row per stock measuring it against ``benchmark`` (``RELATIVE_COLUMNS``).

    ``benchmark`` is ``'universe'``, ``'peers'`` or a stored ETF symbol (see
    ``benchmark_series``); the stock is always left out of an internal
    average. ``as_of`` defaults to the latest close in the data. Excess return
    is the stock's window return minus the benchmark's over the same window.
    ``*_rank`` columns rank each stock across the watchlist (1 = best).
    """
    returns = data.returns
    as_of = pd.Timestamp(as_of) if as_of is not None else returns.index.max()
    peer_groups = (resolve_peer_groups(data.tags, returns.columns)
                   if benchmark == 'peers' else None)
    rows = []
    for sym in (list(symbols) if symbols is not None else list(returns.columns)):
        s = returns[sym].loc[:as_of]
        b = benchmark_series(data, sym, benchmark, method=method,
                             peer_groups=peer_groups).loc[:as_of]
        row = {'symbol': sym, 'benchmark': benchmark, 'as_of': as_of}
        for k, off in WINDOWS.items():
            sr = window_return(s, as_of - off, as_of)
            br = window_return(b, as_of - off, as_of)
            row[f'excess_{k}'] = sr - br
            if k == '1y':
                row['return_1y'], row['benchmark_return_1y'] = sr, br
        rs = relative_strength(s, b, start=as_of - WINDOWS['1y'], end=as_of)
        row['rs_percentile_1y'] = (float((rs <= rs.iloc[-1]).mean())
                                   if not rs.empty else float('nan'))
        row.update(risk_metrics(s, b, as_of))
        rows.append(row)
    if not rows:
        return pd.DataFrame(columns=RELATIVE_COLUMNS)
    df = pd.DataFrame(rows)
    for k in WINDOWS:
        df[f'excess_{k}_rank'] = percentile_rank(df[f'excess_{k}'])
    df['alpha_rank'] = percentile_rank(df['alpha'])
    return df[RELATIVE_COLUMNS]


# ============================================================
# Valuation multiples (point-in-time TTM fundamentals)
# ============================================================
#: Income-statement / cash-flow fields summed to trailing twelve months.
FLOW_FIELDS = ('revenue', 'net_income', 'free_cash_flow')
#: Balance-sheet fields taken as at the period end.
STOCK_FIELDS = ('total_equity', 'total_debt', 'cash_and_equivalents', 'shares_outstanding')
#: Four consecutive quarters: days from the first to the last period end
#: (three quarters apart ≈ 273; fiscal calendars drift a little).
QUARTER_SPAN_DAYS = (240, 310)
#: A prior-year quarter matches if it ends within this many days of 365 earlier.
YEAR_MATCH_DAYS = 14
#: A quarter can be bridged from an annual figure ending at most this long before.
FY_BRIDGE_MAX_DAYS = 290
#: A TTM or balance-sheet figure whose period ended longer ago than this isn't used.
MAX_FUNDAMENTAL_AGE_DAYS = 450
#: Price multiples (NaN when the denominator is ≤ 0) and yields (kept when negative).
MULTIPLES = ('pe', 'ps', 'pfcf', 'pb', 'ev_sales')
YIELDS = ('earnings_yield', 'fcf_yield')
#: Own-history look-back for medians and percentiles.
HISTORY_YEARS = 5
#: Own-history percentiles need at least this many daily values.
MIN_HISTORY_DAYS = 250
#: A peer median needs at least this many peers with a value.
MIN_PEER_VALUES = 3


def _dedupe_periods(rows: pd.DataFrame) -> pd.DataFrame:
    """One row per period_end: the last non-null value of each column."""
    return rows.sort_values('period_end').groupby('period_end').last()


def _ttm_flow(quarters: pd.Series, annual: pd.Series, ends: Iterable) -> list:
    """TTM value and basis at each period end, for one stock and one field.

    In order of preference:

    1. ``quarters``: the last four consecutive quarters, all present.
    2. ``annual``: the period end *is* a fiscal year end with a value.
    3. ``annual+ytd``: the latest annual figure, plus the quarters since, minus
       the same quarters a year earlier. Prod needs this for cash flow, where
       10-Qs give only year-to-date figures and so most Q2–Q4 rows are empty.

    Labels (Q1..Q4) are not trusted; quarters are matched by period end.
    """
    qv = quarters.sort_index()
    known = qv.dropna()
    av = annual.dropna().sort_index()
    lo, hi = QUARTER_SPAN_DAYS
    out = []
    for end in ends:
        val, basis = np.nan, None
        if end in qv.index:
            last4 = qv.loc[:end].iloc[-4:]
            span = (last4.index[-1] - last4.index[0]).days if len(last4) == 4 else -1
            if len(last4) == 4 and last4.notna().all() and lo <= span <= hi:
                val, basis = float(last4.sum()), 'quarters'
        if basis is None and end in av.index:
            val, basis = float(av[end]), 'annual'
        if basis is None and end in qv.index:
            prior = av.loc[:end - pd.Timedelta(days=1)]
            if not prior.empty and (end - prior.index[-1]).days <= FY_BRIDGE_MAX_DAYS:
                fy_end = prior.index[-1]
                since = qv.loc[(qv.index > fy_end) & (qv.index <= end)]
                if not since.empty and since.notna().all():
                    year_ago = []
                    for e in since.index:
                        gap = abs(known.index - (e - pd.Timedelta(days=365)))
                        ok = gap <= pd.Timedelta(days=YEAR_MATCH_DAYS)
                        if not ok.any():
                            break
                        year_ago.append(known.iloc[int(np.argmin(gap))])
                    else:
                        val = float(prior.iloc[-1] + since.sum() - sum(year_ago))
                        basis = 'annual+ytd'
        out.append((val, basis))
    return out


TTM_COLUMNS = (['symbol', 'period_end', 'known_from']
               + list(FLOW_FIELDS) + [f'{f}_basis' for f in FLOW_FIELDS]
               + [f'{f}_fy' for f in FLOW_FIELDS]
               + list(STOCK_FIELDS))


def ttm_columns(flow_fields=FLOW_FIELDS, stock_fields=STOCK_FIELDS) -> list:
    """``ttm_table``'s columns for the given field sets."""
    return (['symbol', 'period_end', 'known_from'] + list(flow_fields)
            + [f'{f}_basis' for f in flow_fields] + [f'{f}_fy' for f in flow_fields]
            + list(stock_fields))


def growth_pair(table: pd.DataFrame, field_: str, i, j) -> tuple:
    """``field_`` at rows ``i`` (now) and ``j`` (a year earlier) of one stock's
    ``ttm_table``, on comparable terms.

    Between two fiscal year ends it's the two full-year rows, which carry the
    latest restatement. The quarters stay on the basis they were settled on, so
    after a spin-off their sum isn't what the next year compares with (BDX
    2025: 21.8 bn as sold, 18.5 bn restated). Otherwise it's the TTM sums.
    """
    if j is None:
        return table.at[i, field_], np.nan
    full = table.at[i, f'{field_}_fy'], table.at[j, f'{field_}_fy']
    if pd.notna(full[0]) and pd.notna(full[1]):
        return full
    return table.at[i, field_], table.at[j, field_]


def ttm_table(fundamentals: pd.DataFrame, flow_fields=FLOW_FIELDS,
              stock_fields=STOCK_FIELDS) -> pd.DataFrame:
    """Trailing-twelve-month flows and period-end balances, per stock and period.

    ``flow_fields`` / ``stock_fields`` default to what the multiples need;
    ``fundamental_metrics`` asks for more (gross profit, operating income, OCF,
    total assets).

    One row per distinct ``period_end`` (quarter or fiscal year), with
    ``known_from`` per design decision D7 and a ``<field>_basis`` saying how
    each TTM flow was built (see ``_ttm_flow``), and ``<field>_fy``, the full-year
    row's own figure at a fiscal year end (for ``growth_pair``). ``free_cash_flow`` falls back
    to operating cash flow − capex where only those are stored. Share counts
    go through ``clean_shares`` (today's split basis, bad counts dropped).
    """
    flow_fields, stock_fields = tuple(flow_fields), tuple(stock_fields)
    columns = ttm_columns(flow_fields, stock_fields)
    if fundamentals.empty:
        return pd.DataFrame(columns=columns)
    f = clean_shares(fundamentals)
    if {'operating_cash_flow', 'capex'} <= set(f.columns):
        f['free_cash_flow'] = f['free_cash_flow'].fillna(
            f['operating_cash_flow'] - f['capex'])
    f['known_from'] = known_from(f)
    for c in flow_fields + stock_fields:
        if c not in f.columns:
            f[c] = np.nan
    rows = []
    for sym, g in f.groupby('symbol'):
        is_fy = g['period_type'] == 'FY'
        q = _dedupe_periods(g[~is_fy])
        a = _dedupe_periods(g[is_fy])
        allp = _dedupe_periods(g)
        ends = list(allp.index)
        kf = g.groupby('period_end')['known_from'].max()
        table = pd.DataFrame({'symbol': sym, 'period_end': ends,
                              'known_from': kf.reindex(ends).values})
        for field_ in flow_fields:
            res = _ttm_flow(q[field_] if field_ in q else pd.Series(dtype=float),
                            a[field_] if field_ in a else pd.Series(dtype=float), ends)
            table[field_] = [v for v, _ in res]
            table[f'{field_}_basis'] = [b for _, b in res]
            table[f'{field_}_fy'] = a[field_].reindex(ends).astype(float).values
        for field_ in stock_fields:
            table[field_] = allp[field_].reindex(ends).values
        rows.append(table)
    return pd.concat(rows, ignore_index=True)[columns]


def multiples_panels(data: ComparisonData) -> dict:
    """Daily point-in-time valuation panels (date × symbol), cached on ``data``.

    Keys: ``market_cap``, ``MULTIPLES`` (``pe`` = market cap / TTM net income,
    ``ps``, ``pfcf``, ``pb`` = market cap / equity, ``ev_sales`` with EV =
    market cap + debt − cash), ``YIELDS`` (TTM net income or FCF / market cap),
    the TTM inputs (``revenue``, ``net_income``, ``free_cash_flow``), and
    ``fundamentals_end`` / ``fcf_basis`` for staleness and provenance.

    Every input counts only from its ``known_from`` date (no look-ahead), and
    only while its period ended within ``MAX_FUNDAMENTAL_AGE_DAYS``. Multiples
    with a non-positive denominator (losses, negative equity or EV) are NaN;
    the yields keep negative values. Each balance-sheet field uses its latest
    known value (within the age limit), so a quarter that omits debt falls back
    to the previous debt figure; with no debt figure at all EV is NaN rather
    than computed with zero debt.
    """
    if 'multiples' in data._cache:
        return data._cache['multiples']
    prices = data.prices
    dates, syms = prices.index, prices.columns
    table = ttm_table(data.fundamentals)
    p = {}
    for field_ in FLOW_FIELDS + STOCK_FIELDS:
        p[field_], ends = asof_panel(table, field_, dates, syms, MAX_FUNDAMENTAL_AGE_DAYS)
        if field_ == 'net_income':
            p['fundamentals_end'] = ends
    p['fcf_basis'], _ = asof_panel(table.dropna(subset=['free_cash_flow']),
                                   'free_cash_flow_basis', dates, syms,
                                   MAX_FUNDAMENTAL_AGE_DAYS)

    def positive(x):
        return x.where(x > 0)

    mcap = positive(prices * p['shares_outstanding'])
    ev = positive(mcap + p['total_debt'] - p['cash_and_equivalents'])
    panels = {
        'market_cap': mcap,
        'pe': mcap / positive(p['net_income']),
        'ps': mcap / positive(p['revenue']),
        'pfcf': mcap / positive(p['free_cash_flow']),
        'pb': mcap / positive(p['total_equity']),
        'ev_sales': ev / positive(p['revenue']),
        'earnings_yield': p['net_income'] / mcap,
        'fcf_yield': p['free_cash_flow'] / mcap,
        'revenue': p['revenue'],
        'net_income': p['net_income'],
        'free_cash_flow': p['free_cash_flow'],
        'fundamentals_end': p['fundamentals_end'],
        'fcf_basis': p['fcf_basis'],
    }
    data._cache['multiples'] = panels
    return panels


def _peer_median(values: pd.Series, peers: Iterable[str]) -> float:
    v = values.reindex(list(peers)).dropna()
    return float(v.median()) if len(v) >= MIN_PEER_VALUES else float('nan')


MULTIPLE_COLUMNS = (
    ['symbol', 'as_of', 'peer_level', 'peer_group', 'market_cap']
    + [c for m in MULTIPLES for c in (m, f'{m}_5y_median', f'{m}_5y_percentile',
                                     f'{m}_peer_median', f'{m}_vs_peers',
                                     f'{m}_vs_history')]
    + [c for y in YIELDS for c in (y, f'{y}_peer_median', f'{y}_5y_median')]
    + ['revenue_ttm', 'net_income_ttm', 'fcf_ttm', 'fcf_basis',
       'fundamentals_end', 'fundamentals_age_days']
)


def multiples_snapshot(data: ComparisonData, as_of=None,
                       history_years: int = HISTORY_YEARS,
                       peer_groups: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per stock: each multiple now, against peers and its own history.

    ``<m>_vs_peers`` = multiple ÷ peer median − 1 (negative = cheaper than
    peers); ``<m>_vs_history`` = multiple ÷ own ``history_years`` median − 1;
    ``<m>_5y_percentile`` = share of the stock's own daily history at or below
    today's value (low = cheap vs itself). Peers are the resolved peer group,
    the stock left out (D2); a peer median needs ``MIN_PEER_VALUES`` values.
    ``as_of`` defaults to the latest close.
    """
    panels = multiples_panels(data)
    idx = data.prices.index
    if len(idx) == 0:
        return pd.DataFrame(columns=MULTIPLE_COLUMNS)
    as_of = pd.Timestamp(as_of) if as_of is not None else idx.max()
    day = idx[idx <= as_of].max()
    start = day - pd.DateOffset(years=history_years)
    if peer_groups is None:
        peer_groups = resolve_peer_groups(data.tags, data.prices.columns)
    groups = peer_groups.set_index('symbol')
    rows = []
    for sym in data.prices.columns:
        g = groups.loc[sym] if sym in groups.index else None
        peers = g['peers'] if g is not None else ()
        row = {'symbol': sym, 'as_of': day,
               'peer_level': g['level'] if g is not None else None,
               'peer_group': g['group'] if g is not None else None,
               'market_cap': panels['market_cap'].at[day, sym]}
        for m in MULTIPLES + YIELDS:
            cur = panels[m].at[day, sym]
            hist = panels[m][sym].loc[(panels[m].index > start) & (panels[m].index <= day)].dropna()
            med = float(hist.median()) if len(hist) >= MIN_HISTORY_DAYS else float('nan')
            peer_med = _peer_median(panels[m].loc[day], peers)
            row[m] = cur
            row[f'{m}_5y_median'] = med
            row[f'{m}_peer_median'] = peer_med
            if m in MULTIPLES:
                row[f'{m}_5y_percentile'] = (float((hist <= cur).mean())
                                             if len(hist) >= MIN_HISTORY_DAYS and pd.notna(cur)
                                             else float('nan'))
                row[f'{m}_vs_peers'] = cur / peer_med - 1.0
                row[f'{m}_vs_history'] = cur / med - 1.0
        end = panels['fundamentals_end'].at[day, sym]
        row.update({
            'revenue_ttm': panels['revenue'].at[day, sym],
            'net_income_ttm': panels['net_income'].at[day, sym],
            'fcf_ttm': panels['free_cash_flow'].at[day, sym],
            'fcf_basis': panels['fcf_basis'].at[day, sym],
            'fundamentals_end': end,
            'fundamentals_age_days': (day - end).days if pd.notna(end) else np.nan,
        })
        rows.append(row)
    return pd.DataFrame(rows)[MULTIPLE_COLUMNS]


def multiple_history(data: ComparisonData, symbol: str, multiple: str = 'pe',
                     peer_groups: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One stock's daily multiple beside its peer median (for charts).

    Columns ``stock`` and ``peer_median`` (NaN on days with fewer than
    ``MIN_PEER_VALUES`` peer values).
    """
    if multiple not in MULTIPLES + YIELDS:
        raise ValueError(f"multiple must be one of {MULTIPLES + YIELDS}")
    panel = multiples_panels(data)[multiple]
    if symbol not in panel.columns:
        raise KeyError(f"{symbol!r} has no prices in watchlist {data.list_name!r}")
    if peer_groups is None:
        peer_groups = resolve_peer_groups(data.tags, data.prices.columns)
    peers = [p for p in peer_groups.set_index('symbol').loc[symbol, 'peers']
             if p in panel.columns]
    pm = panel[peers].median(axis=1).where(panel[peers].notna().sum(axis=1) >= MIN_PEER_VALUES)
    return pd.DataFrame({'stock': panel[symbol], 'peer_median': pm})
