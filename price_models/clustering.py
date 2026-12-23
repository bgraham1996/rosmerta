"""Group similar stocks (exploratory, read-only). Two different questions:

- ``cluster_moves``: which stocks *move together*? From the correlations of
  their weekly returns, market average removed. For spotting concentration.
- ``cluster``: which stocks are *in a similar state* now (trend, volatility,
  stretch…)? A snapshot that changes week to week.

On prod (2026-12-23, six past dates) ``cluster_moves`` groups went on to
correlate more over the next 26 weeks than same-sector pairs did (0.18 against
0.13), and mostly held from quarter to quarter. ``cluster`` groups did neither.

``cluster`` takes one row of features per stock on one date (``features.sets``), and finds
groups with k-means or Ward's hierarchical method:

1. Stocks missing any feature are left out and reported, never filled in.
2. Each feature is standardised, and each *group* of features gets equal say:
   eight overlapping return windows shouldn't outvote two volatility ones.
3. ``k`` is the one with the best silhouette, unless given.

Numbers to judge a result by, since any data can be cut into groups:

- **silhouette**: −1 to 1. Under about 0.25 the groups run into each other.
- **agreement**: how alike k-means and Ward are (adjusted Rand index: 1 = the
  same groups, 0 = no better than chance). Low means the method, not the data,
  is deciding.
- ``comovement``: whether stocks in a cluster also *move* together. Clusters
  describe similar recent behaviour, which isn't the same thing.

Pure functions on DataFrames; ``sklearn`` is imported only when used.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd

METHODS = ('kmeans', 'ward')
K_RANGE = range(3, 11)
#: A smaller cluster is an outlier or a pair, not a group.
MIN_CLUSTER = 3
#: ``cluster_moves``: weeks of returns, the fewest a stock needs, and how many
#: groups. The silhouette is nearly flat in k there, so k is a choice; 8 was
#: about where groups stay large enough to read.
MOVES_WEEKS = 104
MOVES_MIN_WEEKS = 52
MOVES_K = 8


@dataclass
class ClusterResult:
    labels: pd.Series           # symbol -> cluster (1 = largest)
    k: int
    method: str
    silhouette: float
    stock_silhouette: pd.Series
    agreement: float            # adjusted Rand vs the other method at this k
    scores: pd.DataFrame        # per k tried: silhouette, smallest cluster
    profile: pd.DataFrame       # cluster × feature: mean percentile across stocks
    dropped: list               # symbols with a missing feature


def scaled(features: pd.DataFrame, groups: Optional[dict] = None) -> pd.DataFrame:
    """Standardised features, each group of columns weighted to count the same.
    Columns in no group count as a group of their own. Constant ones drop out."""
    std = features.std(ddof=0)
    usable = features.loc[:, std > 1e-12]
    z = (usable - usable.mean()) / usable.std(ddof=0)
    group_of = {c: g for g, columns in (groups or {}).items() for c in columns}
    owner = pd.Series([group_of.get(c, c) for c in z.columns], index=z.columns)
    return z / np.sqrt(owner.map(owner.value_counts()))


def _fit(x: np.ndarray, k: int, method: str, seed: int) -> np.ndarray:
    from sklearn.cluster import AgglomerativeClustering, KMeans
    if method == 'kmeans':
        return KMeans(k, n_init=20, random_state=seed).fit_predict(x)
    return AgglomerativeClustering(k, linkage='ward').fit_predict(x)


def _ordered(labels: np.ndarray, symbols: pd.Index) -> pd.Series:
    """Clusters renumbered 1, 2, … by size (ties: first symbol), so a re-run on
    the same data gives the same numbers."""
    s = pd.Series(labels, index=symbols)
    order = sorted(s.unique(), key=lambda c: (-(s == c).sum(), min(s.index[s == c])))
    return s.map({c: i + 1 for i, c in enumerate(order)}).rename('cluster')


def cluster(features: pd.DataFrame, k: Optional[int] = None, method: str = 'kmeans',
            groups: Optional[dict] = None, seed: int = 0) -> ClusterResult:
    """Cluster the rows (stocks) of ``features``.

    ``groups`` maps a group name to its columns (see ``scaled``). When ``k`` is
    ``None`` the best silhouette in ``K_RANGE`` wins, among the ks that leave
    no cluster under ``MIN_CLUSTER`` stocks if there are any.
    """
    from sklearn.metrics import adjusted_rand_score, silhouette_samples, silhouette_score
    if method not in METHODS:
        raise ValueError(f"method must be one of {', '.join(METHODS)}; got {method!r}")
    complete = features.dropna()
    dropped = sorted(set(features.index) - set(complete.index))
    n = len(complete)
    if k is not None and not 2 <= k < n:
        raise ValueError(f'k must be between 2 and {n - 1} for {n} stocks; got {k}')
    tries = [k] if k is not None else [i for i in K_RANGE if i < n]
    if not tries:
        raise ValueError(f'Only {n} stocks have every feature; too few to cluster')
    x = scaled(complete, groups).to_numpy()
    fits, rows = {}, []
    for i in tries:
        fits[i] = _fit(x, i, method, seed)
        rows.append({'k': i, 'silhouette': float(silhouette_score(x, fits[i])),
                     'smallest': int(np.bincount(fits[i]).min())})
    scores = pd.DataFrame(rows).set_index('k')
    eligible = scores[scores['smallest'] >= MIN_CLUSTER]
    best = int((scores if eligible.empty else eligible)['silhouette'].idxmax())
    other = _fit(x, best, METHODS[1 - METHODS.index(method)], seed)
    labels = _ordered(fits[best], complete.index)
    return ClusterResult(
        labels=labels, k=best, method=method, silhouette=float(scores.at[best, 'silhouette']),
        stock_silhouette=pd.Series(silhouette_samples(x, fits[best]), index=complete.index),
        agreement=float(adjusted_rand_score(fits[best], other)), scores=scores,
        profile=complete.rank(pct=True).groupby(labels).mean(), dropped=dropped)


def excess_returns(returns: pd.DataFrame) -> pd.DataFrame:
    """Returns minus the equal-weight average of the row. Without this, most of
    any two stocks' correlation is just the market."""
    return returns.sub(returns.mean(axis=1), axis=0)


def cluster_moves(returns: pd.DataFrame, k: int = MOVES_K) -> tuple[pd.Series, list]:
    """``(labels, dropped)`` from weekly ``returns`` (date × symbol).

    Stocks are grouped (Ward) by how alike their rows of the excess-return
    correlation matrix are: two stocks belong together when they relate to
    everyone else in the same way. ``dropped`` have under ``MOVES_MIN_WEEKS``.
    """
    enough = returns.notna().sum() >= MOVES_MIN_WEEKS
    dropped = sorted(returns.columns[~enough])
    # A pair whose histories barely overlap has no usable correlation; 0 = unrelated
    corr = (excess_returns(returns.loc[:, enough]).corr(min_periods=MOVES_MIN_WEEKS // 2)
            .fillna(0.0))
    if not 2 <= k < len(corr):
        raise ValueError(f'k must be between 2 and {len(corr) - 1} for {len(corr)} stocks; got {k}')
    return _ordered(_fit(corr.to_numpy(), k, 'ward', 0), corr.columns), dropped


def group_profile(profile: pd.DataFrame, groups: dict) -> pd.DataFrame:
    """``profile`` averaged within each feature group: cluster × group."""
    return pd.DataFrame({g: profile[[c for c in columns if c in profile]].mean(axis=1)
                         for g, columns in groups.items()})


def describe(row: pd.Series, top: int = 3, threshold: float = 0.1) -> str:
    """What sets a cluster apart: its features (or groups) furthest from the
    middle of the pack, e.g. ``high volatility, low trend``."""
    gap = (row - 0.5).sort_values(key=abs, ascending=False, kind='stable')
    named = [f"{'high' if v > 0 else 'low'} {name}" for name, v in gap.head(top).items()
             if abs(v) >= threshold]
    return ', '.join(named) or 'near average'


def comovement(labels: pd.Series, returns: pd.DataFrame,
               sectors: Optional[pd.Series] = None) -> dict:
    """Mean pairwise correlation of ``returns`` (date × symbol) for pairs in the
    same cluster, in different clusters and, given ``sectors`` (symbol →
    sector), in the same sector. ``per_cluster`` has each cluster's own mean."""
    symbols = [s for s in labels.index if s in returns.columns]
    corr = returns[symbols].corr(min_periods=len(returns) // 2).to_numpy()
    lab = labels.reindex(symbols).to_numpy()
    upper = np.triu(np.ones_like(corr, dtype=bool), 1)
    same = lab[:, None] == lab[None, :]

    def mean(mask):
        values = corr[mask & upper]
        values = values[~np.isnan(values)]
        return float(values.mean()) if len(values) else float('nan')

    out = {'same_cluster': mean(same), 'different_cluster': mean(~same),
           'per_cluster': pd.Series({c: mean((lab == c)[:, None] & (lab == c)[None, :])
                                     for c in sorted(set(lab))})}
    if sectors is not None:
        sec = sectors.reindex(symbols)
        s = sec.to_numpy(dtype=object)
        known = sec.notna().to_numpy()
        out['same_sector'] = mean((s[:, None] == s[None, :]) & known[:, None] & known[None, :])
    return out


# ============================================================
# Report: what `rosmerta cluster` and the Clusters view show
# ============================================================
MODES = {'moves': 'Move together', 'behaviour': 'Behave alike'}
COMOVEMENT_WEEKS = 52


def first_sectors(tags: pd.DataFrame) -> pd.Series:
    """symbol → one sector (alphabetically first, as ``sector_moves``)."""
    return (tags[tags['category'] == 'sector'].sort_values('tag')
            .drop_duplicates('symbol').set_index('symbol')['tag'])


def _map(x: np.ndarray, index: pd.Index) -> pd.DataFrame:
    """The rows of ``x`` on their two main axes (PCA). ``.attrs['explained']``
    is the share of the variation those two hold."""
    x = x - x.mean(axis=0)
    u, s, _ = np.linalg.svd(x, full_matrices=False)
    xy = u[:, :2] * s[:2]
    # SVD signs are arbitrary: fix them so a redraw doesn't mirror the map
    xy = xy * np.where(xy[np.abs(xy).argmax(axis=0), [0, 1]] < 0, -1, 1)
    out = pd.DataFrame(xy, index=index, columns=['x', 'y'])
    out.attrs['explained'] = float((s[:2] ** 2).sum() / (s ** 2).sum())
    return out


def report(source, mode: str = 'moves', k: Optional[int] = None, weeks: int = MOVES_WEEKS,
           method: str = 'kmeans') -> dict:
    """Everything shown about one clustering of a ``features.UniverseSource``.

    ``mode`` is ``moves`` (``k`` defaults to ``MOVES_K``) or ``behaviour``
    (default: best silhouette). Keys: ``labels``, ``k``, ``dropped``, ``as_of``,
    ``weeks`` (of returns behind the correlations), ``corr`` (excess-return
    correlations, stocks in cluster order), ``map`` (``x``, ``y``), ``clusters``
    and ``members`` (tables), ``comovement``, and ``silhouette`` / ``agreement``
    (``behaviour`` only, else None).
    """
    from features import FeatureData, build, get_set
    from features.sets import PRICE_GROUPS
    if mode not in MODES:
        raise ValueError(f"mode must be one of {', '.join(MODES)}; got {mode!r}")
    returns = FeatureData(source, 'weekly').close.pct_change(fill_method=None)
    sectors = first_sectors(source.comparison.tags)
    silhouette = agreement = None
    notes = {}
    if mode == 'moves':
        returns = returns.tail(weeks)
        labels, dropped = cluster_moves(returns, k or MOVES_K)
        as_of = returns.index.max()
        for c in sorted(labels.unique()):
            top = sectors.reindex(labels.index[labels == c]).value_counts()
            notes[c] = ', '.join(f"{s.replace('_', ' ')} {n}"
                                 for s, n in top.head(2).items()) or 'untagged'
    else:
        returns = returns.tail(COMOVEMENT_WEEKS)
        matrix, _ = build(None, get_set('price-ranked'), source=source,
                          start=source.end - pd.Timedelta(days=10))
        as_of = matrix.index.get_level_values('date').max()
        groups = {g: [f.rank().key for f in fs] for g, fs in PRICE_GROUPS.items()}
        features = matrix.xs(as_of, level='date')
        r = cluster(features, k=k, method=method, groups=groups)
        labels, dropped = r.labels, r.dropped
        silhouette, agreement = r.silhouette, r.agreement
        profile = group_profile(r.profile, groups)
        notes = {c: describe(profile.loc[c]) for c in profile.index}

    excess = excess_returns(returns)
    order = labels.reset_index().set_axis(['symbol', 'cluster'], axis=1).sort_values(
        ['cluster', 'symbol'])['symbol'].tolist()
    corr = excess.reindex(columns=order).corr(min_periods=len(returns) // 2)
    if mode == 'moves':
        xy = _map(corr.fillna(0.0).to_numpy(), corr.index)
    else:
        xy = _map(scaled(features.loc[order], groups).to_numpy(), pd.Index(order))

    members = source.comparison.members
    held = set()
    if 'lists' in members:
        held = set(members.loc[members['lists'].str.contains('holdings', na=False), 'symbol'])

    co = comovement(labels, excess, sectors)
    lab = labels.reindex(order)
    own = [corr.loc[s, [o for o in order if o != s and lab[o] == lab[s]]].mean() for s in order]
    member_table = pd.DataFrame({
        'symbol': order, 'cluster': lab.to_numpy(),
        'sector': sectors.reindex(order).to_numpy(), 'held': [s in held for s in order],
        'fit': own})
    clusters = pd.DataFrame([{
        'cluster': c, 'stocks': int((lab == c).sum()), 'note': notes[c],
        'together': co['per_cluster'].get(c, float('nan')),
        'held': int(member_table.loc[member_table['cluster'] == c, 'held'].sum()),
        'members': ' '.join(s + ('●' if s in held else '') for s in lab.index[lab == c]),
    } for c in sorted(lab.unique())])
    return {'mode': mode, 'labels': labels, 'k': int(labels.nunique()), 'dropped': dropped,
            'as_of': as_of, 'weeks': len(returns), 'corr': corr, 'map': xy,
            'clusters': clusters, 'members': member_table, 'comovement': co,
            'silhouette': silhouette, 'agreement': agreement}


def strength(silhouette: float) -> str:
    """A silhouette in words."""
    return ('weak: the groups run into each other' if silhouette < 0.25
            else 'moderate' if silhouette < 0.5 else 'strong')
