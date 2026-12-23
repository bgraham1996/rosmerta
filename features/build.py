"""Turn a ``FeatureSet`` into a matrix (design ``project/design/feature-sets.md`` D4, D9).

One row per (date, symbol) with a bar on the set's row frequency, one column per
feature key. The value at row *t* uses only what was known at *t*'s close:
features are computed on their own timeframe's completed bars, then as-of joined.
Missing values stay NaN.
"""

import numpy as np
import pandas as pd

from features.data import FeatureData, _trading_days, load_source
from features.registry import DEFAULT_ROWS, DEFAULT_UNIVERSE, apply_transforms, get_set


def compute(feature, data):
    """One feature on its own timeframe: a time × symbol panel, transforms
    applied. Infinite results (a zero denominator) become NaN."""
    if data.timeframe != feature.timeframe:
        raise ValueError(f"{feature.key} needs {feature.timeframe} data, not {data.timeframe}")
    if feature.base_key not in data.computed:
        data.computed[feature.base_key] = _compute_base(feature, data)
    return apply_transforms(data.computed[feature.base_key], feature.transforms)


def _compute_base(feature, data):
    d = feature.definition
    index, columns = data.close.index, data.close.columns

    def call(args, like=None):
        out = d.fn(*args, **feature.params)
        if feature.column:
            out = out[feature.column]
        want = pd.DataFrame if d.scope == "panel" else pd.Series
        if not isinstance(out, want):
            raise TypeError(f"{feature.key} returned {type(out).__name__}, not {want.__name__}")
        # Labels, not just length: an unlabelled or shifted result could
        # otherwise line values up with the wrong bars.
        if like is not None and not out.index.equals(like):
            raise ValueError(f"{feature.key} must return a value for each bar it was given")
        return out

    if d.scope == "panel":
        panel = call([data.input(n) for n in d.inputs], index)
        panel = panel.reindex(columns=columns)
    else:
        out = {}
        for symbol in columns:
            args = [data.input(n, symbol) for n in d.inputs]
            bars = next((a.index for n, a in zip(d.inputs, args) if n in ("close", "ohlcv")), None)
            out[symbol] = call(args, bars).reindex(index)
        panel = pd.DataFrame(out, index=index, columns=columns)
    return panel.astype(float).replace([np.inf, -np.inf], np.nan)


def _at_rows(panel, timeframe, rows):
    """As-of join: the latest completed bar at each row date. A NaN on that bar
    stays NaN; it isn't filled from an older one."""
    if timeframe == "hourly":
        # known by the day's close: each stock's last value that day
        panel = panel.groupby(_trading_days(panel.index)).last()
    return panel.reindex(rows, method="ffill")


def coverage_table(matrix):
    """Share of non-missing values: feature × (``all`` + one column per symbol)."""
    present = matrix.notna()
    by_symbol = present.groupby(level="symbol").mean().T
    by_symbol.insert(0, "all", present.mean())
    by_symbol.columns.name = None
    return by_symbol


def build(conn, feature_set, as_of=None, start=None, min_coverage=0.0, source=None):
    """``(matrix, coverage)`` for a ``FeatureSet`` or a registered set's name.

    ``as_of`` cuts the data there before anything is computed. ``start`` only
    drops earlier rows, so features still warm up on the full history.
    ``min_coverage`` drops rows with a smaller share of features present.
    ``source`` reuses a loaded ``UniverseSource`` (then ``conn`` may be None).
    """
    fs = get_set(feature_set) if isinstance(feature_set, str) else feature_set
    if not len(fs):
        raise ValueError("The feature set is empty")
    source = source or load_source(conn, fs.universe or DEFAULT_UNIVERSE)
    if as_of is not None:
        source = source.cut(as_of)
        if source.comparison.closes.empty:
            raise ValueError(f"No stored prices on or before {pd.Timestamp(as_of).date()}")
    views = {}

    def view(timeframe):
        if timeframe not in views:
            views[timeframe] = FeatureData(source, timeframe)
        return views[timeframe]

    close = view(fs.rows or DEFAULT_ROWS).close
    if start is not None:
        close = close[close.index >= pd.Timestamp(start)]
    traded = close.notna().to_numpy()
    at_date, at_symbol = np.nonzero(traded)
    columns = {}
    for f in fs:
        panel = _at_rows(compute(f, view(f.timeframe)), f.timeframe, close.index)
        columns[f.key] = panel.reindex(columns=close.columns).to_numpy()[traded]
    matrix = pd.DataFrame(columns, index=pd.MultiIndex.from_arrays(
        [close.index[at_date], close.columns[at_symbol]], names=["date", "symbol"]))
    if min_coverage > 0:
        matrix = matrix[matrix.notna().mean(axis=1) >= min_coverage]
    return matrix, coverage_table(matrix)
