"""Targets: what a model predicts (design ``project/design/feature-sets.md`` D11–D13).

A target is registered and pinned like a feature, but it reads the *future*, so
the two never mix: a ``FeatureSet`` refuses a ``Target``.

- ``@target("fwd_excess_ret", kind="regression", direction="up")`` registers one.
- ``Target("fwd_excess_ret", "daily", bars=21)`` pins it; ``bars`` is its horizon.

Convention: you enter at row *t*'s close, and only bars *t*+1 … *t*+``bars``
count, on each stock's own bars. Rows without that many bars left are NaN.
"""

import re
from dataclasses import dataclass
from typing import Callable

import numpy as np
import pandas as pd

import indicators
from features.registry import TIMEFRAMES, _clean_value

KINDS = ("regression", "binary")
DIRECTIONS = ("up", "down")

_TARGETS = {}


@dataclass(frozen=True)
class TargetDef:
    """A registered target function: ``fn(ohlcv_panels, **params)`` → panel."""
    name: str
    fn: Callable
    kind: str           # picks the model objective and the metrics
    direction: str      # "up": high is good for a long holder; "down": high is a risk
    version: int


def target(name, *, kind, direction, version=1):
    """Decorator that registers a target. The function takes ``{field: date ×
    symbol panel}`` and must have a ``bars`` parameter: how far it looks ahead."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"Target name {name!r} must be lower_snake_case")
    if kind not in KINDS or direction not in DIRECTIONS:
        raise ValueError(f"Target {name!r}: kind must be one of {KINDS}, direction one of {DIRECTIONS}")

    def decorator(fn):
        if "bars" not in indicators.fn_params(fn, 1):
            raise ValueError(f"Target {name!r} needs a 'bars' parameter for its horizon")
        old = _TARGETS.get(name)
        if old and (old.fn.__module__, old.fn.__qualname__) != (fn.__module__, fn.__qualname__):
            raise ValueError(f"Target {name!r} is already registered by {old.fn.__module__}")
        _TARGETS[name] = TargetDef(name, fn, kind, direction, version)
        return fn
    return decorator


def list_targets():
    """Registered ``TargetDef``s, by name."""
    return [_TARGETS[n] for n in sorted(_TARGETS)]


@dataclass(frozen=True, init=False, repr=False)
class Target:
    """One target pinned to a timeframe and parameters; equal by content."""
    name: str
    timeframe: str
    _params: tuple

    def __init__(self, name, timeframe, /, **params):
        if name not in _TARGETS:
            raise ValueError(f"Unknown target: {name}. Registered: {', '.join(sorted(_TARGETS))}")
        if timeframe not in TIMEFRAMES:
            raise ValueError(f"timeframe must be one of {', '.join(TIMEFRAMES)}; got {timeframe!r}")
        fn, label = _TARGETS[name].fn, f"Target {name!r}"
        indicators.check_fn_params(fn, params, label, 1)
        full = {**indicators.fn_params(fn, 1), **params}
        pinned = tuple(sorted((k, _clean_value(v, label)) for k, v in full.items()))
        bars = dict(pinned)["bars"]
        if type(bars) is not int or bars < 1:
            raise ValueError(f"{label}: bars must be a positive whole number; got {bars!r}")
        for k, v in (("name", name), ("timeframe", timeframe), ("_params", pinned)):
            object.__setattr__(self, k, v)

    @property
    def params(self):
        return dict(self._params)

    @property
    def definition(self):
        return _TARGETS[self.name]

    @property
    def horizon(self):
        """Bars looked ahead."""
        return self.params["bars"]

    @property
    def key(self):
        args = ",".join(f"{k}={v!r}" for k, v in self._params)
        return f"{self.name}({args})@{self.timeframe}"

    def __repr__(self):
        return f"<Target {self.key}>"


def target_panel(spec, data):
    """``spec`` over a ``FeatureData`` view: a date × symbol panel."""
    if data.timeframe != spec.timeframe:
        raise ValueError(f"{spec.key} needs {spec.timeframe} data, not {data.timeframe}")
    return spec.definition.fn(data.ohlcv, **spec.params).astype(float)


def _own_bars(fn, *panels):
    """Apply ``fn`` to each stock's own bars (days it didn't trade left out)."""
    first = panels[0]
    out = {}
    for symbol in first.columns:
        traded = first[symbol].notna()
        out[symbol] = fn(*(p.loc[traded, symbol] for p in panels)).reindex(first.index)
    return pd.DataFrame(out, index=first.index, columns=first.columns)


# ------------------------------------------------------------------ v1 targets
@target("fwd_excess_ret", kind="regression", direction="up")
def fwd_excess_ret(ohlcv, bars=21):
    """Return over the next ``bars`` bars, minus the average stock's."""
    fwd = _own_bars(lambda close: close.shift(-bars) / close - 1.0, ohlcv["close"])
    return fwd.sub(fwd.mean(axis=1), axis=0)


@target("drop_hit", kind="binary", direction="down")
def drop_hit(ohlcv, bars=21, threshold=0.08):
    """1 if the low touches ``threshold`` below entry within ``bars`` bars."""
    def one(close, low):
        ahead = low[::-1].rolling(bars, min_periods=bars).min()[::-1].shift(-1)
        hit = (ahead <= close * (1.0 - threshold)).astype(float)
        return hit.where(ahead.notna(), np.nan)
    return _own_bars(one, ohlcv["close"], ohlcv["low"])
