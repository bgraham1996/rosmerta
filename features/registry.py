"""Feature registry and specs (design: ``project/design/feature-sets.md`` D1, D2, D6).

Three pieces:

- ``@feature("ret", inputs="close")`` registers a plain function.
- ``Feature("ret", "daily", bars=21)`` pins one to a timeframe and parameters.
  Its ``key``, ``ret(bars=21)@daily``, is its identity: the matrix column name
  and what a model records as an input.
- ``FeatureSet`` is an ordered, duplicate-free collection of specs that combines
  with ``+`` and ``-``. ``register_set`` gives one a name.

Any indicator in ``indicators.py`` works as a feature through
``Feature.indicator``, except the forward-looking ones, which are refused.

Nothing here loads data or computes a matrix; that is the builder's job.
"""

import hashlib
import inspect
import itertools
import re
from dataclasses import dataclass
from typing import Callable

import numpy as np

import indicators

TIMEFRAMES = ("hourly", "daily", "weekly", "monthly")
ROW_FREQUENCIES = ("daily", "weekly", "monthly")
INPUTS = ("close", "ohlcv", "fundamentals", "tags", "benchmarks", "multiples", "metrics")
SCOPES = ("series", "panel")
DEFAULT_ROWS = "daily"
DEFAULT_UNIVERSE = "core+holdings"

_FEATURES = {}
_SETS = {}


# ------------------------------------------------------------------ registry
@dataclass(frozen=True)
class FeatureDef:
    """A registered feature function and what it declares."""
    name: str
    fn: Callable
    inputs: tuple       # names from INPUTS, passed to fn positionally in this order
    scope: str          # "series": one symbol at a time; "panel": date × symbol
    version: int        # bump when the maths changes; part of a set's fingerprint
    timeframes: tuple = TIMEFRAMES      # where the maths makes sense

    @property
    def summary(self):
        """First sentence of the function's docstring, for listings."""
        text = " ".join((self.fn.__doc__ or "").split("\n\n")[0].split()).replace("``", "")
        return re.split(r"(?<=\.)\s", text)[0].rstrip(".:")


def feature(name, *, inputs="close", scope="series", version=1, timeframes=TIMEFRAMES):
    """Decorator that registers a feature function under ``name``.

    ``inputs`` (a name or a tuple of names from ``INPUTS``) says what the
    function takes as its leading arguments; the rest are its parameters. Values
    must use only data known at each bar's close. ``timeframes`` limits where it
    can be used, e.g. daily only for volatility annualised by 252.
    """
    inputs = (inputs,) if isinstance(inputs, str) else tuple(inputs)
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError(f"Feature name {name!r} must be lower_snake_case")
    if not inputs or set(inputs) - set(INPUTS):
        raise ValueError(f"Feature {name!r}: inputs must come from {', '.join(INPUTS)}; got {inputs}")
    if not timeframes or set(timeframes) - set(TIMEFRAMES):
        raise ValueError(f"Feature {name!r}: timeframes must come from {', '.join(TIMEFRAMES)}")
    if scope not in SCOPES:
        raise ValueError(f"Feature {name!r}: scope must be one of {', '.join(SCOPES)}; got {scope!r}")

    def decorator(fn):
        old = _FEATURES.get(name)
        # Re-running the same module (a reload) is fine; a second function isn't.
        if old and (old.fn.__module__, old.fn.__qualname__) != (fn.__module__, fn.__qualname__):
            raise ValueError(f"Feature {name!r} is already registered by {old.fn.__module__}")
        _FEATURES[name] = FeatureDef(name, fn, inputs, scope, version, tuple(timeframes))
        return fn
    return decorator


def list_features():
    """Registered ``FeatureDef``s, by name."""
    return [_FEATURES[n] for n in sorted(_FEATURES)]


# ---------------------------------------------------------------- transforms
def _rank(panel):
    """Percentile across the symbols that have a value on each date."""
    return panel.rank(axis=1, pct=True)


def _zscore(panel):
    """Standard score across symbols; NaN on dates where all values are equal."""
    spread = panel.max(axis=1) - panel.min(axis=1)
    std = panel.std(axis=1, ddof=0).where(spread > 0)
    return panel.sub(panel.mean(axis=1), axis=0).div(std, axis=0)


# name -> (function on a date × symbol panel, version)
TRANSFORMS = {"rank": (_rank, 1), "zscore": (_zscore, 1)}


def apply_transforms(panel, names):
    """Apply cross-sectional transforms to a date × symbol panel, in order."""
    for name in names:
        panel = TRANSFORMS[name][0](panel)
    return panel


# --------------------------------------------------------------------- specs
def _clean_value(value, label):
    """One canonical form per parameter value, so equal specs get equal keys
    (``np.int64(21)``, ``21.0`` and ``21`` are all ``21``)."""
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, tuple):
        return tuple(_clean_value(v, label) for v in value)
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"{label}: parameter value {value!r} must be a number, string, "
                    "bool, None or tuple of those (use family() to expand a list)")


class Feature:
    """One feature pinned to a timeframe and a parameter set. Immutable, and
    equal to any other spec with the same ``key``.

    Defaults are written into the key, so ``f(window=14)`` and ``f()`` are the
    same feature when 14 is the default.
    """

    def __init__(self, name, timeframe, /, **params):
        if name not in _FEATURES:
            raise ValueError(f"Unknown feature: {name}")
        d = _FEATURES[name]
        if timeframe in TIMEFRAMES and timeframe not in d.timeframes:
            raise ValueError(f"Feature {name!r} only works on: {', '.join(d.timeframes)}")
        self._pin(name, timeframe, params, d.fn, len(d.inputs), f"Feature {name!r}")

    @classmethod
    def indicator(cls, name, timeframe, /, *, column=None, **params):
        """An indicator from ``indicators.py`` as a feature. ``column`` picks the
        output of one that returns several (``macd``, ``bollinger``, …)."""
        if name not in indicators._REGISTRY:
            raise ValueError(f"Unknown indicator: {name}")
        info = indicators.indicator_info(name)
        if info.lookahead:
            raise ValueError(f"Indicator {name!r} looks ahead, so it can't be a feature: "
                             "it would leak future prices into training")
        if info.outputs and column not in info.outputs:
            raise ValueError(f"Indicator {name!r} returns several columns; "
                             f"pass column= one of {', '.join(info.outputs)}")
        if not info.outputs and column is not None:
            raise ValueError(f"Indicator {name!r} returns a single column; drop column={column!r}")
        self = cls.__new__(cls)
        self._pin(name, timeframe, params, indicators._REGISTRY[name], 1,
                  f"Indicator {name!r}", is_indicator=True, column=column)
        return self

    def _pin(self, name, timeframe, params, fn, n_inputs, label, *,
             is_indicator=False, column=None):
        if timeframe not in TIMEFRAMES:
            raise ValueError(f"{label}: timeframe must be one of {', '.join(TIMEFRAMES)}; "
                             f"got {timeframe!r}")
        indicators.check_fn_params(fn, params, label, n_inputs)
        full = {k: v for k, v in indicators.fn_params(fn, n_inputs).items()
                if v is not inspect.Parameter.empty} | params
        self.__dict__.update(
            name=name, timeframe=timeframe, is_indicator=is_indicator, column=column,
            transforms=(),
            _params=tuple(sorted((k, _clean_value(v, label)) for k, v in full.items())))

    def __setattr__(self, attr, value):
        raise AttributeError("Feature specs are immutable")

    def __delattr__(self, attr):
        raise AttributeError("Feature specs are immutable")

    @property
    def params(self):
        """The full parameters, defaults included (a fresh dict each time)."""
        return dict(self._params)

    @property
    def definition(self):
        """The ``FeatureDef`` behind this spec (built on the fly for indicators)."""
        if not self.is_indicator:
            return _FEATURES[self.name]
        info = indicators.indicator_info(self.name)
        return FeatureDef(self.name, indicators._REGISTRY[self.name], (info.inputs,),
                          "series", info.version)

    @property
    def base_key(self):
        """The key without transforms."""
        args = ",".join(f"{k}={v!r}" for k, v in self._params)
        prefix = "ind." if self.is_indicator else ""
        suffix = f":{self.column}" if self.column else ""
        return f"{prefix}{self.name}({args})@{self.timeframe}{suffix}"

    @property
    def key(self):
        """Stable identity, e.g. ``rank(ret(bars=21)@daily)``."""
        key = self.base_key
        for t in self.transforms:
            key = f"{t}({key})"
        return key

    @property
    def version(self):
        """Versions of the function and of each transform, e.g. ``1`` or ``1.1``."""
        return ".".join(str(v) for v in (self.definition.version,
                                         *(TRANSFORMS[t][1] for t in self.transforms)))

    def _transformed(self, transform):
        new = object.__new__(type(self))
        new.__dict__.update(self.__dict__, transforms=(*self.transforms, transform))
        return new

    def rank(self):
        """This feature as a cross-sectional percentile (0–1)."""
        return self._transformed("rank")

    def zscore(self):
        """This feature as a cross-sectional standard score."""
        return self._transformed("zscore")

    def __eq__(self, other):
        return self.key == other.key if isinstance(other, Feature) else NotImplemented

    def __hash__(self):
        return hash(self.key)

    def __repr__(self):
        return f"<Feature {self.key}>"


# ---------------------------------------------------------------------- sets
def _expand(params):
    """Every combination of ``params``, where a list, range or array is a set of
    values to vary and anything else (tuples included) is fixed."""
    names = list(params)
    values = [list(v) if isinstance(v, (list, range, np.ndarray)) else [v]
              for v in params.values()]
    return [dict(zip(names, combo)) for combo in itertools.product(*values)]


def _agree(field, a, b):
    if a is not None and b is not None and a != b:
        raise ValueError(f"Can't combine sets with different {field} ({a!r} and {b!r}); "
                         "build one with FeatureSet.of(*a, *b) and register it with the "
                         f"{field} you want")
    return a if a is not None else b


class FeatureSet:
    """An ordered, duplicate-free collection of ``Feature`` specs.

    ``rows`` (row frequency) and ``universe`` stay ``None`` until
    ``register_set`` fixes them. Sets that disagree on either don't combine.
    """

    def __init__(self, features=(), *, rows=None, universe=None, name=None):
        features = (features,) if isinstance(features, Feature) else tuple(features)
        for f in features:
            if not isinstance(f, Feature):
                raise TypeError(f"A FeatureSet holds Feature specs, not {f!r}")
        if rows is not None and rows not in ROW_FREQUENCIES:
            raise ValueError(f"rows must be one of {', '.join(ROW_FREQUENCIES)}; got {rows!r}")
        self.features = tuple(dict.fromkeys(features))
        self.rows = rows
        self.universe = universe
        self.name = name

    @classmethod
    def of(cls, *features):
        return cls(features)

    @classmethod
    def family(cls, name, timeframe, /, **params):
        """One feature per combination of the list / range / array parameters:
        ``family("ret", "daily", bars=[5, 21, 63])``."""
        return cls(Feature(name, timeframe, **p) for p in _expand(params))

    @classmethod
    def indicator_family(cls, name, timeframe, /, *, column=None, **params):
        """``family`` for a bridged indicator."""
        return cls(Feature.indicator(name, timeframe, column=column, **p)
                   for p in _expand(params))

    @property
    def keys(self):
        return [f.key for f in self.features]

    @property
    def fingerprint(self):
        """Short hash of the keys and function versions, whatever their order.
        ``rows`` and ``universe`` aren't in it: they pick rows, not columns."""
        lines = sorted(f"{f.key} v{f.version}" for f in self.features)
        return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:12]

    @staticmethod
    def _coerce(other):
        if isinstance(other, FeatureSet):
            return other
        if isinstance(other, (Feature, list, tuple)):
            return FeatureSet(other)
        return None

    def __add__(self, other):
        other = self._coerce(other)
        if other is None:
            return NotImplemented
        return FeatureSet(self.features + other.features,
                          rows=_agree("rows", self.rows, other.rows),
                          universe=_agree("universe", self.universe, other.universe))

    def __radd__(self, other):
        other = self._coerce(other)
        return NotImplemented if other is None else other + self

    def __sub__(self, other):
        """Drop ``other``'s specs; ones this set doesn't have are ignored."""
        other = self._coerce(other)
        if other is None:
            return NotImplemented
        drop = set(other.features)
        return FeatureSet((f for f in self.features if f not in drop),
                          rows=self.rows, universe=self.universe)

    def __iter__(self):
        return iter(self.features)

    def __len__(self):
        return len(self.features)

    def __contains__(self, feature):
        return feature in self.features

    def __repr__(self):
        return f"<FeatureSet {self.name or 'unnamed'}: {len(self)} features, {self.fingerprint}>"


def register_set(name, features, *, rows=None, universe=None):
    """Name a set so it can be looked up, and return it. ``rows`` and
    ``universe`` default to the set's own, then to daily and core+holdings."""
    source = features if isinstance(features, FeatureSet) else FeatureSet(features)
    if not len(source):
        raise ValueError(f"Feature set {name!r} is empty")
    new = FeatureSet(source.features, rows=rows or source.rows or DEFAULT_ROWS,
                     universe=universe or source.universe or DEFAULT_UNIVERSE, name=name)
    old = _SETS.get(name)
    if old and (old.keys, old.rows, old.universe) != (new.keys, new.rows, new.universe):
        raise ValueError(f"Feature set {name!r} is already registered with different contents")
    _SETS[name] = new
    return new


def get_set(name):
    """A registered set by name."""
    if name not in _SETS:
        raise ValueError(f"Unknown feature set: {name}. Registered: "
                         f"{', '.join(sorted(_SETS)) or 'none'}")
    return _SETS[name]


def list_sets():
    """Registered sets, by name."""
    return [_SETS[n] for n in sorted(_SETS)]
