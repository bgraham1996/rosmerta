"""Technical indicator registry.

Indicators are plain functions registered under a string name via the
``@register("name")`` decorator into the module-level ``_REGISTRY``. The
``Indicator`` class wraps a registered function together with its parameters,
caching the computed result and exposing a hashable ``key`` (name + sorted
params) used by ``Asset`` to store/look up indicators.

Add a new indicator by writing a ``@register``-decorated function that takes a
price series (or OHLCV DataFrame, e.g. ``obv``/``vwap``) plus keyword params and
returns a Series/DataFrame aligned to the input index. No other wiring needed,
but declare what differs from the defaults: ``inputs="ohlcv"``, ``outputs=(…)``
for a DataFrame result, and ``lookahead=True`` if it reads future bars.

Built-ins: ``sma``, ``ema``, ``ema_arb``, ``rsi``, ``rsi_ema_cross``, ``macd``,
``bollinger``, ``atr``, ``stochastic``, ``adx``, ``obv``, ``vwap``, plus a
forward-looking family (``days_offset_gain``, ``trading_days_offset_gain``,
``max_forward_gain``, ``max_forward_drawdown``, ``bars_to_target``).

Full catalog, the ``Asset`` ``source=`` contract, and usage recipes live in
``docs/indicators.md``.
"""

import inspect
from dataclasses import dataclass

import pandas as pd
import numpy as np
from datetime import datetime as dt

_REGISTRY ={}


@dataclass(frozen=True)
class IndicatorInfo:
    """What ``@register`` declares about an indicator, for code that uses it
    without knowing it (the feature bridge in ``features/registry.py``)."""
    lookahead: bool = False   # reads bars after the current one
    inputs: str = "close"     # "close" (a price Series) or "ohlcv" (a DataFrame)
    outputs: tuple = ()       # column names when it returns a DataFrame
    version: int = 1          # bump when the maths changes


_INFO = {}


def register(name, *, lookahead=False, inputs="close", outputs=(), version=1):
    """Decorator that registers ``fn`` under ``name`` in ``_REGISTRY``.

    Mark anything that reads future bars ``lookahead=True``: it is then refused
    as a model feature, where it would leak the future into training. The other
    keywords are described on ``IndicatorInfo``.
    """
    if inputs not in ("close", "ohlcv"):
        raise ValueError(f"Indicator {name!r}: inputs must be 'close' or 'ohlcv', not {inputs!r}")

    def decorator(fn):
        _REGISTRY[name] = fn
        _INFO[name] = IndicatorInfo(lookahead, inputs, tuple(outputs), version)
        return fn
    return decorator


def indicator_info(name):
    """The ``IndicatorInfo`` declared for a registered indicator."""
    return _INFO[name]


def fn_params(fn, n_inputs=1):
    """``{param: default}`` for the parameters of ``fn`` after its first
    ``n_inputs`` (data) arguments (``inspect.Parameter.empty`` if required)."""
    params = list(inspect.signature(fn).parameters.values())[n_inputs:]
    return {p.name: p.default for p in params
            if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)}


def check_fn_params(fn, params, label, n_inputs=1):
    """Raise ``TypeError`` when ``params`` names an argument ``fn`` doesn't
    take or leaves out a required one. ``label`` opens the message. Functions
    that accept ``**kwargs`` skip the check."""
    sig = list(inspect.signature(fn).parameters.values())[n_inputs:]
    if any(p.kind == p.VAR_KEYWORD for p in sig):
        return
    accepted = fn_params(fn, n_inputs)
    unknown = sorted(set(params) - set(accepted))
    missing = sorted(p for p, d in accepted.items()
                     if d is inspect.Parameter.empty and p not in params)
    if unknown or missing:
        shown = ', '.join(p if d is inspect.Parameter.empty else f'{p}={d!r}'
                          for p, d in accepted.items()) or 'no parameters'
        parts = []
        if unknown:
            parts.append(f"unknown parameter(s) {', '.join(unknown)}")
        if missing:
            parts.append(f"missing required {', '.join(missing)}")
        raise TypeError(f"{label}: {'; '.join(parts)}. It takes: {shown}")


def indicator_params(name):
    """``{param: default}`` an indicator accepts after its input argument
    (``inspect.Parameter.empty`` for a required one)."""
    return fn_params(_REGISTRY[name])


def check_params(name, params):
    """``check_fn_params`` for a registered indicator, so a bad parameter fails
    now, not at ``compute`` time."""
    check_fn_params(_REGISTRY[name], params, f"Indicator {name!r}")


class Indicator:
    """A registered indicator function bound to a set of parameters.

    Wraps a function from ``_REGISTRY`` with its ``params`` and a lazily
    computed, cached ``_result``. Identified by ``key`` so the same
    indicator+params pair is only computed once per ``Asset``.
    """
    def __init__(self, name, **params):
        if name not in _REGISTRY:
            raise ValueError(f"Unknown Indicator: {name}")
        check_params(name, params)
        self.name = name
        self.params = params
        self._result = None

    @property
    def key(self):
        """Hashable identity: ``(name, sorted params tuple)``."""
        return (self.name, tuple(sorted(self.params.items())))

    def compute(self, input_series):
        """Compute (and cache) the indicator over ``input_series``.

        ``input_series`` is a price Series for most indicators, or an OHLCV
        DataFrame for indicators that need multiple columns (``obv``, ``vwap``).
        Returns the cached result on subsequent calls.
        """
        if self._result is None:
            self._result = _REGISTRY[self.name](input_series, **self.params)
        return self._result

    def __repr__(self):
        p = ". ".join(f"{k}={v}" for k, v in self.params.items())
        return f"Indicator({self.name}, {p})"


@register("sma")
def sma(prices, window):
    """Simple moving average over ``window`` periods."""
    return prices.rolling(window).mean()

@register("rsi")
def rsi(prices, window = 14):
    """Relative Strength Index using Wilder's smoothing (EWM, ``alpha=1/window``).

    Edge cases are explicit rather than left to inf/NaN division: no losses
    but some gains gives 100, a flat series (no gains and no losses) gives a
    neutral 50, and the warm-up (fewer than ``window`` changes) stays NaN.
    """
    delta = prices.diff()
    gains = delta.where(delta>0, 0.0)
    losses = -delta.where(delta<0,0.0)
    avg_gain = gains.ewm(alpha=1/window, min_periods=window, adjust=False).mean()
    avg_loss = losses.ewm(alpha=1/window, min_periods=window, adjust=False).mean()
    no_loss = avg_loss == 0  # False wherever avg_loss is NaN, so warm-up stays NaN
    rs = avg_gain / avg_loss.mask(no_loss)
    out = 100 - (100 / (1 + rs))
    out = out.mask(no_loss & (avg_gain > 0), 100.0)
    return out.mask(no_loss & (avg_gain == 0), 50.0)

@register("ema")
def ema(prices, window):
    """Exponential moving average with span ``window`` (``adjust=False``)."""
    return prices.ewm(span=window, adjust=False).mean()


@register("ema_arb")
def ema_arb(prices, s_window=9, l_window=20):
    """Spread between a short- and long-span EMA (``short - long``).

    Positive when the short EMA sits above the long EMA (bullish alignment),
    negative when below. Returns a Series aligned to ``prices``' index.
    """
    s = prices.ewm(span=s_window, adjust=False).mean()
    l = prices.ewm(span=l_window, adjust=False).mean()
    return s - l

@register("rsi_ema_cross")
def rsi_ema_cross(prices, s_window=9, l_window=20, rsi_window=14, oversold=30):
    """Bullish EMA cross confirmed by an oversold RSI: ``1`` on the trigger bar, else ``0``.

    Fires (``1``) on a bar where the short-span EMA crosses *above* the long-span
    EMA (the ``short - long`` spread turns positive after being ``<= 0`` on the
    prior bar) **and** RSI on that same bar is oversold (``< oversold``). Every
    other bar is ``0``. The oversold filter makes this a long-entry setup: a
    bullish cross that arrives while the stock is still beaten down.

    Returns an int Series (0/1) aligned to ``prices``' index. Bars where RSI is
    still warming up (NaN) never trigger, so they read ``0``.
    """
    s = prices.ewm(span=s_window, adjust=False).mean()
    l = prices.ewm(span=l_window, adjust=False).mean()
    spread = s - l
    cross_up = (spread > 0) & (spread.shift(1) <= 0)

    rsi_vals = rsi(prices, window=rsi_window)
    oversold_now = rsi_vals < oversold  # NaN comparisons are False → no trigger

    return (cross_up & oversold_now).astype(int)


@register("bollinger", outputs=("upper", "middle", "lower"))
def bollinger(prices, window=20, num_std=2):
    """Bollinger Bands as a DataFrame of ``upper``/``middle``/``lower``.

    ``middle`` is the ``window``-period SMA; the bands sit ``num_std`` rolling
    standard deviations above/below it.
    """
    middle = prices.rolling(window).mean()
    std = prices.rolling(window).std()
    upper = middle + (std * num_std)
    lower = middle - (std * num_std)
    return pd.DataFrame({
        'upper': upper,
        'middle': middle,
        'lower': lower
    })

@register("obv", inputs="ohlcv")
def obv(data, window=None):
    """On-Balance Volume from an OHLCV DataFrame.

    Adds/subtracts each bar's volume by the sign of the close-to-close change
    and returns the running cumulative total. ``window`` is unused (kept for a
    uniform signature).
    """
    direction = np.sign(data['close'].diff())
    return (data['volume'] * direction).cumsum()

@register("vwap", inputs="ohlcv")
def vwap(data, window=20):
    """Rolling Volume-Weighted Average Price over ``window`` bars.

    Uses the typical price ``(close + high + low) / 3`` and an OHLCV DataFrame.
    """
    typical_price = (data['close'] + data['high'] + data['low']) / 3
    return (typical_price * data['volume']).rolling(window).sum() / data['volume'].rolling(window).sum()


@register("macd", outputs=("macd", "signal", "histogram"))
def macd(prices, fast=12, slow=26, signal=9):
    """MACD as a DataFrame of ``macd``/``signal``/``histogram``.

    ``macd`` is the difference of the fast and slow EMAs; ``signal`` is the
    EMA of the ``macd`` line over ``signal`` periods; ``histogram`` is
    ``macd - signal``. All EMAs use ``adjust=False`` to match ``ema``.
    """
    fast_ema = prices.ewm(span=fast, adjust=False).mean()
    slow_ema = prices.ewm(span=slow, adjust=False).mean()
    macd_line = fast_ema - slow_ema
    signal_line = macd_line.ewm(span=signal, adjust=False).mean()
    return pd.DataFrame({
        'macd': macd_line,
        'signal': signal_line,
        'histogram': macd_line - signal_line,
    })


def _true_range(data):
    """Wilder's True Range from an OHLC DataFrame.

    ``max`` of the current high-low range and each end's gap to the prior
    close: ``max(high-low, |high-prev_close|, |low-prev_close|)``. Shared by
    ``atr`` and ``adx``; the first bar has no prior close so falls back to the
    plain high-low range. Not registered — a helper, not an indicator.
    """
    high, low, close = data['high'], data['low'], data['close']
    prev_close = close.shift(1)
    ranges = pd.concat([
        high - low,
        (high - prev_close).abs(),
        (low - prev_close).abs(),
    ], axis=1)
    return ranges.max(axis=1)


@register("atr", inputs="ohlcv")
def atr(data, window=14):
    """Average True Range (Wilder) from an OHLC DataFrame.

    Wilder-smoothed (``ewm`` with ``alpha=1/window``) mean of the True Range;
    a volatility measure in price units, useful for sizing stops.
    """
    tr = _true_range(data)
    return tr.ewm(alpha=1/window, min_periods=window, adjust=False).mean()


@register("stochastic", inputs="ohlcv", outputs=("k", "d"))
def stochastic(data, k=14, d=3):
    """Stochastic oscillator as a DataFrame of ``k`` (%K) and ``d`` (%D).

    %K positions the close within the ``k``-bar high/low range
    (``100 * (close - lowest_low) / (highest_high - lowest_low)``); %D is the
    ``d``-period SMA of %K. Both range 0–100 (low = oversold).
    """
    high, low, close = data['high'], data['low'], data['close']
    lowest = low.rolling(k).min()
    highest = high.rolling(k).max()
    percent_k = 100 * (close - lowest) / (highest - lowest)
    percent_d = percent_k.rolling(d).mean()
    return pd.DataFrame({'k': percent_k, 'd': percent_d})


@register("adx", inputs="ohlcv", outputs=("adx", "plus_di", "minus_di"))
def adx(data, window=14):
    """Average Directional Index with +DI/-DI (Wilder) from an OHLC DataFrame.

    Returns a DataFrame of ``adx``/``plus_di``/``minus_di``. ``adx`` measures
    trend *strength* (0–100, higher = stronger trend regardless of direction);
    ``plus_di > minus_di`` indicates an up-trend. Directional movement and the
    true range are Wilder-smoothed (``ewm`` with ``alpha=1/window``).
    """
    high, low = data['high'], data['low']
    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = pd.Series(
        np.where((up_move > down_move) & (up_move > 0), up_move, 0.0),
        index=data.index,
    )
    minus_dm = pd.Series(
        np.where((down_move > up_move) & (down_move > 0), down_move, 0.0),
        index=data.index,
    )

    atr_ = _true_range(data).ewm(alpha=1/window, min_periods=window, adjust=False).mean()
    plus_di = 100 * plus_dm.ewm(alpha=1/window, min_periods=window, adjust=False).mean() / atr_
    minus_di = 100 * minus_dm.ewm(alpha=1/window, min_periods=window, adjust=False).mean() / atr_

    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di)
    adx_ = dx.ewm(alpha=1/window, min_periods=window, adjust=False).mean()
    return pd.DataFrame({'adx': adx_, 'plus_di': plus_di, 'minus_di': minus_di})


# None typucal 'indicators, ie just things I want to calculate'

@register("days_offset_gain", lookahead=True, inputs="ohlcv")
def days_offset_gain(data, days_ahead=20, bars_per_day=8, mode='pct', offset_column='close'):
    """Forward-looking gain: for each bar, the change in ``offset_column`` when
    looking ``days_ahead`` days ahead, measured in bars.

    The lookahead is applied at the bar level: it offsets by
    ``days_ahead * bars_per_day`` bars, so ``bars_per_day`` must match the
    current timeframe (e.g. 8 for hourly, 1 for daily, 1/5 for weekly —
    fractions are fine, the product is truncated to whole bars). Requires an OHLCV
    DataFrame with a ``timestamp`` column (call via ``source=['timestamp',
    <col>]``). ``mode='pct'`` returns the fractional return, ``mode='abs'`` the
    raw price difference. Bars whose offset runs past the end of the series
    yield ``NaN``.
    """
    if mode not in ('pct', 'abs'):
        raise ValueError(f"days_offset_gain: unknown mode {mode!r}; use 'pct' or 'abs'")

    if data.empty:
        return pd.Series(dtype='float64', index=data.index)

    # Sort by timestamp first so the positional shift below always looks
    # strictly forward in time regardless of the caller's row order; the
    # original index labels are preserved so we can realign at the end.
    dt = data[['timestamp', offset_column]].sort_values('timestamp')
    current = dt[offset_column]

    # Offset by whole bars: days_ahead * bars_per_day, truncated (e.g. 1/5
    # bars/day for weekly is fine — only the product matters).
    future = current.shift(-int(days_ahead * bars_per_day))

    if mode == 'pct':
        values = (future - current) / current
    else:  # 'abs'
        values = future - current

    # Realign to the order the caller handed us.
    return values.reindex(data.index)


@register("trading_days_offset_gain", lookahead=True, inputs="ohlcv", outputs=("abs", "pct"))
def trading_days_offset_gain(data, days_ahead=20, offset_column='close'):
    """Forward gain ``days_ahead`` *trading days* ahead at the **same bar time**.

    For each bar the target is the bar with the identical time-of-day
    ``days_ahead`` market-open days later. Time-of-day is measured in US/Eastern
    so it tracks the market session and stays aligned across DST (in UTC a
    session's time-of-day would jump an hour twice a year). Trading days are
    taken from the data itself: bars are grouped by that Eastern time-of-day and
    shifted ``days_ahead`` positions within each (date-ordered) group, so
    weekends and holidays — which have no bars to occupy a slot — are skipped
    automatically. Only exact same-time matches count: where the target bar is
    absent (the tail of the series, or a data gap) the value is NaN.

    Requires an OHLCV DataFrame with a ``timestamp`` column (call via
    ``source=['timestamp', <col>]``). Returns a DataFrame with two columns,
    ``abs`` (raw price difference) and ``pct`` (fractional return), aligned to
    the caller's index.
    """
    if data.empty:
        return pd.DataFrame(
            {'abs': pd.Series(dtype='float64'), 'pct': pd.Series(dtype='float64')},
            index=data.index,
        )

    current = data[offset_column].astype('float64')

    # Measure time-of-day in US/Eastern so "same bar time" follows the market
    # session, not the wall clock: a 09:30 ET bar stays grouped with other 09:30
    # ET bars across the two yearly DST shifts (its UTC time-of-day would jump an
    # hour). Sorting keeps each group date-ordered; the original index labels are
    # preserved so we can realign to the caller's row order at the end.
    eastern = pd.to_datetime(data['timestamp'], utc=True).dt.tz_convert('America/New_York')
    ordered = pd.DataFrame(
        {'ts': eastern, 'price': current}
    ).sort_values('ts', kind='stable')
    tod = ordered['ts'].dt.strftime('%H:%M:%S')
    future = ordered.groupby(tod, sort=False)['price'].shift(-days_ahead)
    future = future.reindex(data.index)

    abs_gain = future - current
    pct_gain = abs_gain / current
    return pd.DataFrame({'abs': abs_gain, 'pct': pct_gain}, index=data.index)


# --- Non-typical / forward-looking stats -----------------------------------
#
# These are not classic technical indicators — they answer "if I had bought
# here, what happened next?" over a bar-count lookahead window, in the same
# spirit as ``days_offset_gain``. They take an OHLCV DataFrame with a
# ``timestamp`` column (call via ``source=['timestamp', 'high', 'low',
# 'close']``), the lookahead is ``days_ahead * bars_per_day`` whole bars so
# ``bars_per_day`` must match the timeframe (8 hourly, 1 daily, 1/5 weekly),
# and bars whose full window runs past the end of the series yield ``NaN``.

def _forward_windows(values, window):
    """For a time-ordered 1-D array, return ``(windows, valid)``.

    ``windows`` is a ``(valid, window)`` array whose row ``i`` holds the
    ``window`` values strictly after position ``i`` (``values[i+1 :
    i+1+window]``), and ``valid = len(values) - window`` is the number of
    positions that have a *complete* forward window. ``windows`` is ``None``
    when no complete window exists (too few bars). Positions ``>= valid`` have
    an incomplete forward window and should be left as ``NaN`` by the caller —
    matching the ``days_offset_gain`` convention that a lookahead running past
    the end yields ``NaN`` rather than a partial result.
    """
    valid = len(values) - window
    if window < 1 or valid < 1:
        return None, max(valid, 0)
    # sliding_window_view row s = values[s:s+window]; the forward window for
    # position i (values[i+1:...]) is therefore row i+1.
    sw = np.lib.stride_tricks.sliding_window_view(values, window)
    return sw[1:valid + 1], valid


@register("max_forward_gain", lookahead=True, inputs="ohlcv")
def max_forward_gain(data, days_ahead=20, bars_per_day=8):
    """Maximum Favorable Excursion: best fractional gain achievable if bought at
    this bar's ``close`` and held for the next ``days_ahead`` days.

    Measured as ``(max future high - close) / close`` over the forward window,
    so it uses the intra-bar ``high`` (the best price actually touched), not the
    close. Always >= 0 where defined. See the module note above for the window
    and ``NaN`` conventions.
    """
    if data.empty:
        return pd.Series(dtype='float64', index=data.index)

    d = data.sort_values('timestamp')
    close = d['close'].to_numpy()
    windows, valid = _forward_windows(d['high'].to_numpy(), int(days_ahead * bars_per_day))

    out = np.full(len(d), np.nan)
    if windows is not None:
        out[:valid] = (windows.max(axis=1) - close[:valid]) / close[:valid]
    return pd.Series(out, index=d.index).reindex(data.index)


@register("max_forward_drawdown", lookahead=True, inputs="ohlcv")
def max_forward_drawdown(data, days_ahead=20, bars_per_day=8):
    """Maximum Adverse Excursion: worst fractional drawdown suffered if bought at
    this bar's ``close`` and held for the next ``days_ahead`` days.

    Measured as ``(min future low - close) / close`` over the forward window,
    using the intra-bar ``low`` (the worst price actually touched). Typically
    <= 0 where defined — the deepest hole you would have sat through. Useful for
    sizing stops. See the module note above for the window and ``NaN`` rules.
    """
    if data.empty:
        return pd.Series(dtype='float64', index=data.index)

    d = data.sort_values('timestamp')
    close = d['close'].to_numpy()
    windows, valid = _forward_windows(d['low'].to_numpy(), int(days_ahead * bars_per_day))

    out = np.full(len(d), np.nan)
    if windows is not None:
        out[:valid] = (windows.min(axis=1) - close[:valid]) / close[:valid]
    return pd.Series(out, index=d.index).reindex(data.index)


@register("bars_to_target", lookahead=True, inputs="ohlcv")
def bars_to_target(data, target=0.05, days_ahead=20, bars_per_day=8):
    """Number of bars ahead until the ``high`` first reaches ``target`` fractional
    gain above this bar's ``close``, within the next ``days_ahead`` days.

    Answers "how long until my +``target`` exit fills?" for an entry at the
    current close. Returns the 1-based bar offset of the first bar whose ``high``
    meets ``close * (1 + target)``; ``NaN`` if the target is never hit inside the
    window (or the window is incomplete). See the module note above for the
    window and ``NaN`` conventions.
    """
    if data.empty:
        return pd.Series(dtype='float64', index=data.index)

    d = data.sort_values('timestamp')
    close = d['close'].to_numpy()
    windows, valid = _forward_windows(d['high'].to_numpy(), int(days_ahead * bars_per_day))

    out = np.full(len(d), np.nan)
    if windows is not None:
        threshold = close[:valid] * (1 + target)
        hit = windows >= threshold[:, None]
        reached = hit.any(axis=1)
        # argmax gives the first True per row; +1 because the window starts one
        # bar ahead of the entry bar. Rows that never hit stay NaN.
        first = np.where(reached, hit.argmax(axis=1) + 1, np.nan)
        out[:valid] = first
    return pd.Series(out, index=d.index).reindex(data.index)
