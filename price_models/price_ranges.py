"""Price-movement range model (read-only).

Where is a stock's price *likely* to go, given how it has actually moved, and
how stretched is it from its trend today? Statistical only, no ML. Design:
``project/design/price-models.md`` (D6). It complements ``fair_value`` (where
the price "should" be) with how far it plausibly moves.

- **Expected-range cone**: a block bootstrap of the stock's last
  ``LOOKBACK_WEEKS`` of weekly returns (blocks of ``BLOCK_WEEKS``, so
  volatility clusters survive), giving the 10/25/50/75/90th percentile price
  1, 3 and 6 months out. The returns aren't demeaned, so the cone's centre
  carries the stock's drift over that window: a stock that has soared (prod:
  MRNA) gets an upward-tilted median. Read the width, not the centre, as
  the main output.
- **Stretch from trend**: log distance from the 50- and 200-day moving
  averages in units of the typical deviation of a random walk from its
  moving average (σ_daily × √(n/3)), plus that stretch's percentile in the
  stock's own 5-year history. A long-only buyer reads a low percentile as
  "unusually far below trend".
- **Market-conditioned**: the same cone built from residual weekly returns
  (stock − β × benchmark), showing the stock-specific range, and how much of
  the total range the market accounts for.
- **Calibration**: on past dates, did the realised 3-month outcome land
  inside the 10–90 band built from data before that date? Around 80% means
  well calibrated; much less means the cone is too narrow.
"""
from __future__ import annotations

from typing import Optional

import numpy as np
import pandas as pd

from price_models import market_comparison as mc
#: Weekly returns used for the bootstrap (~3 years).
LOOKBACK_WEEKS = 156
#: Fewer weekly returns than this gives no cone.
MIN_WEEKS = 52
#: Bootstrap block length in weeks.
BLOCK_WEEKS = 4
#: Simulated paths per cone.
N_SIMS = 2000
#: Cone horizons in weeks.
HORIZONS = {'1m': 4, '3m': 13, '6m': 26}
#: Percentiles reported.
QUANTILES = (0.10, 0.25, 0.50, 0.75, 0.90)
#: Moving-average windows (daily bars) for stretch.
STRETCH_WINDOWS = (50, 200)
#: Daily volatility window for stretch.
VOL_WINDOW = 252
#: Calibration: horizon, spacing of test dates, paths per test date.
CALIBRATION_HORIZON = '3m'
CALIBRATION_STEP_WEEKS = 4
CALIBRATION_SIMS = 500


def _qname(q: float) -> str:
    return f'p{int(round(q * 100))}'


# ============================================================
# Bootstrap cone
# ============================================================
def weekly_closes(prices: pd.Series) -> pd.Series:
    """Last close of each week (weeks ending Friday)."""
    return prices.dropna().resample(mc.WEEK_RULE).last().dropna()


def bootstrap_growth(returns: np.ndarray, horizon: int, n_sims: int = N_SIMS,
                     block: int = BLOCK_WEEKS,
                     rng: Optional[np.random.Generator] = None) -> np.ndarray:
    """Simulated cumulative growth paths, shape ``(n_sims, horizon)``.

    Each path strings together random contiguous blocks of ``returns`` (a
    moving-block bootstrap) and compounds them; column ``k`` is the growth
    factor after ``k + 1`` steps.
    """
    r = np.asarray(returns, dtype=float)
    r = r[np.isfinite(r)]
    rng = rng or np.random.default_rng(0)
    block = max(1, min(block, len(r)))
    n_blocks = -(-horizon // block)
    starts = rng.integers(0, len(r) - block + 1, size=(n_sims, n_blocks))
    idx = (starts[:, :, None] + np.arange(block)[None, None, :]).reshape(n_sims, -1)[:, :horizon]
    return np.cumprod(1.0 + r[idx], axis=1)


def cone(price: float, returns: np.ndarray, horizon: int,
         quantiles=QUANTILES, n_sims: int = N_SIMS, block: int = BLOCK_WEEKS,
         seed: int = 0) -> pd.DataFrame:
    """Percentile price paths: index = weeks ahead (0..horizon), columns p10..p90."""
    growth = bootstrap_growth(returns, horizon, n_sims, block, np.random.default_rng(seed))
    q = np.quantile(growth, quantiles, axis=0).T * price
    out = pd.DataFrame(q, columns=[_qname(x) for x in quantiles],
                       index=pd.RangeIndex(1, horizon + 1, name='weeks_ahead'))
    start = pd.DataFrame([[price] * len(quantiles)], columns=out.columns,
                         index=pd.RangeIndex(0, 1, name='weeks_ahead'))
    return pd.concat([start, out])


def terminal_quantiles(price: float, returns: np.ndarray, horizon: int,
                       quantiles=QUANTILES, n_sims: int = N_SIMS,
                       block: int = BLOCK_WEEKS, seed: int = 0) -> dict:
    """``{'p10': price, ...}`` at the end of ``horizon`` weeks."""
    growth = bootstrap_growth(returns, horizon, n_sims, block, np.random.default_rng(seed))
    q = np.quantile(growth[:, -1], quantiles) * price
    return {_qname(x): float(v) for x, v in zip(quantiles, q)}


# ============================================================
# Stretch from trend
# ============================================================
def stretch(prices: pd.Series, window: int, vol_window: int = VOL_WINDOW) -> pd.Series:
    """Log distance from the ``window``-day moving average, in units of the
    typical random-walk deviation from that average (σ_daily × √(window/3)).

    σ is measured up to the *previous* close, so a sharp move today doesn't
    inflate the yardstick it is measured with.
    """
    p = prices.dropna()
    ma = p.rolling(window, min_periods=window).mean()
    sigma = (np.log(p).diff().rolling(vol_window, min_periods=vol_window // 2)
             .std().shift(1))
    return (np.log(p / ma) / (sigma * np.sqrt(window / 3.0))).rename(f'stretch_{window}')


def stretch_percentile(z: pd.Series, as_of, years: int = mc.HISTORY_YEARS,
                       min_values: int = mc.MIN_HISTORY_DAYS) -> float:
    """Share of the stock's own stretch values over ``years`` at or below today's."""
    as_of = pd.Timestamp(as_of)
    hist = z.loc[(z.index > as_of - pd.DateOffset(years=years)) & (z.index <= as_of)].dropna()
    if len(hist) < min_values:
        return float('nan')
    return float((hist <= hist.iloc[-1]).mean())


# ============================================================
# Market-conditioned and calibration
# ============================================================
def residual_returns(stock_w: pd.Series, bench_w: pd.Series, beta: float) -> pd.Series:
    """Weekly stock return minus β × the benchmark's, on weeks both have one."""
    d = pd.concat([stock_w, bench_w], axis=1, keys=['s', 'b']).dropna()
    return (d['s'] - beta * d['b']).rename('residual')


def calibration(prices: pd.Series, horizon: int = HORIZONS[CALIBRATION_HORIZON],
                lookback: int = LOOKBACK_WEEKS, min_weeks: int = MIN_WEEKS,
                step: int = CALIBRATION_STEP_WEEKS, n_sims: int = CALIBRATION_SIMS,
                lo: float = 0.10, hi: float = 0.90, seed: int = 0) -> dict:
    """Share of past ``horizon``-week outcomes inside the ``lo``–``hi`` band.

    Every ``step`` weeks, a cone is built from the ``lookback`` weekly returns
    *before* that week (no look-ahead) and checked against the realised close
    ``horizon`` weeks later. Also reports how often the outcome fell below
    the band and above it, to show which way a miss leans.
    """
    w = weekly_closes(prices)
    r = w.pct_change().to_numpy()
    rng = np.random.default_rng(seed)
    inside = below = above = 0
    for t in range(min_weeks + 1, len(w) - horizon, step):
        hist = r[max(1, t - lookback + 1): t + 1]
        hist = hist[np.isfinite(hist)]
        if len(hist) < min_weeks:
            continue
        g = bootstrap_growth(hist, horizon, n_sims, BLOCK_WEEKS, rng)[:, -1]
        band_lo, band_hi = np.quantile(g, [lo, hi])
        outcome = w.iloc[t + horizon] / w.iloc[t]
        if outcome < band_lo:
            below += 1
        elif outcome > band_hi:
            above += 1
        else:
            inside += 1
    n = inside + below + above
    return {'coverage': inside / n if n else np.nan,
            'below_share': below / n if n else np.nan,
            'above_share': above / n if n else np.nan,
            'tests': n}


# ============================================================
# Per-stock outputs
# ============================================================
RANGE_COLUMNS = (
    ['symbol', 'as_of', 'price', 'weeks_used']
    + [f'{h}_{_qname(q)}' for h in HORIZONS for q in QUANTILES]
    + [f'{h}_width' for h in HORIZONS]
    + [c for n in STRETCH_WINDOWS for c in (f'stretch_{n}', f'stretch_{n}_percentile')]
    + ['benchmark', 'beta', 'residual_3m_width', 'market_share_3m',
       'calibration_3m', 'calibration_below', 'calibration_above', 'calibration_tests']
)


def _stock_inputs(data: mc.ComparisonData, symbol: str, as_of: pd.Timestamp):
    prices = data.prices[symbol].loc[:as_of].dropna()
    w = weekly_closes(prices)
    r = w.pct_change().dropna().iloc[-LOOKBACK_WEEKS:]
    return prices, r


def range_row(data: mc.ComparisonData, symbol: str, as_of=None,
              benchmark: Optional[str] = 'SPY', n_sims: int = N_SIMS, seed: int = 0,
              with_calibration: bool = True) -> dict:
    """The ``RANGE_COLUMNS`` row for one stock (see ``range_snapshot``)."""
    as_of = pd.Timestamp(as_of) if as_of is not None else data.prices.index.max()
    prices, r = _stock_inputs(data, symbol, as_of)
    row = {c: np.nan for c in RANGE_COLUMNS}
    row.update(symbol=symbol, as_of=as_of, benchmark=benchmark, weeks_used=len(r))
    if prices.empty:
        return row
    price = float(prices.iloc[-1])
    row['price'] = price
    for n in STRETCH_WINDOWS:
        z = stretch(prices, n)
        row[f'stretch_{n}'] = float(z.iloc[-1]) if len(z) else np.nan
        row[f'stretch_{n}_percentile'] = stretch_percentile(z, as_of)
    if len(r) >= MIN_WEEKS:
        for h, weeks in HORIZONS.items():
            tq = terminal_quantiles(price, r.to_numpy(), weeks, n_sims=n_sims, seed=seed)
            for k, v in tq.items():
                row[f'{h}_{k}'] = v
            row[f'{h}_width'] = (tq['p90'] - tq['p10']) / price
        if with_calibration:
            cal = calibration(prices, seed=seed)
            row.update(calibration_3m=cal['coverage'], calibration_below=cal['below_share'],
                       calibration_above=cal['above_share'],
                       calibration_tests=cal['tests'])
    if benchmark is not None and len(r) >= MIN_WEEKS:
        b_daily = mc.benchmark_series(data, symbol, benchmark).loc[:as_of]
        risk = mc.risk_metrics(data.returns[symbol], b_daily, as_of)
        beta = risk['beta']
        row['beta'] = beta
        if np.isfinite(beta):
            b_w = mc.weekly_returns(b_daily.dropna())
            s_w = mc.weekly_returns(data.returns[symbol].loc[:as_of].dropna())
            resid = residual_returns(s_w, b_w, beta).iloc[-LOOKBACK_WEEKS:]
            if len(resid) >= MIN_WEEKS:
                tq = terminal_quantiles(price, resid.to_numpy(), HORIZONS['3m'],
                                        n_sims=n_sims, seed=seed)
                row['residual_3m_width'] = (tq['p90'] - tq['p10']) / price
                total = row['3m_width']
                if total and np.isfinite(total) and total > 0:
                    row['market_share_3m'] = float(
                        np.clip(1.0 - (row['residual_3m_width'] / total) ** 2, 0.0, 1.0))
    return row


def range_snapshot(data: mc.ComparisonData, as_of=None, benchmark: Optional[str] = 'SPY',
                   n_sims: int = N_SIMS, seed: int = 0, with_calibration: bool = True,
                   symbols=None) -> pd.DataFrame:
    """One row per stock (``RANGE_COLUMNS``) as of ``as_of`` (default: latest close).

    ``<h>_p10``..``<h>_p90`` are prices ``h`` ahead; ``<h>_width`` is the
    10–90 range as a fraction of today's price. ``market_share_3m`` ≈ the share
    of the 3-month range's variance explained by the benchmark (1 − (residual
    width ÷ total width)²). Pass ``benchmark=None`` to skip the market part,
    or ``'universe'`` / ``'peers'`` for an internal benchmark. Seeded, so
    reruns give the same numbers.
    """
    syms = list(symbols) if symbols is not None else list(data.prices.columns)
    rows = [range_row(data, s, as_of, benchmark, n_sims, seed, with_calibration) for s in syms]
    return pd.DataFrame(rows, columns=RANGE_COLUMNS)


def range_cone(data: mc.ComparisonData, symbol: str, horizon: str = '3m', as_of=None,
               n_sims: int = N_SIMS, seed: int = 0) -> pd.DataFrame:
    """Percentile price paths for one stock (for charts), indexed by the
    Friday each week ahead ends on."""
    if symbol not in data.prices.columns:
        raise KeyError(f"{symbol!r} has no prices in watchlist {data.list_name!r}")
    if horizon not in HORIZONS:
        raise ValueError(f"horizon must be one of {tuple(HORIZONS)}")
    as_of = pd.Timestamp(as_of) if as_of is not None else data.prices.index.max()
    prices, r = _stock_inputs(data, symbol, as_of)
    if len(r) < MIN_WEEKS:
        return pd.DataFrame(columns=[_qname(q) for q in QUANTILES])
    c = cone(float(prices.iloc[-1]), r.to_numpy(), HORIZONS[horizon], n_sims=n_sims, seed=seed)
    c.index = [prices.index[-1]] + list(pd.date_range(
        prices.index[-1] + pd.offsets.Week(weekday=4), periods=HORIZONS[horizon], freq='W-FRI'))
    return c
