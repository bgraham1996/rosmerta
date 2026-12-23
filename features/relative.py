"""Features that measure a stock against the universe or a benchmark ETF."""

import numpy as np

from features.registry import feature
from price_models import market_comparison as mc
from price_models.valuation_score import loo_universe_returns


@feature("excess_ret", scope="panel")
def excess_ret(close, bars):
    """Return over the last N ``bars`` minus the equal-weight universe's. The
    stock itself is left out, as in ``relative_metrics(benchmark="universe")``."""
    last = close.ffill()        # a missing day shouldn't lose the move across it
    own = (last / last.shift(bars) - 1.0).where(close.notna())
    universe = loo_universe_returns(mc.daily_returns(close))
    return own - np.expm1(np.log1p(universe).rolling(bars).sum())


def _paired_returns(close, benchmarks, benchmark):
    if benchmark not in benchmarks.columns:
        raise ValueError(f"Benchmark {benchmark!r} has no stored prices")
    return close.pct_change(), benchmarks[benchmark].reindex(close.index).pct_change(fill_method=None)


@feature("beta", inputs=("close", "benchmarks"), timeframes=("weekly",))
def beta(close, benchmarks, bars=mc.RISK_YEARS * mc.WEEKS_PER_YEAR, benchmark="SPY"):
    """Beta to a benchmark ETF on weekly returns. Needs at least half of ``bars``;
    the same maths as ``market_comparison.rolling_beta``."""
    s, b = _paired_returns(close, benchmarks, benchmark)
    b = b.where(s.notna())
    cov = s.rolling(bars, min_periods=bars // 2).cov(b)
    var = b.rolling(bars, min_periods=bars // 2).var()
    return cov / var.where(var > 0)


@feature("corr", inputs=("close", "benchmarks"), timeframes=("weekly",))
def corr(close, benchmarks, bars=mc.RISK_YEARS * mc.WEEKS_PER_YEAR, benchmark="SPY"):
    """Correlation with a benchmark ETF on weekly returns."""
    s, b = _paired_returns(close, benchmarks, benchmark)
    return s.rolling(bars, min_periods=bars // 2).corr(b)
