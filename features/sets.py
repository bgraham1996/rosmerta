"""Named feature sets. Every registered feature must be in one: the look-ahead
check in ``tests/test_feature_build.py`` runs over the sets."""

import features.fundamental as fundamental
import features.price        # noqa: F401  registers its features
import features.relative     # noqa: F401
from features.registry import Feature, FeatureSet, register_set

D = "daily"

TREND = (FeatureSet.family("ret", D, bars=[5, 21, 63, 126, 252])
         + FeatureSet.family("excess_ret", D, bars=[21, 63, 252]))
VOLATILITY = (FeatureSet.family("vol", D, bars=[21, 63])
              + [Feature("vol_pct_5y", D), Feature("atr_pct", D, window=14)])
STRETCH = (FeatureSet.family("stretch", D, bars=[50, 200])
           + [Feature("pct_from_52w_high", D), Feature("range_position_52w", D)])
MOMENTUM = FeatureSet.of(Feature.indicator("rsi", D, window=14), Feature("macd_hist_pct", D),
                         Feature.indicator("adx", D, column="adx", window=14))
MARKET = FeatureSet.of(Feature("beta", "weekly"), Feature("corr", "weekly"))
VALUE = FeatureSet(Feature(f"{m}{kind}", D) for m in fundamental.VALUE
                   for kind in ("", "_vs_own_5y", "_vs_peers"))
QUALITY = FeatureSet(Feature(m, D) for m in fundamental.QUALITY)
WEEKLY = FeatureSet.of(Feature.indicator("rsi", "weekly", window=14),
                       Feature("ret", "weekly", bars=4))

V1 = register_set("v1", TREND + VOLATILITY + STRETCH + MOMENTUM + MARKET + VALUE + QUALITY + WEEKLY,
                  rows="daily", universe="core+holdings")

#: The price features by theme. No fundamentals, so nearly every stock has them all.
PRICE_GROUPS = {"trend": TREND + [Feature("ret", "weekly", bars=4)],
                "volatility": VOLATILITY,
                "stretch": STRETCH,
                "momentum": MOMENTUM + [Feature.indicator("rsi", "weekly", window=14)],
                "market link": MARKET}

#: Ranked across stocks each day, so one extreme value can't make its own cluster.
PRICE_RANKED = register_set("price-ranked", (f.rank() for g in PRICE_GROUPS.values() for f in g),
                            rows="daily", universe="core+holdings")

#: The bar a drop-risk model has to clear: volatile stocks fall further. Logged,
#: because raw volatility overstated calm stocks and understated risky ones.
VOL_ONLY = register_set("vol-only", [Feature("log_vol", D, bars=63)], rows="daily",
                        universe="core+holdings")

#: ``v1`` with every feature as its percentile that day, for models that compare
#: stocks with each other rather than with their own past.
V1_RANKED = register_set("v1-ranked", (f.rank() for f in V1), rows="daily", universe="core+holdings")
