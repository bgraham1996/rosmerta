"""Value, quality and growth features.

They read panels ``market_comparison`` and ``fundamental_metrics`` already
compute point in time (``multiples`` and ``metrics`` in ``FeatureData``), so
the maths lives in one place.
"""

import numpy as np

from features.registry import feature
from price_models import fair_value as fv
from price_models import market_comparison as mc

CALENDAR = ("daily", "weekly", "monthly")
VALUE = ("pe", "ps", "pfcf", "fcf_yield")
QUALITY = {"gross_margin": "Gross margin", "operating_margin": "Operating margin",
           "fcf_margin": "FCF margin", "roe": "Return on equity",
           "revenue_growth": "Revenue growth on a year earlier",
           "net_debt_to_op_income": "Net debt ÷ operating income"}


LABELS = {"pe": "P/E", "ps": "P/S", "pfcf": "P/FCF", "fcf_yield": "FCF yield"}


def _against(name, value, reference):
    """Multiple ÷ reference − 1 (negative = cheaper). A yield can be zero or
    negative, where a ratio means nothing, so yields give the difference."""
    return value - reference if name in mc.YIELDS else value / reference - 1.0


def _register_value(name):
    @feature(name, inputs="multiples", scope="panel", timeframes=CALENDAR)
    def level(multiples):
        return multiples[name]
    level.__doc__ = f"{LABELS[name]} on trailing-twelve-month figures."

    # Daily only: the 5-year median needs 250 values
    @feature(f"{name}_vs_own_5y", inputs="multiples", scope="panel", timeframes=("daily",))
    def vs_own(multiples):
        return _against(name, multiples[name], fv.history_median_panel(multiples[name]))
    vs_own.__doc__ = f"{LABELS[name]} against the stock's own 5-year median."

    @feature(f"{name}_vs_peers", inputs=("multiples", "tags"), scope="panel", timeframes=CALENDAR)
    def vs_peers(multiples, tags):
        # NaN without a real industry or sector group, as in the fair-value
        # model: the whole universe isn't a peer group.
        value = multiples[name]
        groups = mc.resolve_peer_groups(tags, value.columns)
        real = groups.loc[groups["level"].isin(fv.PEER_REFERENCE_LEVELS), "symbol"]
        median = fv.peer_median_panel(value, groups)
        median.loc[:, ~median.columns.isin(real)] = np.nan
        return _against(name, value, median)
    vs_peers.__doc__ = f"{LABELS[name]} against its industry or sector peers' median."


def _register_metric(name):
    @feature(name, inputs="metrics", scope="panel", timeframes=CALENDAR)
    def metric(metrics):
        return metrics[name]
    metric.__doc__ = f"{QUALITY[name]}, from the newest known filing."


for _name in VALUE:
    _register_value(_name)
for _name in QUALITY:
    _register_metric(_name)
