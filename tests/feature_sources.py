"""A long synthetic universe on which every v1 feature has values."""
import numpy as np
import pandas as pd

from features import UniverseSource
from features import data as fdata
from price_models import market_comparison as mc

SYMBOLS = ["P1", "P2", "P3", "P4", "P5", "LONE", "NEW"]    # P1-P5 share a sector
LISTED = pd.Timestamp("2022-09-01")                        # NEW's first day


def long_source(days=640):
    dates = pd.bdate_range("2021-01-04", periods=days)
    rng = np.random.default_rng(11)
    market = rng.normal(0.0004, 0.008, days)
    frames = []
    for i, sym in enumerate(SYMBOLS):
        c = 40 * (i + 1) * np.exp(np.cumsum(market * (0.5 + 0.2 * i) + rng.normal(0, 0.012, days)))
        f = pd.DataFrame({"symbol": sym, "time": dates, "open": c * 0.998, "high": c * 1.012,
                          "low": c * 0.985, "close": c, "volume": 1e6})
        frames.append(f[f["time"] >= LISTED] if sym == "NEW" else f)
    bars = pd.concat(frames, ignore_index=True)

    rows = []
    for i, sym in enumerate(SYMBOLS):
        for q, end in enumerate(pd.date_range("2019-03-31", dates[-1], freq="QE")):
            revenue = 1e8 * (i + 1) * 1.02 ** q
            rows.append({
                "symbol": sym, "period_end": end, "period_type": f"Q{end.quarter}",
                "fiscal_year": end.year, "revenue": revenue, "gross_profit": revenue * 0.5,
                "operating_income": revenue * (0.2 + 0.01 * (q % 3)), "net_income": revenue * 0.12,
                "eps_diluted": 1.0, "operating_cash_flow": revenue * 0.18, "capex": revenue * 0.05,
                "free_cash_flow": revenue * 0.13, "total_equity": 1e9 + q * 1e7, "total_assets": 3e9,
                "total_debt": 5e8, "cash_and_equivalents": 2e8, "shares_outstanding": 2e7})
    fundamentals = pd.DataFrame(rows)
    # P1's newest filing doesn't report gross profit
    last = fundamentals.index[fundamentals["symbol"] == "P1"][-2]
    fundamentals.loc[last, "gross_profit"] = np.nan

    comparison = mc.ComparisonData(
        list_name="core", members=pd.DataFrame({"symbol": SYMBOLS}),
        closes=bars.rename(columns={"time": "date"})[["symbol", "date", "close"]],
        benchmark_closes=pd.DataFrame({"symbol": "SPY", "date": dates,
                                       "close": 380 * np.exp(np.cumsum(market))}),
        tags=pd.DataFrame([(s, "sector", "tech") for s in SYMBOLS[:5]] + [("LONE", "sector", "air")],
                          columns=["symbol", "category", "tag"]),
        fundamentals=fundamentals)
    return UniverseSource(comparison, lambda: fdata.ohlcv_panels(bars))
