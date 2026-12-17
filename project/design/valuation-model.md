# Basic valuation model (composite score) — design

Status: **built 2026-12-17** (`price_models/valuation_score.py`, `rosmerta score`). bg settled the
five open questions the same day (see *Answers from bg*); the dashboard Score tab followed the
same day. Results are under *Findings* at the end. Board item: `RosmertaProject/vault/Dev-Items/Basic Valuation Model.md`
(Cycle 5, item 1). It's item 7 of the price-models epic, so it builds on
`project/design/price-models.md` and the `price_models/` package. A 2026-12-11 note on the item
said to write this into `price-models.md`; the Cycle 5 plan (2026-12-15) names this file, so it
lives here and `price-models.md` links to it.

## Goal

One **transparent, sortable attractiveness number per stock** in a watchlist (default `core`),
for a long-only book: a ranked list of buy candidates to look at first. Every score must be
explainable from its parts, so the output always shows per-pillar and per-factor contributions,
never just the total. No ML: this is the baseline a later XGBoost model has to beat.

What it is **not**: a timing signal. The fair-value backtest (2020–2026, prod) found an IC of about 0
at 1–3 months, so the score is presented as "where to look", and its own backtest is reported
rather than assumed (D6).

## What's already available (prod, checked 2026-12-17, `core` = 96 stocks, prices to 2026-12-15)

Almost every input is already computed by `price_models/`; the score is mostly a ranking layer on
top. Coverage (stocks with a value, out of 96):

| Source | Columns used | Coverage |
|---|---|---|
| `fair_value.fair_value_snapshot` | `upside` | 75 |
| `market_comparison.multiples_snapshot` | `pe/ps/pfcf/ev_sales_vs_peers`, `*_vs_history`, `earnings_yield`, `fcf_yield` | P/E vs peers 67, P/S 82, P/FCF 56, EV/S 60; vs history 61–81; yields 74–83 |
| `market_comparison.relative_metrics` | `excess_6m`, `excess_1y`, `rs_percentile_1y` | 94–96 |
| `price_ranges.range_snapshot` | `stretch_50`, `stretch_200` (+ percentiles) | 95–96 |
| `market_comparison.ttm_table` | TTM revenue / net income / FCF per period end | ~85 (EDGAR filers) |

Peer level used for the multiples: industry 40, sector 46, universe fallback 10.

Rank correlations on 2026-12-15 (Spearman) show two things the design has to handle:

- **Value inputs overlap heavily.** P/E vs peers vs earnings yield is −0.82, and fair-value upside vs
  P/E vs peers is −0.65 (upside is built from the same multiples). Counting each as its own factor
  would weight "cheap on earnings" three times.
- **Value and momentum pull in opposite directions.** Excess 1y return vs upside is −0.54: the
  cheap names are mostly the ones that have fallen. A blend of the two is a deliberate trade-off,
  not a free lunch, and the weights decide which side wins.

## Decisions (proposed)

**D1 — Pillars, not a flat factor list.** Group factors into three pillars and weight the pillars.
Factors inside a pillar are averaged, so overlapping inputs (D2's value measures) share one vote.

| Pillar | Weight | Factors (each a percentile rank, high = attractive) |
|---|---|---|
| **Value** | **⅓** | (a) fair-value `upside`; (b) cheapness vs peers: each of P/E, P/S, P/FCF, EV/Sales vs the peer median ranked separately (cheaper = higher), the ranks a stock has averaged, then re-ranked; (c) cheapness vs own 5-year median, built the same way |
| **Momentum** | **⅓** | (a) `excess_6m` and (b) `excess_1y` vs the equal-weight universe |
| **Growth & quality** | **⅓** | (a) TTM revenue growth YoY; (b) TTM EPS change YoY; (c) FCF margin (TTM FCF ÷ TTM revenue) |

✅ *Equal thirds* (bg, 2026-12-17), over the proposed 40/30/30. `rosmerta score --weights
value=40,momentum=30,growth=30` tries others. Ranking each multiple before averaging (rather than
averaging the raw discounts, as first drafted) stops one extreme P/E from deciding the factor.

**D2 — Which value measures.** Use the peer- and history-relative multiples plus fair-value upside,
**not raw yields**: raw earnings/FCF yield ranked across the whole universe mostly sorts by sector
(utilities and pharma look cheap, software dear), and P/E vs peers already captures it within
groups (−0.82 correlation). Peer cheapness only counts when the peer group is a real
industry/sector (same rule as fair value, finding 2 in `price-models.md`); universe-fallback stocks
get value from (a) and (c) only.

**D3 — Stretch is context, not a factor.** ✅ *Confirmed 2026-12-17.* `stretch_50/200`, the 3-month range and `band_position`
are shown next to the score as entry context ("stretched" / "normal" / "pulled back" from the
`stretch_200_percentile` at 80/20) but don't change it. Reason: they're timing inputs, and the one
timing-like input already tested (fair value) showed no edge; mixing them in would also partly
cancel the momentum pillar. *Alternative:* a small (10%) "trend" pillar that rewards being above
the 200-day average and penalises the top-decile stretch.

**D4 — Normalisation and missing data.** ✅ *Confirmed 2026-12-17 (foreign filers stay unscored).*
- Each factor → cross-sectional **percentile rank in (0, 1]** within the watchlist on the as-of date
  (pandas `rank(pct=True)`, ties averaged), oriented so higher = more attractive.
- **Winsorise nothing**: ranks are already robust to the odd P/E of 300.
- Pillar score = mean of the factor ranks the stock has. Composite = weighted mean of the pillars it
  has, **weights renormalised** over what's present. Missing is never filled with 0.5.
- **Coverage rule:** a stock is scored only if it has pillars worth ≥ 60% of the weight *and* the
  Value pillar (it's a valuation model). Otherwise `score` is NaN with `coverage` explaining why,
  and it sorts to the bottom. On today's data that leaves roughly 75–80 of 96 scored; the 12–13
  foreign filers without EDGAR data are the main gap. This is why the Fundamentals Gap Detection
  item doesn't have to come first.
- Final `score` = composite × 100 (0–100), plus `score_rank` (1 = best).

**D5 — Growth & quality inputs.** Built from `ttm_table` (which already handles EDGAR's drifting
quarter labels and the YTD cash-flow gaps): growth compares the latest TTM row with the one whose
`period_end` is 12 months (± 45 days) earlier. EPS change uses the TTM net income ÷ cleaned diluted
shares, and is a **difference scaled by |prior|** with the sign kept, so a swing from loss to
profit ranks high instead of dividing by a negative. All fundamentals are point-in-time via
`known_from` (D7 of `price-models.md`), so the backtest can't see a filing before it was public.
Banks and insurers (no `revenue` in the usual sense) get NaN revenue growth and FCF margin rather
than misleading numbers; their pillar then rests on EPS change.

**D6 — Backtest it, report it, don't fit to it.** Generalise `fair_value_backtest` into a shared
`rank_backtest(signal_panel, prices, horizon_bars, buckets)` (month-end ranks, forward returns minus
the cross-section mean, quintiles, Spearman IC with a rough t-stat), and run it for the composite
**and each pillar** over 2020–2026 at 21 / 63 / 126 bars. Weights stay as decided here; the
backtest is reported next to the table (`rosmerta score --backtest`), **not** used to tune them,
since 6 years × ~90 stocks is too little to fit weights without overfitting. If the composite
shows no edge either, that's the finding, and the score stays a screening aid.

**D7 — Where the code goes.**
- `price_models/valuation_score.py`, same two layers as its neighbours: pure functions on
  `ComparisonData`, no DB access of its own.
  - `factor_table(data, as_of=None)` → the raw factor values per stock (`FACTOR_COLUMNS`).
  - `score_table(data, weights=DEFAULT_WEIGHTS, as_of=None)` → `SCORE_COLUMNS`: `symbol`, `score`,
    `score_rank`, `coverage`, one `<pillar>_score` and one `<factor>_rank` per factor, each pillar's
    **contribution in points** (renormalised weight × pillar score × 100, summing to `score`), and the context
    columns from D3.
  - `score_panels(data)` → month-end point-in-time panels for D6.
- **CLI:** `rosmerta score [--list core] [--top N] [--weights value=40,momentum=30,growth=30]
  [--backtest]`: a Rich table, lazy imports, like the other read-only commands.
- **Dashboard (cuttable, per the Cycle 5 cut order):** a **Score** tab in `market_vs_asset` (AG Grid
  of `score_table`, row click → the Stock tab, plus a stacked contribution bar per stock), reusing
  the screener's data cache.
- **Tests:** `tests/test_valuation_score.py`, on synthetic `ComparisonData` like
  `test_fair_value.py`: rank orientation, pillar averaging, weight renormalisation, the coverage
  rule, contributions summing to the score, the loss-to-profit EPS case, and point-in-time growth.

## Out of scope for this cycle

- ML (XGBoost) and any weight fitting.
- DCF (deferred in `price-models.md` D5).
- Writing scores to the DB. If a history is wanted later, a `score_history` table goes through a
  migration like any other schema change; for now everything is recomputed (cold load ~11 s).
- Dividend factors (yield, growth streaks). The dividend view already ranks payers; folding income
  in would make this a different model. Could be a fourth, optional pillar later.

## Answers from bg (2026-12-17)

1. Weights: **equal thirds.**
2. Stretch: **context only.**
3. Foreign filers: **left unscored** (NaN, sorted last, `coverage` says why).
4. Momentum: **6m + 12m excess**, as proposed.
5. Universe: **`core` + `holdings`** ranked together (`load_universe`, via
   `market_comparison.combine_comparison_data`; `lists` says which list a stock came from).

## As built (2026-12-17)

- `price_models/valuation_score.py`: `load_universe`, `growth_table`, `value_panels` /
  `growth_panels` (daily, point-in-time, cached on the data), `momentum_factors` (a vectorised
  leave-one-out version of `relative_metrics`' excess return; a test checks they agree),
  `factor_ranks`, `combine`, `score_table` (`SCORE_COLUMNS`), `score_panels`, `score_backtest`.
- `price_models/backtest.py`: `rank_backtest`, factored out of `fair_value_backtest`, which now
  calls it (same output, plus `mean_upside` on an empty result).
- CLI: `rosmerta score [--lists core,holdings] [--top 25] [--weights …] [--as-of] [--backtest]`.
- Dashboard: a **Score** tab in Market vs Asset (watchlist + holdings). It has weight inputs, a
  holdings toggle, the ranked grid, a top-25 stacked points-by-pillar chart and an on-demand
  backtest table. A row click opens the Stock tab. Helpers `score_lists`, `score_weights`,
  `score_view_data` and `backtest_rows` are tested in `tests/test_market_vs_asset_view.py`.
- Tests: `tests/test_valuation_score.py` (17).

## Findings (prod, 2026-12-17, prices to 2026-12-15)

- **83 of 97 stocks scored**, all with full coverage. 14 unscored for lack of a value pillar: the
  13 foreign filers / pre-revenue names (ALC, ASML, AZN, BNTX, GSK, NVO, NVS, OKLO, RHHBY, SQM,
  TECK, TSM, TTE) and **V**, which has fundamentals but **no `shares_outstanding`** on its recent
  rows (no market cap, so no multiples). That's a data gap worth a look (EDGAR tag for Visa's
  share classes).
- Top 5 today: MU 74.0, EXEL 73.6, DXCM 70.5, LLY 70.0, ADSK 68.7 (held).
- **Backtest, 2020–2026, month-ends, ~80 dates:**

  | Signal | IC 21 bars | IC 63 | IC 126 | t-stat at 63 |
  |---|---|---|---|---|
  | Composite | +0.025 | +0.024 | +0.030 | +1.1 |
  | Value | −0.015 | −0.018 | −0.026 | −0.8 |
  | Momentum | +0.041 | +0.057 | +0.076 | +2.6 |
  | Growth | +0.014 | +0.015 | +0.017 | +0.7 |

  Only **momentum** shows a (rough) edge; value is slightly negative, as fair value alone was, and
  growth is about zero. The composite is positive but not significant, because value partly
  cancels momentum (they're negatively correlated). Per D6 the weights were **not** changed on
  this; it's the evidence for any future reweighting decision, which is bg's call.
