# Feature sets — design

Status: **decided 2026-12-22; phases 1–4 (registry, builder, v1 features, CLI) built 2026-12-23, targets 2026-12-27.** D7, D8, D10 decided by bg on 2026-12-21; D5 grew
into a targets registry (D11–D15), whose calls bg answered on 2026-12-22. Board item:
`RosmertaProject/vault/Dev-Items/Feature Generation Workflow.md` (Cycle 8 main item). First
consumers: `Basic clustering analysis`, then `XGBoost Model`. Builds on `price-models.md` (the
loaders and point-in-time rules) and the indicator registry (`indicators.py`).

## Goal

A way to turn stored prices, fundamentals and tags into **feature matrices** for ML, where every
feature is a small registered function and a **feature set** is just a named list of feature specs.
Adding a model, a parameter or a timeframe should mean writing one function or one line in a set,
never new plumbing. Each spec is pinned to one timeframe and one parameter set, as an `Indicator`
on an `Asset` is today, so it has a stable name that a cached column or a trained model can
point back to.

It is **not** a model, a trainer or a model registry. Those are `XGBoost Model` and
`ML model storage and registry`. This doc covers the inputs only, plus the one rule they rely on:
targets (what a model predicts) are kept apart from features. How targets are defined is in
D11–D15, because bg wants several of them, one model each, read side by side.

## Non-goals (first cut)

- Training, hyperparameter search, model storage.
- Live or intraday feature serving. Batch over stored history only.
- Futures and FX rows. Features are equities over `core` + `holdings`, like the valuation score.
  `Futures in Asset and Market` can add a futures universe later through the same registry.
- A DB table for features (see D7).

## What exists now (checked 2026-12-21)

- **Data on prod:** 1,439,314 hourly bars for 115 stocks (2020-01-02 → 2026-12-18). Watchlists:
  `core` 96, `holdings` 5, `benchmarks` 12. 1-minute bars exist only for ES contracts, and daily
  bars only for FX. Daily rows over `core` + `holdings` since 2020 come to about 175k (101 × ~1,750),
  so a matrix of a hundred daily features fits easily in memory.
- **Indicator registry** (`indicators.py`): `@register(name)` → `_REGISTRY`; `Indicator(name,
  **params)` checks its parameters against the function signature (`check_params`), caches its
  result, and has a `key` of `(name, sorted params)`. 17 built-ins. Five of them look **forward**
  (`days_offset_gain`, `trading_days_offset_gain`, `max_forward_gain`, `max_forward_drawdown`,
  `bars_to_target`) and nothing marks them as such. Used as a feature, any of them leaks the
  future straight into training.
- **`Asset` / `Market`** (`data_models/`): one `Asset` per ticker, window and timeframe (`asset_id`
  = ticker-start-end-timeframe). Calendar timeframes resample up from hourly via `utils.bars`, using
  each `sec_type`'s session rule. `Market.add_indicator_family` / `get_indicator_panel` give a
  timestamp × symbol panel per indicator. Each `Asset` makes its own DB round trip, and a panel is
  an outer join over every asset's timestamps.
- **Panel loaders** (`price_models/market_comparison.py`): `load_comparison_data` gives members,
  daily closes, benchmark closes, tags and fundamentals for a watchlist in a few queries (cached
  15 minutes). `valuation_score.load_universe` combines `core` + `holdings`. The point-in-time
  machinery is there already: `known_from` (filing lag), `asof_panel`, `clean_shares`, `ttm_table`.
- **Models that already compute "feature-like" numbers:** `price_stats.stock_stats`
  (52-week range, vol, drawdown), `relative_metrics` (excess return, beta, RS percentile),
  `multiples_panels` (daily P/E, P/S, …), `fundamental_metrics.metrics_table` (margins, ROE,
  growth), `fair_value_panels`, `range_snapshot`. Most give a **snapshot at one `as_of`**. Only
  `multiples_panels` and `fair_value_panels` give daily history, and a feature matrix needs history.
- **`workflows/basic_feature_generation/`:** four scripts (`daily_ema_fan`, `ema_cross_rsi_booster`,
  `vwap_fan`, `top_3_price_levels`). Each builds a `Market` and adds an indicator family. They're
  one-off scripts, not a shared output.
- **Not installed:** `scikit-learn`, `xgboost`, `pyarrow`.

What this means for the design: the registry pattern and the point-in-time rules are proven and
should be reused. The per-`Asset` loading path is the wrong base for cross-sectional features
(ranks, excess return, beta), because those need the whole universe at once.

## Decisions

### D1: The unit is a registered feature function plus a pinned spec → **`@feature` + `Feature(name, timeframe, **params)`** (recommended)

This mirrors `indicators.py`:

```python
@feature("ret", inputs="close")
def ret(close, days):                    # per-symbol: a Series in, a Series out
    return close.pct_change(days)

@feature("excess_ret", inputs="close", scope="panel")
def excess_ret(close, days, benchmark="universe"):   # whole panel in, panel out
    ...

Feature("ret", "daily", days=21)          # one spec: name + timeframe + params
Feature("rsi", "weekly", window=14)
```

- A **`Feature`** is immutable and hashable, and its **`key`** is a readable string:
  `ret(days=21)@daily`. The key is the column name in every matrix and the cache file name, and it's
  what a model records as its inputs. Parameters are checked at construction, using the indicator
  `check_params` code reused as is.
- **`scope="series"`** (the default) functions get one symbol's input and the registry maps them over
  the universe. **`scope="panel"`** functions get the date × symbol panel, for cross-sectional
  work: excess return vs the universe or peers, ranks, beta vs SPY.
- **`inputs`** names what the function needs: `close`, `ohlcv`, `fundamentals`, `tags`,
  `benchmarks`. The data layer (D3) loads only what the requested specs ask for.
- Every feature returns values **on its own timeframe's bars**. Aligning them is the builder's job
  (D4), not the feature's.

Alternatives: a class per feature (more boilerplate for no gain, since the indicators show
functions are enough); or putting features into `_REGISTRY` itself (it mixes forward-looking
functions with safe ones, see D2, and indicators can't declare inputs or scope).

### D2: Indicators become features through a bridge, and forward-looking ones are refused → **`Feature.indicator("rsi", "daily", window=14)` + a `lookahead` flag** (recommended)

- Any registered indicator is usable as a feature without rewriting it: the bridge wraps it as a
  `series` feature over `close` (or the `source` columns it needs). Key: `ind.rsi(window=14)@daily`.
- `@register` gains `lookahead=False`, and the five forward-looking indicators are marked
  `lookahead=True`. The bridge **raises** on them. This is the single most valuable safety rule in
  the design, because one forward-looking column makes any backtest look brilliant.
- Multi-column indicators (`bollinger`, `macd`) give one feature per column:
  `ind.macd(…)@daily:hist`.

### D3: The data layer is one object per timeframe → **`FeatureData(conn, universe, timeframe)`** (recommended)

This is the `Asset` idea (one object, one timeframe) moved to the whole universe:

- `FeatureData(conn, 'core+holdings', 'daily')` loads the universe's bars **once**, as panels
  (close, and OHLCV on demand), with fundamentals, tags and benchmarks, reusing
  `load_comparison_data` / `load_universe` and `utils.bars.resample_ohlcv` for weekly and monthly.
- It caches lazily, like `Asset`, and the builder keeps one per timeframe a set needs. A set mixing
  daily and weekly features loads two.
- `hourly` reads the stored bars directly. Minute bars aren't supported (no equity has any).

The alternative is building features on `Market`/`Asset`. That reuses more code, but means 101
separate DB reads per timeframe and per-asset indicator copies, and every cross-sectional feature
would have to rebuild the panel `Market.get_indicator_panel` already builds. The registry and
`Feature` specs are where the `Asset` idea really carries over. Loading per asset isn't.

### D4: Rows, alignment and the point-in-time rule → **a set has one row frequency; every feature is as-of joined at bar close** (recommended)

- A **`FeatureSet` has a row frequency** (`daily` by default; `weekly` and `monthly` allowed) and a
  universe. The matrix is long: one row per (date, symbol), one column per feature key.
- **Point-in-time rule:** the value at row *t* uses only data known at *t*'s bar close.
  - A weekly feature on daily rows takes the last **completed** week's value. It's forward-filled
    to the following days, never the current week's partial bar.
  - Fundamentals go through `known_from` (45-day lag; 75 for FY), as the valuation models already
    do.
  - Ranks and averages are taken across the symbols that have a value on that date.
- A test pins the rule for every registered feature: compute it on a history, then again on the
  same history cut at *t*, and the value at *t* must match. Any feature that peeks fails it.
  This is cheap, catches a whole class of bugs, and runs on every new feature automatically.

### ~~D5: Labels are a separate registry → `@label` with the same spec shape, horizon declared~~ superseded 2026-12-21, see D11–D15

- `@label("fwd_excess_ret")`, `Label("fwd_excess_ret", "daily", days=21)`. Labels may look forward,
  and that's the only place allowed to. The five forward-looking indicators bridge in here
  (`Label.indicator("trading_days_offset_gain", days_ahead=20)`).
- A label declares its **horizon** in bars. The builder drops the last *horizon* rows per symbol, so
  a training row never has a partial future. A later walk-forward splitter uses the same number
  to leave a gap between the train and test windows.
- Clustering needs no label. XGBoost needs one.

**Your call:** the first label. I'd pick **forward 21-trading-day return in excess of the
equal-weight universe** (`fwd_excess_ret(days=21)`). That matches the score's backtest horizon
(~1 month) and the long-only framing (which stocks beat the pack), and it removes the market's
drift, so a model can't look good just by being long in a bull run. The alternatives are a raw
forward return, or a classification label (top quintile, yes or no).

### D6: Sets are composed in Python, not config → **a `FeatureSet` built from specs, families and other sets** (recommended)

```python
TREND = FeatureSet.family("ret", "daily", days=[5, 21, 63, 126, 252])
VOL = (FeatureSet.family("vol", "daily", days=[21, 63])
       + [Feature("atr_pct", "daily", window=14)])
VALUE = FeatureSet.of(Feature("pe_vs_own_5y", "daily"), Feature("fcf_yield", "daily"))

V1 = register_set("v1", TREND + VOL + VALUE, rows="daily", universe="core+holdings")
V1_NO_VALUE = register_set("v1-no-value", V1 - VALUE)
```

- `+` joins sets, `-` removes specs, and `family(name, timeframe, param=[…])` works like
  `add_indicator_family` (`range`s work).
- **Transforms are part of the spec:** `Feature("ret", "daily", days=21).rank()` (a
  cross-sectional percentile) or `.zscore()`. The key becomes `rank(ret(days=21)@daily)`, so
  ranked and raw versions sit side by side and recombine freely.
- A set has a **fingerprint**: a hash of its sorted keys plus a version per feature function
  (`@feature(..., version=1)`, bumped when its maths changes). A model records the fingerprint,
  and a cached column is only reused while its feature's version matches.
- Sets live in `features/sets.py`. Python keeps the full language (loops, ranges) and editor
  checking. YAML or TOML would mean a second parser and a second place to make typos. Revisit if
  sets ever need editing from the dashboard.

### D7: Persistence → **compute on demand first; then a per-feature Parquet cache** (decided 2026-12-21, bg)

- **Phase 1:** no storage. `build(set, as_of=…)` computes in memory. The v1 set should take seconds
  on the daily universe, so it may never need more.
- **Phase 2, if it's slow:** one Parquet file per (feature key, universe, timeframe) under
  `data_cache/features/` (gitignored, like `db_exports/`), keyed by the newest bar in the data
  and the feature's version. Recombining sets then costs a read per column, not a recompute.
  Adds `pyarrow`.
- **Not a DB table:** features are derived, versioned and wide, change whenever a function changes,
  and need no joins or sharing across machines. The project's rule is that the DB holds source data.

Your call: whether you'd rather have the features queryable in Postgres from the start, for
example to look at them from `psql`. I'd hold off: the cost is a migration per feature change.

### D8: The v1 feature list → **as proposed** (decided 2026-12-21, bg)

A starting set built from what already exists. Daily rows unless noted:

| Group | Features | Comes from |
|---|---|---|
| Trend | `ret` over 5, 21, 63, 126, 252 days; `excess_ret` vs universe over 21, 63, 252 | new (trivial); `relative_metrics` logic |
| Volatility | `vol` over 21, 63 days; `vol_pct_5y` (3m vol vs own 5 years); `atr_pct` (14) | `price_stats`; `ind.atr` |
| Stretch | distance from 50- and 200-day SMAs in σ (`stretch_50/200`); `pct_from_52w_high`; `range_position_52w` | `price_ranges`, `price_stats` |
| Momentum indicators | `ind.rsi(14)`, `ind.macd` hist, `ind.adx(14)` | indicator bridge |
| Market | `beta_spy` (2-year weekly); `corr_spy` | `relative_metrics` logic, made rolling |
| Value | `pe`, `ps`, `pfcf`, `fcf_yield`, each vs own 5-year median and vs peer median | `multiples_panels` |
| Quality and growth | gross / operating / FCF margin; ROE; revenue growth; net debt / operating income | `fundamental_metrics` |
| Weekly | `ind.rsi(14)@weekly`; `ret(4)@weekly` | bridge, D4 alignment |

That's about 35 columns, all point-in-time. Your call on what to add or drop. Dividend features
(yield, streaks) are left out, because they're blank for the 14 non-payers in `core`, which skews
clustering. They'd make a good `v1-income` set.

### D9: Missing values are never filled by the builder → **NaN stays NaN, with a coverage report** (recommended)

As with the valuation score: `build` returns the matrix plus a coverage table (share of non-NaN
values per feature and per symbol). XGBoost handles NaN natively. Clustering needs complete rows,
so it asks for `dropna` or an explicit imputer **in the consumer**, where the choice is visible.
Warm-up rows (the first 252 days for a 1-year return) are NaN by nature, and `build(min_coverage=…)`
can trim them.

### D10: Where it lives and how it's run → **a top-level `features/` package plus `rosmerta features …`** (decided 2026-12-21, bg)

```
features/
  registry.py   @feature, @label, Feature, Label, FeatureSet, check_params reuse, fingerprints
  data.py       FeatureData (one per universe + timeframe)
  build.py      build(set, as_of, start) → (matrix, coverage); the point-in-time join
  price.py      ret, vol, stretch, range features
  relative.py   excess_ret, beta, corr, ranks
  fundamental.py  multiples and metrics features
  targets.py    @target, Target, the v1 targets and the bridge for forward indicators (D11)
  sets.py       named sets (v1, …)
```

- CLI: `rosmerta features list` (registry + sets), `features show SET` (keys, fingerprint),
  `features build SET [--as-of] [--start] [--out file.parquet|csv]` (writes only to a file you
  name), `features coverage SET`.
- Fetchers persist and analysis only reads: `features/` sits on the analysis side and never writes
  to the DB.
- The `workflows/basic_feature_generation/` scripts stay as they are. Their families (EMA fan,
  VWAP fan) can come into the registry as features when something needs them.

Your call: `features/` at the top level (alongside `price_models/`, `indicators.py`), or under
`data_models/features/`. I'd pick the top level: it has its own registry, as `indicators.py` does.

## Answers from bg (2026-12-21)

- **D7:** as recommended: on demand first, a Parquet cache only if builds are slow.
- **D8:** the v1 list as proposed.
- **D10:** a new top-level `features/` directory.
- **D5:** rather than pick one label, build a **system for targets** like the one for features:
  flexibly define the behaviours to model, and train **one model per target**. bg's example: one
  model predicts the 21-day return and another the chance the price drops within 21 days. When both
  predict strongly (a high return *and* a high chance of a drop), that conflict is itself the
  signal to look closer at the stock and its technicals. Worked out in D11–D15 below.

## Targets: what we model

A **target** is a behaviour of the price after row *t* that a model learns to predict. It's the
mirror image of a feature: features may only look backwards, targets only forwards.

### Probe: are two targets worth it? (prod, checked 2026-12-21)

`core` + `holdings`, 97 stocks with hourly bars, 1,751 New York days, daily close and low from
hourly bars, entry at day *t*'s close, a 21-trading-day window:

| | |
|---|---|
| Low touches ≥ 5% below entry within 21 days | 50.7% of rows |
| ≥ 8% | 31.9% |
| ≥ 10% | 23.3% |
| 8% drop rate per stock | p10 17%, median 29%, p90 53% |
| Spearman, 21-day excess return vs 21-day forward drawdown | 0.56 |
| Top-quintile excess return **and** an 8% drop on the way | 2.3% of all rows; **11.1% of top-quintile rows** |

What it says:
- The two behaviours are related (0.56: winners tend to fall less) but far from the same thing.
  About one winner in nine still went through an 8% drop first. A return model can't see that
  path, and a long-only holder with a stop feels it. So a second model adds information.
- The drop rate differs about threefold between stocks, so a fixed threshold partly measures how
  volatile a stock is. D13 is about that.
- A drop of 5% is a coin toss, too common to be useful. 8–10% is a real event.

### D11: Targets are a registry like features → **`@target` + `Target(name, timeframe, **params)`** (recommended)

```python
@target("fwd_excess_ret", kind="regression", direction="up", inputs="close")
def fwd_excess_ret(close, days):                 # panel in, panel out
    fwd = close.shift(-days) / close - 1
    return fwd.sub(fwd.mean(axis=1), axis=0)

@target("drop_hit", kind="binary", direction="down", inputs="ohlcv")
def drop_hit(ohlcv, days, threshold, scale="pct"):
    ...                                           # 1 if the low touches entry × (1 − threshold) within `days`

Target("fwd_excess_ret", "daily", days=21)        # key: fwd_excess_ret(days=21)@daily
Target("drop_hit", "daily", days=21, threshold=0.08)
```

- It has the same machinery as features: parameter checks, stable keys, families
  (`Target.family("drop_hit", "daily", threshold=[0.05, 0.08, 0.10], days=21)`), versions.
- Every target declares:
  - **`kind`**: `regression`, `binary`, or later `multiclass`. This picks the model objective
    and the metrics (D14).
  - **`direction`**: `up` (a high value is good for a long holder) or `down` (a high value is a
    risk). This lets predictions from different targets go on one bullish-to-bearish scale
    without anyone remembering which way each one points.
  - **`horizon`**: bars looked ahead, read from its parameters (`days`). The builder drops the
    last `horizon` rows per symbol, and the walk-forward split leaves a gap of `horizon` between
    train and test (D14).
- The five forward-looking indicators bridge in here, and only here
  (`Target.indicator("max_forward_drawdown", "daily", window=21)`). That's the other half of D2.
- **Entry convention:** a target at row *t* is measured from *t*'s close, using bars *t*+1 …
  *t*+horizon only. That's the price you could actually trade at after seeing row *t*'s features.

### D12: The v1 targets → **`fwd_excess_ret(days=21)` and `drop_hit(days=21, threshold=0.08)`** (decided 2026-12-22, bg: 8%, excess over the universe)

- **Return:** the 21-day return over the equal-weight universe (the original D5 pick). It strips the
  market's drift, so a model can't look clever by being long in a bull market. It matches the
  score's ~1-month backtest horizon.
- **Drop risk:** whether the **low touches** 8% below entry at any point in the next 21 trading days
  (path-based, from daily lows). Path-based is what a stop-loss would feel; a close-to-close
  version would miss a drop that recovers by day 21. 8% gives a base rate of 32%, a real event
  without being rare.
- The probe suggests a third target is cheap to add later: `max_up(days=21)`, the best high
  before day 21, to separate "it went up and gave it back" from "it never went up".

Your call: the threshold (8%, or 10% at 23%), and whether the return target is excess or raw.

### D13: Fixed or volatility-scaled thresholds → **both, as a parameter; v1 uses fixed** (decided 2026-12-22, bg: start with a fixed %)

- `scale="pct"`: a fixed 8%. Easy to read, maps to a real stop, and the model can learn that
  volatile stocks hit it more often, because `vol_63` and `atr_pct` are features.
- `scale="vol"`: the threshold is *k* × the stock's 63-day daily σ × √21 at *t* (point-in-time).
  It asks "an unusually big drop *for this stock*", and the base rate is roughly the same across
  stocks (the probe found a 17–53% spread with a fixed threshold).
- Both are the same target with a different parameter, so trying the other costs one line.
  I'd start with the fixed threshold, because it's what you'd act on, and add the vol-scaled one if
  the fixed one turns out to be just a volatility proxy (check: does it beat a model using `vol_63`
  alone?).

### D14: One model per target, with a spec that names everything → **`ModelSpec(feature_set, target, model, window)`** (recommended; the trainer itself belongs to `XGBoost Model`)

- A model is defined by **one feature set fingerprint + one target key + a model type and its
  parameters + a training scheme**. Its id is a hash of those. Two targets mean two models, never
  one model with two heads: each can be retrained, swapped or dropped alone, and its metrics are
  its own.
- **Evaluation follows the target's `kind`:**
  - regression: rank IC (Spearman per date, then averaged) and the top-minus-bottom quintile
    spread, the same as `rank_backtest`;
  - binary: AUC, Brier score and a calibration table (when it says 40%, does it happen ~40% of
    the time?). Calibration matters here, because the conflict rule reads the probability.
- **Purged walk-forward:** expanding train window, test on the next block, with a gap of the
  target's horizon between them. Daily rows overlap 20 of 21 days with their neighbours, so a
  random split would leak. Training can sample weekly rows to cut the overlap.
- Model artefacts, metadata and the registry API are `ML model storage and registry`. This doc only
  fixes what a spec must record.

### D15: Reading models side by side → **a `Lens`: predictions to percentiles, then conflict rules** (decided 2026-12-22, bg: the valuation score sits in the lens as the baseline)

```python
lens = Lens([ret_model, drop_model])
view = lens.view(as_of)          # one row per stock: each prediction, its percentile, its "bullish" score
lens.conflicts(view)             # stocks where the rules fire
```

- Each model's predictions become **cross-sectional percentiles** for the date. A regression
  return and a probability aren't on the same scale, and percentiles make them comparable. For a
  `direction="down"` target, the bullish score is 1 − percentile.
- **Conflict rules** are small declarative predicates, registered like everything else:
  `@rule("bull_but_fragile")`: return percentile ≥ 0.8 **and** drop-probability percentile ≥ 0.8.
  For your book (long-only) that's "the model likes it, but the path may hurt": check the
  technicals and the stop distance before buying. Other rules come for free:
  `quiet_laggard` (both low) or `agree_bull` (return high, drop low, the clean buys).
- The probe gives a baseline: 11% of realised winners dropped 8% first. If the models are any
  good, `bull_but_fragile` should fire on roughly that kind of share, not half the list.
- Output: a CLI table (`rosmerta models lens --as-of`) first, then a Score-tab-style dashboard
  panel when there's something worth showing.

Your call: the first rule's thresholds (the top quintile on both is my pick), and whether the lens
should also show the valuation score beside the model views. It's a transparent baseline that
costs nothing to add.

## Answers from bg (2026-12-22)

- **"A second model isn't worth it right now."** Read as: both v1 targets are *defined* in the
  registry (one function each, so the drop target is ready), but only the **return model is
  trained first**. The drop model, and with it the `bull_but_fragile` conflict rule, waits until
  the return model has shown something. bg to correct this reading if it's wrong.
- **D12:** 8% drop threshold; the return target is the excess over the equal-weight universe.
- **D13:** a fixed % to start. `scale="vol"` stays a parameter for later.
- **D15:** the lens shows the **valuation score beside the model(s) as the baseline**. With one
  model, the first lens compares the return model's percentile with the score's rank, and a big
  disagreement between them is the first "look closer" flag (`model_vs_score`).

## Out of scope / later

- A **walk-forward splitter** (train/test windows with a gap of the label's horizon). It belongs to
  `XGBoost Model`, but D5's horizon is designed for it.
- **Feature importance and selection tools.**
- **Futures features** through `FeatureData(universe='ES.c1', timeframe=…)`, once
  `Futures in Asset and Market` decides how futures sit in the analysis layer.
- A dashboard view of a feature set.

## Build plan

Each phase is usable on its own and has tests on the FakeDB/fixture panels (no DB, no network).

1. **Done 2026-12-23. Registry and specs** (`features/registry.py`): `@feature`, `Feature`, keys, parameter checks,
   transforms (`rank`, `zscore`), `FeatureSet` composition and fingerprints, and the `lookahead`
   flag on `@register` with the five forward indicators marked. Tests: keys, composition algebra,
   that bridging a forward indicator raises.
2. **Done 2026-12-23. Data and builder** (`data.py`, `build.py`): `FeatureData` over fixture panels; the as-of join
   across timeframes; NaN and coverage. Tests: the point-in-time truncation test, run over every
   registered feature; weekly-on-daily alignment uses only completed weeks.
3. **Done 2026-12-23. v1 features** (`price.py`, `relative.py`, `fundamental.py`) and the `v1` set. Values checked
   against the snapshot models (`stock_stats`, `relative_metrics`, `multiples_snapshot`) at one
   date, so the two paths can't drift.
4. **Done 2026-12-23. CLI** (`features list|show|build|coverage`) and a prod run of `v1`, with timings and coverage
   in *Findings*.
5. **Done 2026-12-27** (see `xgboost-model.md`; the indicator bridge waits for a use). **Targets** (`targets.py`, D11–D13): `@target`, `Target`, `kind` / `direction` / horizon, the
   two v1 targets and the horizon trim, with a test that each target reads only bars *t*+1 …
   *t*+horizon from an entry at *t*'s close. The model spec (D14) and the lens (D15) come with
   `XGBoost Model`. This can wait until XGBoost
   starts. Clustering doesn't need it.
6. **Cache** (D7 phase 2), only if phase 4 shows a build is slow.

Then `Basic clustering analysis` takes the `v1` matrix at one date (adding `scikit-learn`).

## As built

**Phase 1 (2026-12-23)**, where it settles or differs from the decisions above:
- **Keys include defaults:** `Feature.indicator("rsi", "daily")` and `…, window=14)` are one
  feature, `ind.rsi(window=14)@daily`. Parameters are sorted, strings quoted, and `21.0` or a
  numpy 21 counts as `21`.
- **`@register` declares more than `lookahead`:** `inputs` (`close` or `ohlcv`), `outputs` (column
  names) and `version`, so the bridge knows what to load and which columns exist. Tests check
  all but `version` against what each indicator does.
- **Multi-column indicators need `column=`**, using the indicator's own names, so MACD's is
  `ind.macd(…)@daily:histogram`, not `:hist`.
- **Fingerprints** also cover indicator and transform versions. They leave out `rows` and
  `universe`, so a `ModelSpec` (D14) must record those two itself.
- **Sets that disagree on `rows` or `universe` don't combine** (an error, not a silent pick).
- `family` expands lists, ranges and arrays, with every combination if several vary;
  `indicator_family` does the same for bridged indicators.
- `@label` / `Label` weren't built: D11 replaced them with targets (phase 5).

**Phase 2 (2026-12-23)** (`features/data.py`, `features/build.py`):
- **One source, several views (D3):** `load_source(conn, universe)` gives a `UniverseSource`, and
  `FeatureData(source, timeframe)` is a view of it, so a set mixing timeframes loads data once.
- **`build(conn, set, …)`** takes the connection first, like the rest of the project. Rows are the
  (date, symbol) pairs with a bar on the row frequency.
- **Completed periods go by label:** a weekly bar counts from its Friday, a monthly one from the
  last business day. In a week with no Friday session it shows on the next trading day: a day
  late, never early.
- **Own bars:** a series feature sees one stock's bars with its missing days left out, so `ret(21)`
  is 21 of that stock's bars and one gap doesn't blank a whole window.
- **`as_of` cuts the data before computing**, not just the rows. Share counts are put on today's split
  basis before the cut, because prices already are: cutting first would make a pre-split market
  cap 10× too small.
- Infinite results become NaN. Hourly features join as each stock's last value of the day.
- **Not point in time:** membership and tags are today's. The universe is the stocks watched *now*,
  so past returns carry survivorship bias. Models trained on it will look better than they are.

**Findings on prod (read-only, 2026-12-23):** 97 stocks, 162,452 daily rows, data to 2026-12-18.
- Load 3.9 s, daily OHLCV 3.2 s more, and hourly bars 3.6 s more if needed.
- A 41-column trial set (returns, indicators on daily and weekly, ranks) built in 1.8 s. The Parquet
  cache (phase 6) looks unnecessary.
- Daily closes match `load_daily_closes` on every row. Builds cut at 2023-06-14 and 2026-03-31 match
  the full build on every value.

**Phase 3 (2026-12-23)** (`features/price.py`, `relative.py`, `fundamental.py`, `sets.py`): `v1` has 41
columns, not "about 35", because each value multiple comes raw, vs its own 5 years and vs peers.
- **MACD is a share of the price** (`macd_hist_pct`), not the raw `ind.macd` in D8. The raw histogram
  is in dollars, so across stocks it mostly measures the share price. `atr_pct` does the same.
- **Window parameters are `bars`, not `days`** (`ret(bars=21)@daily`, `ret(bars=4)@weekly`), since
  `days=4` on weekly bars would mean four weeks.
- **`beta` and `corr` are weekly features** over 104 weeks, and join daily rows as of the last
  completed week.
- **`fcf_yield` comparisons are differences**, not ratios: a yield can be zero or negative.
- **No real industry or sector group means no `_vs_peers` value**, as in the fair-value model.
- **A figure the newest filing lacks is NaN**, as in `metrics_snapshot`; it isn't taken from an older one.
- **`@feature(timeframes=…)`** (new) refuses timeframes the maths doesn't fit, e.g. weekly bars for a
  volatility annualised by 252.
- **Shared inputs** `multiples` and `metrics` mean the TTM tables are built once per run.

**Findings on prod (read-only, 2026-12-23):** 162,452 rows × 41, load 5.5 s, build 7.9 s.
- Nine features spot-checked at 2024-06-14 and 2026-12-18 equal their snapshot models, gaps included.
  Builds cut at 2023-06-14 and 2026-03-31 equal the full build.
- **Few rows are complete:** 15% overall, and 16 of 97 stocks on 2026-12-18. The 23 price features are
  complete for 95 of 97. The gaps are fundamentals: 12 foreign filers have none, and
  `net_debt_to_op_income` (48%), `pfcf_vs_peers` (54%) and `gross_margin` (59%) are thin. So
  **clustering can't just drop incomplete rows**: use the price features, or an imputer.
- **Value features have long tails** (P/E up to 5,578). Use `.rank()` for clustering.
- **Suspect source data**, passed through unchanged: CTVA −82% on 2026-07-17 (looks like an unadjusted
  spin-off) distorts its returns, volatility and stretch; gross margin is above 100% for CAT
  (May 2024 – Mar 2025) and EXEL (Aug 2021 – Mar 2022), which can't be right.
  CTVA's was a stale price basis after its October 2026 spin-off, fixed in prod the same day.
  Both are on the board: `CTVA price history not split-adjusted`, `Gross profit wrong for some filers`.

**Phase 4 (2026-12-23)** (`main.py`, `tests/test_cli_features.py`):
- `features build` prints a summary, and writes only with `--out`. It checks the path first, and won't
  overwrite a file without `--force`.
- **CSV by default, not Parquet.** `.parquet` works only if `pyarrow` is installed, and it isn't: pandas 3
  switches its text columns to `pyarrow` storage across the whole app once it is, too wide a change
  for a file format. Revisit if CSVs get slow (2026 so far: 23,490 rows, 17 MB).
- `features coverage` lists the thinnest first, over all rows and on the last day; `--by-stock` turns
  it round.
- Phase 6 (the cache) isn't needed: the full `v1` build takes about 8 s.

## Open questions

None blocking. All calls answered (D7, D8, D10 on 2026-12-21; D12, D13, D15 on 2026-12-22). To
confirm when XGBoost starts: the reading above that only the return model is trained first.

## Links

- `indicators.py` (registry pattern, `check_params`), `data_models/__init__.py` (`Asset`, `Market`
  indicator families), `utils/bars.py` (resampling, session rules).
- `price_models/market_comparison.py` (`load_comparison_data`, `known_from`, `asof_panel`),
  `price_models/valuation_score.py` (`load_universe`, the score's missing-data rule),
  `price_models/price_stats.py`, `price_models/fundamental_metrics.py`.
- `project/design/price-models.md`, `project/design/valuation-model.md`.
- Board: `Feature Generation Workflow`, `Basic clustering analysis`, `XGBoost Model`,
  `ML model storage and registry`.
