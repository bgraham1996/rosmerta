# Feature sets — design

Status: **proposed 2026-12-21** (draft; needs bg's calls on D5, D7, D8 and D10). Board item:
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
labels are kept apart from features.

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

### D5: Labels are a separate registry → **`@label` with the same spec shape, horizon declared** (**needs your call** on the first label)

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

### D7: Persistence → **compute on demand first; then a per-feature Parquet cache** (**needs your call**)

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

### D8: The v1 feature list (**needs your call**, see the proposal)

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

### D10: Where it lives and how it's run → **a top-level `features/` package plus `rosmerta features …`** (**needs your call** on the name)

```
features/
  registry.py   @feature, @label, Feature, Label, FeatureSet, check_params reuse, fingerprints
  data.py       FeatureData (one per universe + timeframe)
  build.py      build(set, as_of, start) → (matrix, coverage); the point-in-time join
  price.py      ret, vol, stretch, range features
  relative.py   excess_ret, beta, corr, ranks
  fundamental.py  multiples and metrics features
  labels.py     fwd_excess_ret and the indicator bridge for labels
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

## Out of scope / later

- A **walk-forward splitter** (train/test windows with a gap of the label's horizon). It belongs to
  `XGBoost Model`, but D5's horizon is designed for it.
- **Feature importance and selection tools.**
- **Futures features** through `FeatureData(universe='ES.c1', timeframe=…)`, once
  `Futures in Asset and Market` decides how futures sit in the analysis layer.
- A dashboard view of a feature set.

## Build plan

Each phase is usable on its own and has tests on the FakeDB/fixture panels (no DB, no network).

1. **Registry and specs** (`features/registry.py`): `@feature`, `Feature`, keys, parameter checks,
   transforms (`rank`, `zscore`), `FeatureSet` composition and fingerprints, and the `lookahead`
   flag on `@register` with the five forward indicators marked. Tests: keys, composition algebra,
   that bridging a forward indicator raises.
2. **Data and builder** (`data.py`, `build.py`): `FeatureData` over fixture panels; the as-of join
   across timeframes; NaN and coverage. Tests: the point-in-time truncation test, run over every
   registered feature; weekly-on-daily alignment uses only completed weeks.
3. **v1 features** (`price.py`, `relative.py`, `fundamental.py`) and the `v1` set. Values checked
   against the snapshot models (`stock_stats`, `relative_metrics`, `multiples_snapshot`) at one
   date, so the two paths can't drift.
4. **CLI** (`features list|show|build|coverage`) and a prod run of `v1`, with timings and coverage
   in *Findings*.
5. **Labels** (`labels.py`): the first label and the horizon trim. This can wait until XGBoost
   starts. Clustering doesn't need it.
6. **Cache** (D7 phase 2), only if phase 4 shows a build is slow.

Then `Basic clustering analysis` takes the `v1` matrix at one date (adding `scikit-learn`).

## Open questions

1. **D5:** first label: forward 21-day excess return vs the universe (my pick), raw return, or a
   top-quintile class?
2. **D7:** compute on demand with an optional Parquet cache (my pick), or a Postgres table?
3. **D8:** the v1 list: add or drop anything? Dividend features in v1, or a separate set?
4. **D10:** `features/` at the top level (my pick) or under `data_models/`?

## Links

- `indicators.py` (registry pattern, `check_params`), `data_models/__init__.py` (`Asset`, `Market`
  indicator families), `utils/bars.py` (resampling, session rules).
- `price_models/market_comparison.py` (`load_comparison_data`, `known_from`, `asof_panel`),
  `price_models/valuation_score.py` (`load_universe`, the score's missing-data rule),
  `price_models/price_stats.py`, `price_models/fundamental_metrics.py`.
- `project/design/price-models.md`, `project/design/valuation-model.md`.
- Board: `Feature Generation Workflow`, `Basic clustering analysis`, `XGBoost Model`,
  `ML model storage and registry`.
