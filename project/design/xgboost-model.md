# XGBoost model — design and first result

Status: **evaluator built 2026-12-27; the first return model shows no skill, so nothing predicts live.**
Targets, one model per target and the baseline were decided in `feature-sets.md` (D11–D15). Board:
`RosmertaProject/vault/Dev-Items/XGBoost Model.md`.

## Question

Can a model trained on the stored features rank stocks by their return over the next 21 trading days
better than the transparent valuation score does?

## Decisions

- **X1: target** `fwd_excess_ret(bars=21)`: return from today's close, less the average stock's.
  `bars`, not `days`, to match the features. `drop_hit(bars=21, threshold=0.08)` is defined but not
  trained: bg's call was to wait until the return model shows something.
- **X2: walk-forward.** Test from 2022-01 in six-month blocks, retraining on all earlier data each time.
  A training row counts only if its 21 bars, plus 5 spare, ended before the block starts.
- **X3: train on every fifth day**, because daily rows overlap 20 days in 21, and on the target's **rank**
  that day, so a few huge moves don't dominate. Testing always uses real returns.
- **X4: settings fixed before the first run and not tuned on it** (`ml/spec.py`): 300 trees, depth 3,
  learning rate 0.03, strong regularisation. Trying settings against the same test months until one
  works would only fit the test.
- **X5: baselines on the same month-ends and stocks:** a linear model (ridge), the valuation score and
  its momentum pillar.
- **X6: nothing is saved or shown elsewhere.** Storage belongs to `ML model storage and registry`, the
  side-by-side view to the lens (D15). Both wait for a model worth keeping.

## As built

- `features/targets.py`: `@target`, `Target`, `target_panel` and the two targets. A `FeatureSet` refuses
  a `Target`. The forward-looking indicators aren't bridged yet, because nothing needs them.
- `ml/`: `walk_forward.py` (splits), `spec.py` (`ModelSpec` and its id), `evaluate.py`.
- `v1-ranked`: `v1` with every feature as its percentile that day.
- CLI: `rosmerta model evaluate [--features] [--bars] [--first-test]`. Read-only.

## Findings (prod, data to 2026-12-18, 58 month-ends from 2022-01)

| Signal | IC | t | Top − bottom fifth, 21 days |
|---|---|---|---|
| **XGBoost, `v1-ranked`** | −0.029 | −1.3 | −0.6% |
| Ridge, `v1-ranked` | −0.020 | −0.8 | +0.3% |
| XGBoost, `v1` | −0.009 | −0.4 | −0.5% |
| XGBoost, `price-ranked` | −0.022 | −1.1 | −0.3% |
| Valuation score | +0.053 | +2.5 | +1.6% |
| Momentum pillar | +0.034 | +1.1 | +1.7% |

- **No skill in any of the four**, in any year. The valuation score is ahead of XGBoost by 0.082
  (paired t 2.7).
- **It isn't a wiring fault.** With a weak planted signal added to the real features, the model's IC
  goes from −0.029 to +0.048. It fits its own training rows at 0.34, so it learns patterns that don't
  repeat.
- **Importance is flat:** the top feature has 3.1% of the gain against 2.4% if all 41 were equal.
- **Don't over-read the score.** 0.053 is a good stretch: since 2020 it's 0.024 (t 1.3), as first
  measured.
- Likely reasons: 97 stocks and two years before the first test are few for 41 features, and one month's
  relative return is mostly noise. The board item itself assumed 500–1,000 stocks.
- All of it is before costs, and the universe is today's watchlist (survivorship).

## Next (bg to pick)

1. **Train the drop-risk target.** Volatility persists, so this should be more predictable than return.
   The bar is a model using `vol(bars=63)` alone (D13).
2. **Widen the universe** to several hundred stocks: the real fix for the return model, but a large fetch.
3. **Predict 63 days**, where momentum has done best. Cheap, but one more try on the same test months.
