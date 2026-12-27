# XGBoost model — design and first result

Status: **built 2026-12-27. The return model shows no skill. Drops can be predicted, but volatility alone does
it as well as XGBoost. `rosmerta model drops` shows that simple estimate for the open book.**
Targets, one model per target and the baseline were decided in `feature-sets.md` (D11–D15). Board:
`RosmertaProject/vault/Dev-Items/XGBoost Model.md`.

## Question

Can a model trained on the stored features rank stocks by their return over the next 21 trading days
better than the transparent valuation score does?

## Decisions

- **X1: target** `fwd_excess_ret(bars=21)`: return from today's close, less the average stock's.
  `bars`, not `days`, to match the features. Then `drop_hit(bars=21, threshold=0.08)`, which bg brought
  forward on 2026-12-27 after the return result.
- **X2: walk-forward.** Test from 2022-01 in six-month blocks, retraining on all earlier data each time.
  A training row counts only if its 21 bars, plus 5 spare, ended before the block starts.
- **X3: train on every fifth day**, because daily rows overlap 20 days in 21, and on the target's **rank**
  that day, so a few huge moves don't dominate. Testing always uses real returns.
- **X4: settings fixed before the first run and not tuned on it** (`ml/spec.py`): 300 trees, depth 3,
  learning rate 0.03, strong regularisation. Trying settings against the same test months until one
  works would only fit the test.
- **X5: baselines on the same month-ends and stocks:** a linear model (ridge), the valuation score and
  its momentum pillar.
- **X7: how drops are judged.** AUC within each month-end, so knowing that the whole market is risky earns
  nothing; Brier score against the base rate known at the time, which does reward it; and calibration.
  The raw `v1` set, not the ranked one, because a probability needs levels. **The bar is a one-input
  model on 63-day volatility** (the `vol-only` set, D13).
- **X8: `rosmerta model drops`** (bg, 2026-12-27) trains the volatility-only model on every finished window and
  shows today's chance for the open positions in the stored trades (not the `holdings` watchlist, which can
  lag them) or for `--symbol`. Read-only; nothing is stored. A stock too new to have a volatility gets
  no estimate.
- **X9: volatility goes in logged** (`log_vol(bars=63)`). Raw, it overstated calm stocks and understated
  risky ones. This was changed after seeing the test months, but the ranking is the same by construction
  and the Brier score improved at all four drop sizes tried (5%, 8%, 12%, 20%).
- **X6: nothing is saved or shown elsewhere.** Storage belongs to `ML model storage and registry`, the
  side-by-side view to the lens (D15). Both wait for a model worth keeping.

## As built

- `features/targets.py`: `@target`, `Target`, `target_panel` and the two targets. A `FeatureSet` refuses
  a `Target`. The forward-looking indicators aren't bridged yet, because nothing needs them.
- `ml/`: `walk_forward.py` (splits), `spec.py` (`ModelSpec` and its id), `evaluate.py`.
- `v1-ranked`: `v1` with every feature as its percentile that day.
- CLI: `rosmerta model evaluate [--target return|drop] [--threshold] [--features] [--bars] [--first-test]`. Read-only.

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

## Findings: 8% drop within 21 days (same months, 5,457 cases)

| Forecast | AUC | Brier score better than the base rate by |
|---|---|---|
| **Volatility only (logistic, logged)** | 0.690 | 6.7% (5.7% unlogged) |
| XGBoost, `v1` | 0.678 | 5.4% |
| Logistic, `v1` | 0.666 | 3.4% |
| Base rate | 0.500 | 0 |

- **Drops are predictable, and volatility is all of it.** XGBoost's AUC is 0.013 *below* volatility alone
  (paired t −2.2), and 41 inputs make the linear model worse too. XGBoost's top four inputs include
  three volatility measures.
- **Volatility alone is reasonably calibrated.** Its calmest tenth was given 19% and dropped 16% of the
  time; the middle is within a few points; **its riskiest tenth was given 52% and dropped 58%**, so read
  high numbers as slightly low. At 12% drops: 8% said, 5% happened; 35% said, 45% happened. XGBoost spreads wider and is less honest at the
  ends: 60% said, 52% happened; 16% said, 20% happened.
- The base rate moves a lot (25% in 2021, 44% in 2022), and nothing here foresees that.
- So a fixed 8% drop is mostly a volatility question. If a drop probability is wanted, use the one-input
  model. D13's vol-scaled threshold asks the harder question: an unusually big drop *for this stock*.

## Next (bg to pick)

1. **Widen the universe** to several hundred stocks: the real fix for the return model, but a large fetch.
2. **The vol-scaled drop target** (D13). Expect little, since volatility was what worked.
3. **Predict 63 days**, where momentum has done best. Cheap, but one more try on the same test months.
