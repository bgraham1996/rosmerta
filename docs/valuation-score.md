# Valuation score — user guide

The valuation score gives every stock in your watchlist one number from 0 to 100: how attractive
it looks right now on **value**, **momentum** and **growth**. Use it to decide which names to look
at first. You can see where each point came from, so a high score is never a black box.

You can use it in two places:

- **The CLI:** `rosmerta score` prints a ranked table in the terminal.
- **The dashboard:** the **Score** tab in **Market vs Asset** has editable weights, a chart and a
  backtest button.

Both read the database and never write to it. The score was added on 2026-12-17.

> **It's a screen, not a timing signal.** The backtest (see [Is it any good?](#is-it-any-good))
> found a real edge only in the momentum part. Read the score as "where to look", then check the
> stock yourself.

---

## The short version

```bash
rosmerta score                                  # top 25 of core + holdings, equal weights
rosmerta score --top 0                          # every stock, unscored ones at the bottom
rosmerta score --weights value=2,momentum=1,growth=1   # lean towards value
rosmerta score --as-of 2026-06-30               # the score as it stood on a past date
rosmerta score --backtest                       # add the backtest table
rosmerta dashboard                              # then open Market vs Asset → Score
```

`rosmerta` is the zsh alias for `~/dev/rosmerta_neo/.venv/bin/python ~/dev/rosmerta_neo/main.py`.
From the project directory, `uv run main.py score …` does the same thing.

**You need:**

- the PostgreSQL connection in `.env` (`DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASS`);
- prices and fundamentals already stored for the watchlists you score. The nightly
  `refresh run` keeps them current.

You don't need the IB Gateway.

---

## How the score is built

### Three pillars

Each pillar averages a few **factors**. Each factor is a **percentile rank** across all the stocks
being ranked: 100% is the most attractive stock on that factor and 0% the least.

| Pillar | Factor | What it measures | Better is |
|---|---|---|---|
| **Value** | Fair-value upside | Distance from today's price to the middle of the fair-value band | higher |
| | Cheap vs peers | P/E, P/S, P/FCF and EV/Sales against the median of the stock's industry or sector peers | cheaper |
| | Cheap vs own 5 years | The same multiples against the stock's own 5-year median | cheaper |
| **Momentum** | Excess return 6m | 6-month return minus the average of the other stocks | higher |
| | Excess return 1y | The same over 1 year | higher |
| **Growth** | Revenue growth | Trailing-12-month revenue against a year earlier | higher |
| | EPS change | Trailing-12-month EPS change, divided by the size of last year's EPS | higher |
| | FCF margin | Trailing-12-month free cash flow divided by revenue | higher |

Some notes on the factors:

- **Cheap vs peers** only counts when the stock has a real peer group: at least 5 stocks sharing
  its industry or sector tag. For stocks without one, the value pillar uses the other two
  factors.
- **The cheapness factors** rank each multiple separately and then average the ranks. One wild
  P/E can't decide the factor.
- **EPS change** keeps the sign right when last year was a loss: a swing from loss to profit
  counts as strong growth.
- **Fundamentals are point-in-time.** A quarter counts only from 45 days after its period end
  (75 days for annual figures). That matches when it was really public, so the score for a past
  date only uses what you could have known then.

### Points and the score

- Each pillar gets a weight. The default is **equal thirds**.
- A pillar's **points** are its weight × its pillar score × 100. The points of the three pillars
  **add up to the score**. That's how the table and the chart show where a score came from.
- **Missing data is never filled in.** If a stock has no growth data, its value and momentum
  weights are scaled up to make 100%, and the coverage column says `no growth`.

### Which stocks get a score

A stock is scored only if both of these hold:

- it has a **value** pillar (this is a valuation model);
- the pillars it has carry **at least 60%** of the total weight.

Otherwise it's listed at the bottom with no score, and **Coverage** says why. For example,
`unscored: no value` usually means a foreign filer with no SEC EDGAR fundamentals.

### Entry context (shown, not scored)

These columns help you judge timing, but they never change the score:

- **Entry**: how far the price is from its 200-day average, compared with the stock's own last 5
  years.
  - `stretched`: in its top 20% for distance above the average.
  - `pulled back`: in its bottom 20%.
  - `normal`: anywhere in between.
- **vs band**: whether the price is `below`, `inside` or `above` the fair-value band.

### Which stocks are ranked

By default, `core` and `holdings` are ranked **together**, so your positions always appear even if
they aren't in `core`. Stocks you hold are marked **●**.

---

## The CLI: `rosmerta score`

| Option | Default | What it does |
|---|---|---|
| `--lists TEXT` | `core,holdings` | Comma-separated watchlists to rank together. |
| `--top INTEGER` | `25` | Rows to show; `0` shows all. |
| `--weights TEXT` | equal thirds | Pillar weights such as `value=40,momentum=30,growth=30`. Any non-negative numbers work and are rescaled to 100%. A pillar you leave out gets 0. |
| `--as-of TEXT` | latest close | Score as of `YYYY-MM-DD`, using only data known by then. |
| `--backtest` | off | Also print the backtest table (below). It takes a few seconds. |

**Example:** `rosmerta score --top 8`. You should see something like this (prod, prices to
2026-12-15):

```
                     Valuation score — core, holdings — as of 2026-12-15
┏━━━┳━━━━━━━━┳━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━┓
┃ # ┃ Symbol ┃ Score ┃ Value (33%) ┃ Momentum (33%) ┃ Growth (33%) ┃ Upside ┃ Excess 1y ┃ Rev growth ┃ Entry     ┃ Coverage ┃
┡━━━╇━━━━━━━━╇━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━┩
│ 1 │ MU     │  74.0 │        22.8 │           18.5 │         32.6 │   +71% │     +201% │      +256% │ normal    │ full     │
│ 2 │ EXEL   │  73.6 │        19.1 │           29.5 │         25.0 │    +8% │      +47% │        +9% │ stretched │ full     │
│ 3 │ DXCM   │  70.5 │        25.6 │           19.3 │         25.6 │   +62% │       +3% │       +13% │ normal    │ full     │
│ 4 │ LLY    │  70.0 │        14.7 │           26.2 │         29.2 │    -3% │      +13% │       +46% │ normal    │ full     │
│ 5 │ ADSK ● │  68.7 │        27.9 │           12.8 │         28.1 │   +71% │      -40% │       +18% │ normal    │ full     │
…
83 of 97 scored; pillar columns are points (they add up to the score). ● = in holdings. …
```

How to read the table:

- The **Value / Momentum / Growth** columns are **points**, and the header shows each weight. For
  MU, 22.8 + 18.5 + 32.6 = 74.0.
- **Upside**, **Excess 1y** and **Rev growth** are the raw inputs behind three of the factors.
- **#** is the rank among scored stocks.

---

## The dashboard: Market vs Asset → Score

Start the dashboard with `rosmerta dashboard` (or `uv run main.py dashboard`), open
<http://127.0.0.1:8050>, pick **Market vs Asset** and click the **Score** tab.

### Controls

| Control | Default | Effect |
|---|---|---|
| **Watchlist** (top of the view) | `core` | The main list to rank. It's shared with the other tabs. |
| **Value / Momentum / Growth** | 1 / 1 / 1 | Pillar weights. Any non-negative numbers work; blank counts as 0. The table and chart update when you press Enter or leave the box. |
| **Include holdings** | on | Ranks `holdings` together with the watchlist. |

The **Benchmark** dropdown doesn't affect the score. Momentum is always measured against the
average of the other ranked stocks.

### What's on the tab

- **Status line:** the as-of date, and which stocks couldn't be scored and why.
- **Headline strip:**
  - how many stocks were scored;
  - the top stock and the median score;
  - where each of your holdings ranks (e.g. `ADSK #5`);
  - the weights in use.
- **Grid:** one row per stock, sorted by rank. You can sort, filter and resize the columns; hover
  a header for a tooltip.

  | Column | Meaning |
  |---|---|
  | Rank, Ticker (● = held), Name | |
  | Score | 0–100 |
  | Value, Momentum, Growth | Points per pillar; they add up to Score |
  | FV upside | Fair-value upside (raw value) |
  | Cheap vs peers, Cheap vs own 5y | The two cheapness factors, as percentile ranks |
  | Excess 6m, Excess 1y | Raw excess returns |
  | Rev growth, EPS change, FCF margin | Raw growth inputs |
  | Entry, vs band | Context only (see above) |
  | Coverage | `full`, `no <pillar>`, or `unscored: …` |
  | Lists | Which watchlists the stock is in |

- **Click a row** to open the **Stock** tab on that ticker, with its price, fair-value band and
  peers.
- **Points chart:** stacked bars for the top 25. Each bar's segments are its value, momentum and
  growth points, so it shows at a glance whether a high score is broad or rests on one pillar.
- **Run backtest:** runs the backtest (below) with the current weights and lists. It takes about
  5 seconds and only runs when you click it.

---

## Is it any good?

The backtest asks: **did stocks that scored higher go on to beat the others?**

1. At every month-end since 2020, it ranks the stocks by score using only data known on that
   date.
2. It measures each stock's return over the next 21, 63 and 126 trading days (about 1, 3 and 6
   months), minus the average of all the stocks.

It reports:

- **Mean IC:** the average rank correlation between score and later return. 0 means no
  relationship. Around 0.05 is a useful edge for a ranking like this.
- **IC t-stat:** how consistent the IC was. Above about 2 is unlikely to be luck. Treat it as
  rough, because the overlapping horizons overstate it.
- **IC > 0:** the share of months where the IC was positive.
- **Top − bottom:** the average gap between the top fifth and the bottom fifth.

Result on prod, 2026-12-17, with equal weights (about 80 month-ends):

| Signal | Mean IC (21 / 63 / 126 days) | t-stat at 63 days |
|---|---|---|
| Composite score | +0.025 / +0.024 / +0.030 | 1.1 |
| Value | −0.015 / −0.018 / −0.026 | −0.8 |
| Momentum | +0.041 / +0.057 / +0.076 | 2.6 |
| Growth | +0.014 / +0.015 / +0.017 | 0.7 |

What this says:

- **Only momentum shows a real edge.** Value was slightly negative over this period: cheap stocks
  tended to stay cheap. Growth was about zero.
- **The composite is positive but weak.** Value and momentum tend to disagree, because the cheap
  names are mostly the ones that have fallen, so they partly cancel out.
- **The weights were set on purpose, not fitted to this result.** With about 90 stocks over 6
  years, tuning them to the backtest would mostly fit noise. Use `--weights` or the weight boxes
  to explore, and treat any reweighting as a judgement call.

---

## Troubleshooting

**A stock I expected is missing or says `unscored: no value`.**
It has no valuation multiples. Usual causes:

- It's a foreign filer with no SEC EDGAR fundamentals (e.g. ASML, AZN, NVO, TSM).
- It isn't profitable and has little revenue yet (e.g. OKLO).
- Its stored fundamentals lack a share count. **V** is in this state as of 2026-12-17.

`rosmerta fetch fundamentals <TICKER>` refreshes the data, but foreign filers will stay unscored.

**A stock tops the value-weighted list with an absurd upside, e.g. +500% or more.**
It's usually a data problem, not a bargain. CTVA has an unadjusted price drop on 2026-07-17, and
the fair-value model can be thrown by an odd share count or a one-off profit. Check the stock on
the **Stock** tab before acting on it.

**`Error: Invalid value for --weights`.**
Use `pillar=number` pairs with the pillars `value`, `momentum` and `growth`, e.g.
`--weights value=2,momentum=1`. Weights can't be negative or all zero. In the dashboard the same
problem shows as `Weights: …` in the status line.

**The as-of date is old.**
The score uses the latest stored close. Run `rosmerta refresh status` to check freshness. If
prices are stale:

- check that the Gateway is up (`rosmerta gateway status`);
- check that last night's refresh ran (`refresh status` lists recent runs);
- or bring a list up to date by hand with `rosmerta bulk price --list core`.

**The dashboard doesn't show data I just refreshed.**
The dashboard caches loaded data for 15 minutes. Wait, or restart `rosmerta dashboard`.

**The first load of the Score tab is slow.**
The first score for a watchlist takes about 10–15 seconds while it builds the valuation history.
After that, changing weights is instant until the 15-minute cache expires.

**Clicking a holdings-only stock says it "is not in the 'core' watchlist".**
The Stock tab only looks within the selected watchlist. Switch the **Watchlist** dropdown to
`holdings` to open that stock.

**`could not connect to server` / `No watchlist (is the database reachable?)`.**
Check the `DB_*` settings in `.env` and that PostgreSQL is running.

---

## See also

- [Design notes](../project/design/valuation-model.md): why the factors and rules are what they
  are, and the full findings.
- [Indicators reference](indicators.md).
