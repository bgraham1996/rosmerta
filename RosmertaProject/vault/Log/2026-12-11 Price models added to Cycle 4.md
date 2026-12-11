---
FileType: 📓 Log
Date: 2026-12-11
Span: 2026-12-11
Cycle: "[[Cycle 4]]"
tags: [planning, board]
---

# Price models added to Cycle 4

bg asked for more Cycle 4 work on **price models based on financials and stock movements**, and on **averages to compare individual stocks against** (market vs asset), to help assess potential investments.

## What changed
- **New epic [[Price Models and Market Comparison]]**, with six new child items, all `Cycle: "4"`: [[Benchmark and peer-average series]], [[Asset vs market relative metrics]], [[Valuation multiples history]], [[Fair-value price model]], [[Price movement range model]], [[Market vs Asset view]].
- **Two backlog items pulled in** (bg: build on them rather than replace them): [[Goals-Oriented Stats Layer]] as the foundation (its fundamental-to-price bullet moved to [[Valuation multiples history]]), and [[Basic Valuation Model]] as the stretch goal (its factors re-pointed at the new items; no longer waits on [[Fundamentals Gap Detection]]; priority 🟡 → 🟢).
- **Design note** `project/design/price-models.md`: decisions D1–D7 proposed, three questions open for bg.
- [[Cycle 4]] gained objective 4 and a new section; [[V1003]] scope extended.

## Rule override
The [[Cycle 3]] retro rule says mid-cycle additions must replace a named item. bg chose to **add without swapping**. Open scope goes from 4 items to 12 in a two-week holiday cycle, so a carry-over into [[Cycle 5]] is likely. The cut order is written on the cycle note.

## Decisions (bg, later on 2026-12-11)
- **Benchmarks: SPY + XLV** (D1 confirmed).
- **DCF deferred** (D5c): [[Fair-value price model]] uses peer and own-history multiples only.
- **Composite score next cycle:** [[Basic Valuation Model]] goes back to the backlog with `Cycle` blank, slated for [[Cycle 5]]. Cycle 4 therefore takes 7 epic items, not 8, and open scope is 11 items.

## Prod data checked (read-only)
`core` 97 stocks; `sector` tags on 99 stocks / 11 sectors (healthcare 39; several sectors with under 5 members, hence the D2 fallback); `industry` tags on 99 / 42; fundamentals for 85 stocks to 2026-10-03; no index ETF stored; latest price bar 2026-11-16.
