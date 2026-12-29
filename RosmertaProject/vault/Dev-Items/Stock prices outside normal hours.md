---
FileType: 🚥 Dev Item
Type: Feature
Status: Backlog
Priority: 🟡
Bucket: ingestion
Cycle:
DependsOn:
StartDate:
EndDate:
tags:
---
> [!info] 2026-12-28: asked for by bg, after checking which hours each kind of price data covers.

# Summary
Store pre-market and after-hours bars for stocks and ETFs. Today only the normal session (9:30–16:00 New York) is fetched, because `get_hourly_bars` asks IB for `useRTH=True` on everything except FX. A move on evening earnings therefore shows only as a jump at the next open. Futures and FX already cover all hours.

The new bars must stay apart from the normal ones. Daily closes, 52-week ranges, gap checks, scores and features are all built from every `'1 hour'` row, so mixing them in would quietly change all of those.

# Development Plan
- [ ] Decide what it's for first (earnings reactions, opening gaps, stop levels, live view): that sets the stocks, history and bar size.
- [ ] Decide how to keep the bars apart. Options: a `session` column on `price_bars`, a separate table, or a distinct `bar_size` label. A label needs no migration but overloads the column; every existing read must return normal-session bars only.
- [ ] Pilot on a few stocks: how far back IB goes, which hours it returns, how many bars are empty or thin, and how long it takes.
- [ ] Fetch with `useRTH=False` as an option, off by default, and store only the bars outside the session.
- [ ] Set which trading day the evening bars belong to (`SESSION_RULES` in `utils/bars.py`).
- [ ] Handle splits: `price_basis.py` rescales the normal bars, so these need the same treatment.
- [ ] Decide whether the scheduled refresh keeps them current. It adds requests for every stock.
- [ ] Look into the 344 stored stock bars stamped 8:00 or 16:00 New York time (of about 1.4 million); normal-session bars shouldn't start then.
- [ ] Tests: existing daily closes and scores are unchanged once the new bars are stored.

# Dependencies
##### Requires
- `price_retrival/ib_api.py`, `price_retrival/ohlcv_store.py`, `utils/bars.py`.
# Links
##### Relevant Docs
- [[Bar-size storage model]], [[IB historical-data pacing governor]], [[Live data streaming]].
