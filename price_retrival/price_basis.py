"""Catch a split or spin-off that left stored bars on an old price scale.

After one, IB rescales a stock's *whole* history, but an incremental fetch only
brings the newest bars. The older ones keep the old scale and the join looks
like a crash (CTVA, 2026: a false 82% one-day fall, from a spin-off factor of
5.571).

Every incremental fetch starts again at the last stored bar's day, so it brings
back some bars we already hold. ``basis_factor`` compares them, at no cost in
extra requests. When they differ by one steady factor the fetcher
(``IBStockDataFetcher.get_hourly_bars``) refetches the full history, and
``rebuilt_candles`` makes the replacement. Everything here is pure.

Candles are ``(timestamp, open, high, low, close, volume)`` tuples.
"""
from __future__ import annotations

import csv
import statistics
from pathlib import Path
from typing import Optional

#: Overlapping bars this close count as the same scale. On 2026-12-23 every
#: correct stock was within 0.07% of IB.
TOLERANCE = 0.005
#: How far one bar's ratio may sit from the median and still be one factor.
STEADY = 0.005
#: A refetch must return at least this share of the stored bars to replace them.
MIN_COVERAGE = 0.98


def _opens(candles) -> dict:
    return {c[0]: float(c[1]) for c in candles if c[1] is not None and float(c[1]) > 0}


def basis_factor(stored, fetched) -> Optional[float]:
    """Stored price ÷ fetched price when the shared bars are on different
    scales, else None.

    Uses opens: the last stored bar may have been saved unfinished, and only
    its open is settled. Ratios that disagree with each other are ordinary data
    corrections, not a rescaling, and give None.
    """
    old, new = _opens(stored), _opens(fetched)
    ratios = [old[t] / new[t] for t in old.keys() & new.keys()]
    if not ratios:
        return None
    factor = statistics.median(ratios)
    if abs(factor - 1) <= TOLERANCE:
        return None
    if any(abs(r / factor - 1) > STEADY for r in ratios):
        return None
    return factor


def rebuilt_candles(stored, refetched) -> tuple[list, int]:
    """``(candles, rescaled)``: ``refetched`` plus any stored bar it lacks.

    Such a bar is put on the new scale with the factor of the nearest earlier
    shared bar (else the next one); ``rescaled`` counts them. Raises ValueError
    when the refetch covers under ``MIN_COVERAGE`` of the stored bars.
    """
    stored = sorted(stored, key=lambda c: c[0])
    new = {c[0]: c for c in refetched}
    old, fresh = _opens(stored), _opens(refetched)
    missing = [c for c in stored if c[0] not in new]
    if stored and 1 - len(missing) / len(stored) < MIN_COVERAGE:
        raise ValueError(f'the refetch returned only {len(stored) - len(missing)} '
                         f'of {len(stored)} stored bars')
    factor = next((old[c[0]] / fresh[c[0]] for c in stored
                   if c[0] in old and c[0] in fresh), 1.0)
    out = dict(new)
    for c in stored:
        if c[0] in old and c[0] in fresh:
            factor = old[c[0]] / fresh[c[0]]
        elif c[0] not in new:
            t, o, h, l, close, v = c
            out[t] = (t, *(round(float(x) / factor, 4) for x in (o, h, l, close)),
                      int(round(float(v) * factor)))
    return [out[t] for t in sorted(out)], len(missing)


def write_backup(folder: Path, name: str, candles) -> Path:
    """Save ``candles`` to ``folder/name.csv`` before they're replaced. Never
    overwrites: a number is added when the file exists."""
    folder.mkdir(parents=True, exist_ok=True)
    path, n = folder / f'{name}.csv', 1
    while path.exists():
        n += 1
        path = folder / f'{name}-{n}.csv'
    with path.open('w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        w.writerows(candles)
    return path
