"""Put each fiscal year of SEC facts on one basis before Q4 is derived.

Q4 is full year − (Q1 + Q2 + Q3), which only works when all four describe the
same business the same way. Taking the latest filing for each period breaks that:

- **Restatements.** After a spin-off the next 10-K restates the full year, but
  often not its quarters (MMM 2022: 26.2 − 26.2 = 0.0 bn), or a later 10-Q
  restates one quarter alone (HON Q3 2025).
- **Mixed tags.** MA's 10-Qs tag revenue twice, its 10-K once, so the quarters
  came from one tag and the year from the other (Q4 2022 = −3.7 bn).

``one_basis`` returns the facts with the conflicting ones left out, so the usual
"latest filing wins" extraction then gives a matching set. Years with a single
version of revenue are untouched. Only the quarters and Q4 use this: the fetcher
stores full years as last restated, which is what the next year compares with. Pure: no network, no DB.

How a restated year is settled: revenue says which basis a filing is on. The
year is replayed as it stood after each filing (a *snapshot*), and the newest
coherent snapshot wins. Costs that were never restated to match go empty. If no
snapshot is coherent, the year stays as first reported, and is ``unmatched`` (its
Q4 is left empty) only when that Q4 is impossible: a lumpy one (MRNA 2020) can be
real.
"""
from __future__ import annotations

import copy
import statistics
from dataclasses import dataclass, field
from datetime import date

FORMS = {'10-K', '10-K/A', '10-Q', '10-Q/A'}
#: Revenue versions closer than this share are the same basis (rounding).
SAME = 0.005
#: Reported quarters and Q4 must add up to the year within this share.
ADDS_UP = 0.005
#: How far Q4's share of the year may sit from the company's usual one.
SHARE_TOLERANCE = 0.06
DEFAULT_SHARE = 0.25
#: Days a period end may differ and still be the same one.
NEAR = 10


@dataclass
class Year:
    """One fiscal year's revenue versions. ``quarters`` / ``q4`` / ``annual``
    hold ``(filed, accn, value)`` sorted by filing date."""
    start: date
    end: date
    annual: list = field(default_factory=list)
    quarters: dict = field(default_factory=dict)      # quarter end -> versions
    q4: list = field(default_factory=list)


@dataclass
class Snapshot:
    filed: str
    annual: float
    quarters: dict                                    # quarter end -> value


def _days(fact):
    return (date.fromisoformat(fact['end']) - date.fromisoformat(fact['start'])).days


def _duration_facts(tag_data):
    for facts in tag_data.get('units', {}).values():
        for f in facts:
            if f.get('start') and f.get('form') in FORMS and f.get('val') is not None:
                yield f


def _same(a, b, tolerance=SAME):
    return abs(a - b) <= tolerance * max(abs(a), abs(b), 1)


def fiscal_years(gaap, tags) -> list[tuple[date, date]]:
    """``(start, end)`` of each fiscal year a 10-K reports under any of ``tags``.
    Ends within ``NEAR`` days are one year (52/53-week restatements), from the
    earliest start (VTRS's shell company was formed in February 2019)."""
    spans = {(date.fromisoformat(f['start']), date.fromisoformat(f['end']))
             for t in tags for f in _duration_facts(gaap.get(t, {}))
             if f['form'].startswith('10-K') and 300 < _days(f) < 390}
    out = []
    for s, e in sorted(spans, key=lambda x: x[1]):
        if out and (e - out[-1][1]).days <= NEAR:
            out[-1] = (min(s, out[-1][0]), out[-1][1])
        else:
            out.append((s, e))
    return out


def _in_year(fact, start, end):
    s, e = date.fromisoformat(fact['start']), date.fromisoformat(fact['end'])
    return (s - start).days >= -NEAR and (e - end).days <= NEAR


def _kind(fact, end):
    """'annual', 'q4', 'quarter' or 'ytd' within the year ending ``end``."""
    at_end = abs((end - date.fromisoformat(fact['end'])).days) <= NEAR
    days = _days(fact)
    if days > 300:
        return 'annual' if at_end and fact['form'].startswith('10-K') else 'ytd'
    if days <= 125:
        return 'q4' if at_end else 'quarter'
    return 'ytd'


def partial_tags(gaap, tags, start, end) -> set:
    """Tags that report this year's quarters but never the year itself, when
    another of ``tags`` reports the year and at least three quarters."""
    seen = {}
    for t in tags:
        for f in _duration_facts(gaap.get(t, {})):
            if _in_year(f, start, end):
                annual, ends = seen.setdefault(t, [False, set()])
                kind = _kind(f, end)
                if kind == 'annual':
                    seen[t][0] = True
                elif kind == 'quarter':
                    ends.add(f['end'])
    whole = [t for t, (annual, ends) in seen.items() if annual and len(ends) >= 3]
    return {t for t, (annual, ends) in seen.items() if not annual and ends} if whole else set()


def read_year(gaap, tags, start, end) -> Year:
    """The revenue versions of one year: per filing, the first of ``tags`` used."""
    year, best = Year(start, end), {}
    for rank, t in enumerate(tags):
        for f in _duration_facts(gaap.get(t, {})):
            if not _in_year(f, start, end):
                continue
            kind = _kind(f, end)
            if kind == 'ytd':
                continue
            key = (kind, f['end'] if kind == 'quarter' else '', f.get('accn'))
            if key not in best or rank < best[key][0]:
                best[key] = (rank, f)
    for (kind, qend, accn), (_, f) in best.items():
        versions = (year.annual if kind == 'annual' else year.q4 if kind == 'q4'
                    else year.quarters.setdefault(qend, []))
        versions.append((f.get('filed', ''), accn, float(f['val'])))
    for versions in (year.annual, year.q4, *year.quarters.values()):
        versions.sort()
    return year


def _at(versions, filed):
    known = [v for f, _, v in versions if f <= filed]
    return known[-1] if known else None


def snapshots(year: Year) -> list[Snapshot]:
    """The year as it stood after each filing, from the first with all of it."""
    dates = sorted({f for vs in (year.annual, *year.quarters.values()) for f, _, _ in vs})
    out = []
    for d in dates:
        annual = _at(year.annual, d)
        quarters = {q: _at(vs, d) for q, vs in year.quarters.items()}
        if annual is None or None in quarters.values():
            continue
        s = Snapshot(d, annual, quarters)
        if out and out[-1].annual == annual and out[-1].quarters == quarters:
            continue
        out.append(s)
    return out


def restated(year: Year) -> bool:
    return any(not _same(v, vs[0][2]) for vs in (year.annual, *year.quarters.values())
               for _, _, v in vs)


def q4_share(s: Snapshot) -> float | None:
    return (s.annual - sum(s.quarters.values())) / s.annual if s.annual > 0 else None


def coherent(s: Snapshot, first: Snapshot, year: Year, usual: float) -> bool:
    """Do this snapshot's year and quarters describe the same thing?

    A Q4 some filing reports settles it. Otherwise all three quarters must have
    been restated or none, a restated year needs all three, and the Q4 left over
    must be about the share of the year it usually is.
    """
    total = sum(s.quarters.values())
    if any(_same(total + v, s.annual, ADDS_UP) for _, _, v in year.q4):
        return True
    changed = sum(not _same(s.quarters[q], first.quarters[q]) for q in s.quarters)
    if changed not in (0, 3) or (changed == 0 and not _same(s.annual, first.annual)):
        return False
    share = q4_share(s)
    return share is not None and abs(share - usual) <= SHARE_TOLERANCE


def _allowed(versions, value, filed):
    """``(on the basis, on another one)`` accession sets for one period."""
    on = {a for _, a, v in versions if _same(v, value)}
    return on, {a for _, a, _ in versions} - on


def _keep(fact, year, snap):
    """Is ``fact`` on the snapshot's basis? None when it isn't for us to say."""
    kind = _kind(fact, year.end)
    if kind == 'q4':
        return None
    if kind == 'annual':
        versions, value = year.annual, snap.annual
    elif fact['end'] in year.quarters:
        versions, value = year.quarters[fact['end']], snap.quarters[fact['end']]
    else:
        return None
    on, off = _allowed(versions, value, snap.filed)
    accn = fact.get('accn')
    return accn in on or (accn not in off and fact.get('filed', '') <= snap.filed)


def _figures(gaap, tags, year, snap) -> set:
    """``(tag, period end)`` pairs available on the snapshot's basis."""
    return {(t, f['end'], _kind(f, year.end)) for t in tags
            for f in _duration_facts(gaap.get(t, {}))
            if _in_year(f, year.start, year.end) and _keep(f, year, snap)}


def one_basis(company_facts: dict, tag_map: dict, revenue: str = 'revenue',
              keep_latest: tuple = ()) -> tuple[dict, dict]:
    """``(facts, report)`` with every fiscal year on one basis.

    ``tag_map`` maps each flow column to its tags, in priority order. Columns in
    ``keep_latest`` (net income, cash flow, EPS: a spin-off leaves the total
    alone) keep their other versions when the chosen basis has none; the rest go
    empty. ``report`` maps a year end to ``'restated'`` (settled), ``'unmatched'``
    or ``'tags'`` (only a tag was set aside).
    """
    gaap = company_facts.get('facts', {}).get('us-gaap', {})
    tags = tag_map[revenue]
    years = fiscal_years(gaap, tags)
    drop: dict = {}                      # tag -> [predicate on a fact]
    report: dict = {}
    settled = []
    for start, end in years:
        excluded = set()
        for column, column_tags in tag_map.items():
            out = partial_tags(gaap, column_tags, start, end)
            if column == revenue:
                excluded = out
            for t in out:
                drop.setdefault((column, t), []).append((start, end, None))
                if column == revenue:
                    report[end.isoformat()] = 'tags'
        year = read_year(gaap, [t for t in tags if t not in excluded], start, end)
        if len(year.quarters) == 3 and year.annual:
            settled.append(year)

    ordinary = [share for y in settled if not restated(y)
                for view in snapshots(y)[-1:]
                if (share := q4_share(view)) is not None]
    usual = statistics.median(ordinary) if len(ordinary) >= 3 else DEFAULT_SHARE
    all_tags = sorted({t for ts in tag_map.values() for t in ts})
    for year in settled:
        views = snapshots(year)
        if not views:
            continue
        if not restated(year):
            # A spin-off late in the year: the 10-K leaves the business out and
            # nobody restates the quarters. Only an impossible Q4 shows it.
            if (q4_share(views[-1]) or 0) < 0 < usual:
                report[year.end.isoformat()] = 'unmatched'
            continue
        good = [s for s in views if coherent(s, views[0], year, usual)]
        chosen = good[-1] if good else views[0]
        possible = bool(good) or (q4_share(chosen) or 0) > 0
        report[year.end.isoformat()] = 'restated' if possible else 'unmatched'
        for column, column_tags in tag_map.items():
            for t in column_tags:
                drop.setdefault((column, t), []).append((year.start, year.end, (year, chosen)))

    if not drop:
        return company_facts, report
    latest = {t for c in keep_latest for t in tag_map.get(c, ())}
    out = dict(company_facts, facts=dict(company_facts['facts'], **{'us-gaap': dict(gaap)}))
    for t in {t for _, t in drop}:
        if t not in gaap:
            continue
        rules = [r for (_, tag), rs in drop.items() if tag == t for r in rs]
        partial = [r for r in rules if r[2] is None]
        bases = {id(r[2][0]): r[2] for r in rules if r[2] is not None}.values()

        def ok(f, facts):
            if not f.get('start') or f.get('form') not in FORMS or f.get('val') is None:
                return True
            if any(_in_year(f, s, e) for s, e, _ in partial):
                return False
            for year, snap in bases:
                if _in_year(f, year.start, year.end) and _keep(f, year, snap) is False:
                    return t in latest and not any(
                        g.get('end') == f['end'] and g.get('start') == f['start']
                        and g.get('form') in FORMS and _keep(g, year, snap) for g in facts)
            return True
        tag_data = copy.copy(gaap[t])
        tag_data['units'] = {u: [f for f in facts if ok(f, facts)]
                             for u, facts in tag_data.get('units', {}).items()}
        out['facts']['us-gaap'][t] = tag_data
    return out, report


def unmatched_years(report: dict) -> list[date]:
    return [date.fromisoformat(end) for end, why in report.items() if why == 'unmatched']


def is_unmatched(period_end, years) -> bool:
    """Is the fiscal year ending ``period_end`` one of ``years``?"""
    end = date.fromisoformat(str(period_end)[:10])
    return any(abs((end - y).days) <= NEAR for y in years)
