"""Read missing quarters straight from 10-Q/10-K XBRL instances.

Board item "EDGAR filing fallback for lagging filers" (Cycle 7; design
``project/design/financials-coverage.md`` D6). EDGAR's companyfacts summary
lags some combined filers: on 2026-12-19 DUK, PLD and SO had nothing after
2026-03-31, and CEG nothing after 2026-06-30, though all four had filed Q3
10-Qs. Each filing folder holds the extracted XBRL instance
(``<ticker>-<yyyymmdd>_htm.xml``), so the missing facts can be read from there.

The facts come back **in companyfacts' own shape**
(``{'facts': {taxonomy: {concept: {'units': {unit: [fact, ...]}}}}}`` with
``start``/``end``/``val``/``form``/``filed``/``accn``), and are merged into the
companyfacts JSON before the normal pipeline runs. Labels, de-cumulation, Q4
derivation and the derived columns therefore behave exactly as for
companyfacts data, and a later companyfacts catch-up carries the same values
(the latest filing wins either way). Rows stay ``source = 'edgar'``.

Parsing rules (matching what companyfacts publishes):

- only the ``us-gaap`` and ``dei`` taxonomies;
- only contexts **without** a segment or scenario. Dimensioned facts
  (business segments, share classes, and in combined filings the
  subsidiary registrants on ``dei:LegalEntityAxis``) are left out, as
  companyfacts leaves them out;
- nil and non-numeric facts are skipped. Values in an extracted instance are
  already in units (``decimals`` only describes rounding);
- a fact reported twice for the same context and unit (inline filings often
  repeat a figure, rounded, in the text) keeps the most precise copy
  (highest ``decimals``, ``INF`` above all). KO's 2026-10-02 10-Q has
  1,100,000,000 (``decimals=-8``) and 1,080,000,000 for one item;
  companyfacts keeps the latter, and so do we;
- units become companyfacts keys: ``USD``, ``shares``, ``USD/shares``, ``pure``.

``parse_instance`` and ``merge_facts`` are pure; the network helpers take the
fetcher (for its User-Agent and 10 req/s throttle).
"""
from __future__ import annotations

import io
import logging
import xml.etree.ElementTree as ET
from typing import Iterable, Optional

logger = logging.getLogger(__name__)

PERIODIC_FORMS = ('10-Q', '10-K', '10-Q/A', '10-K/A')
#: A filed period this many days past companyfacts' newest one counts as missing.
LAG_DAYS = 20
_XBRLI = 'http://www.xbrl.org/2003/instance'
_TAXONOMIES = {'fasb.org/us-gaap': 'us-gaap', 'xbrl.sec.gov/dei': 'dei'}


def _local(tag: str) -> str:
    return tag.rsplit('}', 1)[-1]


def _ns(tag: str) -> str:
    return tag[1:].split('}', 1)[0] if tag.startswith('{') else ''


def _taxonomy(uri: str) -> Optional[str]:
    for key, name in _TAXONOMIES.items():
        if key in uri:
            return name
    return None


def _measure(text: str) -> str:
    """``iso4217:USD`` -> ``USD``, ``xbrli:shares`` -> ``shares``."""
    return (text or '').strip().split(':')[-1]


def parse_instance(xml_bytes: bytes, form: str, filed: str, accn: str) -> dict:
    """Facts from one XBRL instance, in companyfacts' ``{'facts': …}`` shape."""
    root = ET.parse(io.BytesIO(xml_bytes)).getroot()
    q = lambda name: f'{{{_XBRLI}}}{name}'  # noqa: E731

    contexts = {}
    for ctx in root.iter(q('context')):
        entity = ctx.find(q('entity'))
        if (entity is not None and entity.find(q('segment')) is not None) \
                or ctx.find(q('scenario')) is not None:
            continue                                   # dimensioned: left out
        period = ctx.find(q('period'))
        if period is None:
            continue
        instant = period.findtext(q('instant'))
        start, end = period.findtext(q('startDate')), period.findtext(q('endDate'))
        if instant:
            contexts[ctx.get('id')] = (None, instant.strip()[:10])
        elif start and end:
            contexts[ctx.get('id')] = (start.strip()[:10], end.strip()[:10])

    units = {}
    for unit in root.iter(q('unit')):
        divide = unit.find(q('divide'))
        if divide is not None:
            num = divide.find(f"{q('unitNumerator')}/{q('measure')}")
            den = divide.find(f"{q('unitDenominator')}/{q('measure')}")
            units[unit.get('id')] = (f'{_measure(num.text)}/{_measure(den.text)}'
                                     if num is not None and den is not None else None)
        else:
            m = unit.find(q('measure'))
            units[unit.get('id')] = _measure(m.text) if m is not None else None

    out = {'facts': {}}
    best = {}                       # (tax, concept, unit, context) -> (precision, fact)
    nil = '{http://www.w3.org/2001/XMLSchema-instance}nil'

    def precision(el):
        dec = (el.get('decimals') or '').strip()
        if dec.upper() == 'INF':
            return float('inf')
        try:
            return float(dec)
        except ValueError:
            return float('-inf')

    for el in root:
        tax = _taxonomy(_ns(el.tag))
        ctx_ref, unit_ref = el.get('contextRef'), el.get('unitRef')
        if tax is None or ctx_ref not in contexts or not unit_ref:
            continue
        if el.get(nil) in ('true', '1') or el.text is None:
            continue
        try:
            val = float(el.text.strip())
        except ValueError:
            continue
        unit = units.get(unit_ref)
        if not unit:
            continue
        start, end = contexts[ctx_ref]
        fact = {'end': end, 'val': int(val) if val.is_integer() else val,
                'form': form, 'filed': filed, 'accn': accn}
        if start:
            fact['start'] = start
        key = (tax, _local(el.tag), unit, start, end)
        p = precision(el)
        if key not in best or p > best[key][0]:
            best[key] = (p, fact)
    for (tax, concept, unit, _, _), (_, fact) in best.items():
        (out['facts'].setdefault(tax, {}).setdefault(concept, {'units': {}})
         ['units'].setdefault(unit, []).append(fact))
    return out


def merge_facts(company_facts: dict, extra: dict) -> dict:
    """Append ``extra``'s facts to ``company_facts`` in place (and return it).
    Duplicates are harmless: the pipeline keeps the latest-filed value per period."""
    facts = company_facts.setdefault('facts', {})
    for tax, concepts in extra.get('facts', {}).items():
        for concept, data in concepts.items():
            dest = facts.setdefault(tax, {}).setdefault(concept, {'units': {}})
            for unit, values in data['units'].items():
                dest.setdefault('units', {}).setdefault(unit, []).extend(values)
    return company_facts


def newest_period_end(company_facts: dict, forms: Iterable[str] = PERIODIC_FORMS) -> Optional[str]:
    """Newest ``end`` of any us-gaap fact from a periodic report, or None."""
    forms = set(forms)
    best = None
    for data in company_facts.get('facts', {}).get('us-gaap', {}).values():
        for values in data.get('units', {}).values():
            for v in values:
                if v.get('form') in forms and v.get('end') and (best is None or v['end'] > best):
                    best = v['end']
    return best


def missing_filings(submissions: dict, after: Optional[str], lag_days: int = LAG_DAYS) -> list[dict]:
    """Periodic filings whose report date is more than ``lag_days`` after
    ``after`` (companyfacts' newest period), oldest first."""
    from datetime import date, timedelta
    recent = submissions.get('filings', {}).get('recent', {})
    cutoff = (date.fromisoformat(after) + timedelta(days=lag_days)).isoformat() if after else ''
    reports, xbrl = recent.get('reportDate', []), recent.get('isXBRL', [])
    rows = []
    for i, form in enumerate(recent.get('form', [])):
        report = reports[i] if i < len(reports) else ''
        if form in PERIODIC_FORMS and report and report > cutoff:
            rows.append({'accn': recent['accessionNumber'][i], 'form': form,
                         'report_date': report, 'filed': recent['filingDate'][i],
                         'xbrl': bool(xbrl[i]) if i < len(xbrl) else True})
    return sorted(rows, key=lambda r: (r['report_date'], r['filed']))


def instance_name(index: dict) -> Optional[str]:
    """The extracted instance's file name in a filing folder's ``index.json``."""
    names = [item['name'] for item in index.get('directory', {}).get('item', [])]
    htm = [n for n in names if n.endswith('_htm.xml')]
    if htm:
        return htm[0]
    plain = [n for n in names if n.endswith('.xml') and not any(
        n.endswith(s) for s in ('_cal.xml', '_def.xml', '_lab.xml', '_pre.xml'))
        and n != 'FilingSummary.xml']
    return plain[0] if len(plain) == 1 else None


def fill_from_filings(fetcher, cik: int, cik_padded: str, company_facts: dict) -> list[dict]:
    """Merge facts from periodic filings newer than companyfacts' data into
    ``company_facts`` (in place). Returns the filings used (empty when
    companyfacts is current). Network: one submissions request, then an index
    and an instance per missing filing, all through the fetcher's throttle.
    Failures are logged and skipped; companyfacts data is never lost."""
    after = newest_period_end(company_facts)
    try:
        sub = fetcher._throttled_get(
            f'https://data.sec.gov/submissions/CIK{cik_padded}.json').json()
    except Exception as e:  # noqa: BLE001
        logger.warning(f'CIK {cik}: submissions lookup failed ({e}); companyfacts only')
        return []
    used = []
    for filing in missing_filings(sub, after):
        if not filing['xbrl']:
            continue
        folder = f"https://www.sec.gov/Archives/edgar/data/{cik}/{filing['accn'].replace('-', '')}"
        try:
            name = instance_name(fetcher._throttled_get(f'{folder}/index.json').json())
            if not name:
                logger.warning(f"{filing['accn']}: no XBRL instance in the filing folder")
                continue
            xml = fetcher._throttled_get(f'{folder}/{name}').content
            merge_facts(company_facts, parse_instance(xml, filing['form'], filing['filed'],
                                                      filing['accn']))
        except Exception as e:  # noqa: BLE001
            logger.warning(f"{filing['accn']}: couldn't read the filing ({e}); skipped")
            continue
        used.append({**filing, 'instance': name})
    if used:
        logger.info(f"CIK {cik}: companyfacts ends {after}; added "
                    f"{', '.join(f['form'] + ' ' + f['report_date'] for f in used)} from filings")
    return used
