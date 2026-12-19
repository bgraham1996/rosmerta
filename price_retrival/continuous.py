"""
Futures continuous series — volume roll + ratio back-adjustment
===============================================================
Splices a root's overlapping contracts into one gap-free series (board item
"Futures contract aggregation and continuous series").

Two sub-problems, both solved here:

  * **Roll schedule (when to switch):** *volume roll* — switch from the front
    contract to the next on the first day the next contract's daily volume
    exceeds the front's (falling back to the front's expiry if that never
    happens in the data we have). We already store per-bar TRADES volume, so no
    extra data is needed.
  * **Price adjustment (how to splice):** *ratio / proportional back-adjustment*
    — the newest (active/front) contract is the unadjusted anchor; each earlier
    contract's OHLC is scaled by the cumulative price ratio at the roll points,
    so **percentage returns are continuous** across every join. Volume is left
    unadjusted (it's the active contract's real volume).

The pure builder (``build_continuous``) works on in-memory candle lists and is
unit-tested without a DB/IB. ``build_and_store_continuous`` is the thin DB driver
that reads raw contracts, builds the series, and persists it as a ``CONTFUT``
child row. **Raw per-contract candles stay the source of truth**; the continuous
series is a derived, rebuildable artefact.
"""

from datetime import datetime, timezone

from price_retrival import ohlcv_store


def _daily_volume(candles):
    """Map each bar's CME trading day → that day's total volume.

    The day rolls at 17:00 Chicago (``utils.bars.SESSION_RULES['FUT']``), so a
    Sunday-evening or after-17:00 bar counts towards the next session, not the
    UTC calendar day it falls in (design cross-currency.md D7).
    """
    from utils.bars import session_date
    agg = {}
    for ts, _o, _h, _l, _c, v in candles:
        d = session_date(ts, 'FUT')
        agg[d] = agg.get(d, 0) + v
    return agg


def _find_roll(front, nxt):
    """``(roll_ts, method)``: when the active contract switches from ``front`` to ``nxt``.

    ``volume``: the first bar of ``nxt`` in the first CME trading day where
    ``nxt``'s volume exceeds ``front``'s. Fallbacks: ``expiry`` (the first ``nxt``
    bar on/after ``front``'s expiry), then ``first_bar`` (``nxt``'s first bar).
    """
    from utils.bars import session_date
    fv, nv = _daily_volume(front['candles']), _daily_volume(nxt['candles'])
    for d in sorted(set(fv) & set(nv)):
        if nv[d] > fv[d]:
            for ts, *_ in nxt['candles']:
                if session_date(ts, 'FUT') >= d:
                    return ts, 'volume'
    expiry = front.get('expiry')
    if expiry is not None:
        for ts, *_ in nxt['candles']:
            if ts.date() >= expiry:
                return ts, 'expiry'
    return nxt['candles'][0][0], 'first_bar'


def _find_roll_ts(front, nxt):
    """The roll timestamp alone (see ``_find_roll``)."""
    return _find_roll(front, nxt)[0]


def _roll_ratio(front, nxt, roll_ts):
    """Proportional adjustment ratio at a roll = ``nxt_close / front_close`` at the
    last timestamp present in **both** contracts before ``roll_ts`` (1.0 if none)."""
    fc = {ts: c for ts, _o, _h, _l, c, _v in front['candles'] if ts < roll_ts}
    nc = {ts: c for ts, _o, _h, _l, c, _v in nxt['candles'] if ts < roll_ts}
    common = sorted(set(fc) & set(nc))
    if common and fc[common[-1]]:
        return nc[common[-1]] / fc[common[-1]]
    return 1.0


def front_rolls(contracts, fixed=None):
    """The front-month (``.c1``) roll schedule over expiry-ordered ``contracts``.

    ``fixed`` maps ``(from_symbol, to_symbol)`` to a stored roll
    (``{'roll_ts', 'ratio', 'method'}``), which is reused as is; any other pair
    is computed (``_find_roll`` / ``_roll_ratio``). Returns
    ``[{'from', 'to', 'roll_ts', 'ratio', 'method'}, ...]``.
    """
    fixed = fixed or {}
    rolls = []
    for front, nxt in zip(contracts, contracts[1:]):
        stored = fixed.get((front['symbol'], nxt['symbol']))
        if stored is not None:
            rolls.append({'from': front['symbol'], 'to': nxt['symbol'],
                          'roll_ts': stored['roll_ts'], 'ratio': float(stored['ratio']),
                          'method': stored.get('method', 'stored')})
            continue
        roll_ts, method = _find_roll(front, nxt)
        rolls.append({'from': front['symbol'], 'to': nxt['symbol'], 'roll_ts': roll_ts,
                      'ratio': _roll_ratio(front, nxt, roll_ts), 'method': method})
    return rolls


def _assemble(chain, transitions):
    """Splice ``chain`` = ``[(contract, lo, hi), ...]`` with back-adjustment.

    ``transitions[m]`` is the join from ``chain[m]`` to ``chain[m + 1]`` (its
    ``ratio``). The last element is the unadjusted anchor."""
    n = len(chain)
    factors = [1.0] * n
    for m in range(n - 2, -1, -1):
        factors[m] = factors[m + 1] * transitions[m]['ratio']
    out = {}
    for (c, lo, hi), f in zip(chain, factors):
        for ts, o, h, l, cl, v in c['candles']:
            if lo is not None and ts < lo:
                continue
            if hi is not None and ts >= hi:
                continue
            out[ts] = (ts, o * f, h * f, l * f, cl * f, v)
    return [out[ts] for ts in sorted(out)], {c['symbol']: f for (c, _, _), f in zip(chain, factors)}


def build_continuous(contracts, depth=1, fixed_rolls=None, extra=None, fixed_series=None):
    """Build a continuous series from a root's contracts (pure).

    ``contracts``: dicts ``{symbol, expiry (date), candles}`` where ``candles`` is
    ``[(ts, o, h, l, c, v), ...]`` (ts tz-aware, ascending); processed in expiry
    order, up to and including the current front month.

    ``depth=1`` is the front-month series (``.c1``): contract *i* is active from
    the roll into it until the roll out of it, and the newest is the unadjusted
    anchor. ``depth=2`` (``.c2``) follows the *same* roll dates one contract
    further out: while contract *i* is the front, the series is contract *i+1*.
    ``extra`` holds the contracts after the front, needed for the deeper series'
    last stretch. ``fixed_rolls`` are stored front rolls to reuse
    (``front_rolls``); ``fixed_series`` stored ratios of the deeper series'
    own joins, keyed ``(from, to)``.

    Returns ``{'candles', 'rolls', 'front_rolls', 'factors', 'coverage'}``.
    ``rolls`` are the series' own joins (``{'from', 'to', 'roll_ts', 'ratio',
    'method'}``; ``follows_c1`` for depth ≥ 2, or ``no_overlap`` when the two
    contracts share no bar before the join, so the ratio falls back to 1.0 and
    the series jumps there). ``coverage`` (depth ≥ 2) gives, per window, the
    share of the front contract's bars the deeper contract also has: deferred
    months are often fetched only weeks before they become the front. An empty
    input → an empty series; a single contract at depth 1 → its candles unchanged.
    """
    if depth < 1:
        raise ValueError('depth must be 1 (front month) or more')
    contracts = sorted((c for c in contracts if c['candles']), key=lambda c: c['expiry'])
    extra = sorted((c for c in (extra or []) if c['candles']), key=lambda c: c['expiry'])
    empty = {'candles': [], 'rolls': [], 'front_rolls': [], 'factors': {}, 'coverage': []}
    if not contracts:
        return empty
    fr = front_rolls(contracts, fixed_rolls)
    n = len(contracts)
    allc = contracts + extra
    chain = []
    for i in range(n):
        j = i + depth - 1
        if j >= len(allc):
            break
        lo = fr[i - 1]['roll_ts'] if i > 0 else None
        hi = fr[i]['roll_ts'] if i < n - 1 else None
        chain.append((allc[j], lo, hi))
    if not chain:
        return {**empty, 'front_rolls': fr}
    coverage = []
    if depth == 1:
        transitions = fr
    else:
        fixed_series = fixed_series or {}
        transitions = []
        for (a, _, hi), (b, _, _) in zip(chain, chain[1:]):
            stored = fixed_series.get((a['symbol'], b['symbol']))
            if stored is not None:
                ratio, method = float(stored['ratio']), stored.get('method', 'follows_c1')
            else:
                before = {ts for ts, *_ in a['candles'] if ts < hi}
                shared = any(ts in before for ts, *_ in b['candles'] if ts < hi)
                ratio = _roll_ratio(a, b, hi)
                method = 'follows_c1' if shared else 'no_overlap'
            transitions.append({'from': a['symbol'], 'to': b['symbol'], 'roll_ts': hi,
                                'ratio': ratio, 'method': method})
        for i, (c, lo, hi) in enumerate(chain):
            front_ts = [ts for ts, *_ in contracts[i]['candles']
                        if (lo is None or ts >= lo) and (hi is None or ts < hi)]
            have = {ts for ts, *_ in c['candles']}
            share = (sum(ts in have for ts in front_ts) / len(front_ts)) if front_ts else 0.0
            coverage.append({'symbol': c['symbol'], 'front': contracts[i]['symbol'],
                             'lo': lo, 'hi': hi, 'coverage': share})
    candles, factors = _assemble(chain, transitions)
    return {'candles': candles, 'rolls': transitions, 'front_rolls': fr, 'factors': factors,
            'coverage': coverage}


_ROLLS_SQL = """
SELECT f.symbol, t.symbol, r.roll_ts, r.ratio, r.method
FROM futures_roll r
JOIN stocks s ON s.stock_id = r.series_stock_id
JOIN stocks f ON f.stock_id = r.from_stock_id
JOIN stocks t ON t.stock_id = r.to_stock_id
WHERE s.symbol = %s AND r.bar_size = %s
ORDER BY r.seq
"""


def load_rolls(conn, series_symbol, bar_size=ohlcv_store._HOURLY):
    """Stored rolls of a continuous series: ``{(from, to): {roll_ts, ratio, method}}``
    in roll order (empty if none stored)."""
    with conn.cursor() as cur:
        cur.execute(_ROLLS_SQL, (series_symbol, bar_size))
        rows = cur.fetchall()
    return {(f, t): {'roll_ts': ts, 'ratio': float(ratio), 'method': method}
            for f, t, ts, ratio, method in rows}


def save_rolls(conn, series_id, bar_size, rolls, ids):
    """Replace a series' stored rolls at ``bar_size`` with ``rolls`` (one
    transaction with the caller's commit). ``ids`` maps symbol → stock_id."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM futures_roll WHERE series_stock_id = %s AND bar_size = %s",
                    (series_id, bar_size))
        for seq, r in enumerate(rolls):
            cur.execute(
                """INSERT INTO futures_roll (series_stock_id, bar_size, seq, from_stock_id,
                                             to_stock_id, roll_ts, ratio, method)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                (series_id, bar_size, seq, ids[r['from']], ids[r['to']], r['roll_ts'],
                 float(r['ratio']), r['method']))


#: A deeper series (depth ≥ 2) is only stored when its contract has bars for at
#: least this share of every window's front-contract bars.
MIN_DEEP_COVERAGE = 0.8


def build_and_store_continuous(conn, root, series_symbol=None, as_of=None,
                               bar_size=ohlcv_store._HOURLY, depth=1, recompute_rolls=False,
                               min_coverage=MIN_DEEP_COVERAGE):
    """Read a root's raw contracts, build a continuous series, persist its bars
    as a ``CONTFUT`` child row and its roll schedule in ``futures_roll``.

    ``depth=1`` builds ``<root>.c1`` (the front month), ``depth=2`` builds
    ``<root>.c2`` (one contract further out, rolling on ``.c1``'s dates).
    Contracts with candles up to the current front month
    (``futures.get_front_contract``) are used, plus the next ``depth − 1``
    after it for a deeper series. ``bar_size`` selects the timeframe to splice
    (raw contracts are read and the result stored at that size).

    **Rolls are stored and reused:** the front rolls already in ``futures_roll``
    (for ``<root>.c1`` at this bar size) are kept, so history doesn't move when
    old contracts get new bars; only rolls not yet stored are computed. Pass
    ``recompute_rolls=True`` to rebuild every roll from the bars.

    **A deeper series is only stored when it's complete enough:** if any window's
    ``coverage`` is under ``min_coverage`` (the deferred contract wasn't fetched
    far enough back), nothing is written and the result has ``stored=False``
    with the coverage per window, so gaps and unadjusted joins never reach the DB.

    Returns ``{symbol, stock_id, bars, rolls, factors, bar_size, contracts,
    depth, reused, coverage, stored}`` (``reused`` = rolls taken from storage) or
    ``None`` if there is nothing to build.
    """
    from price_retrival import futures

    front = futures.get_front_contract(conn, root, as_of=as_of)
    if front is None:
        return None
    front_expiry = futures._as_date(front[2])

    contracts, after = [], []
    for sid, sym, expiry, _mult, _conid in futures.get_child_contracts(conn, root):
        ed = futures._as_date(expiry)
        if ed is None:
            continue
        rows = ohlcv_store.read_bars(conn, sid, bar_size=bar_size)
        if not rows:
            continue
        candles = [(r[1], float(r[2]), float(r[3]), float(r[4]), float(r[5]), int(r[6]))
                   for r in rows]
        c = {'symbol': sym, 'stock_id': sid, 'expiry': ed, 'candles': candles}
        (contracts if front_expiry is None or ed <= front_expiry else after).append(c)

    if not contracts:
        return None

    c1_symbol = f"{root}.c1"
    symbol = series_symbol or f"{root}.c{depth}"
    fixed_front = {} if recompute_rolls else load_rolls(conn, c1_symbol, bar_size)
    fixed_series = ({} if recompute_rolls or depth == 1
                    else load_rolls(conn, symbol, bar_size))
    result = build_continuous(contracts, depth=depth, fixed_rolls=fixed_front,
                              extra=after[:depth - 1], fixed_series=fixed_series)
    if not result['candles']:
        return None
    reused = sum(1 for r in result['front_rolls']
                 if (r['from'], r['to']) in fixed_front)
    thin = [w for w in result['coverage'] if w['coverage'] < min_coverage]
    if depth > 1 and thin:
        return {'symbol': symbol, 'stock_id': None, 'bars': 0, 'depth': depth,
                'rolls': result['rolls'], 'factors': result['factors'], 'reused': reused,
                'bar_size': bar_size, 'contracts': list(result['factors']),
                'coverage': result['coverage'], 'stored': False,
                'reason': (f"{len(thin)} of {len(result['coverage'])} windows have under "
                           f"{min_coverage:.0%} of the front's bars in the deeper contract; "
                           "fetch the deferred contracts further back first")}
    cont_id = futures.register_continuous(conn, root, symbol)
    n = ohlcv_store.upsert_bars(conn, cont_id, result['candles'], bar_size=bar_size)
    ids = {c['symbol']: c['stock_id'] for c in contracts + after}
    save_rolls(conn, cont_id, bar_size, result['rolls'], ids)
    if depth > 1 and not fixed_front:
        # keep .c1's schedule in step when a deeper series computed it first
        c1_id = futures.register_continuous(conn, root, c1_symbol)
        save_rolls(conn, c1_id, bar_size, result['front_rolls'], ids)
    conn.commit()
    return {'symbol': symbol, 'stock_id': cont_id, 'bars': n, 'depth': depth,
            'rolls': result['rolls'], 'factors': result['factors'], 'reused': reused,
            'bar_size': bar_size, 'contracts': list(result['factors']),
            'coverage': result['coverage'], 'stored': True}
