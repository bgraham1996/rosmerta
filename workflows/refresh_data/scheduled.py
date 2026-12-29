"""Scheduled data refresh: one unattended run, logged, with a staleness check.

Run by launchd on weekdays after the US close (``ops/launchd/``), or by hand as
``rosmerta refresh run``. One run does, in order:

1. **Trades**: **one** Flex attempt (no Gateway needed). Never loop: repeated
   SendRequests caused the 2026-11-12 lockout. ``IBTradesFetcher`` already
   waits out IB's soft throttle for about 10 minutes internally; if it still
   fails, the next scheduled run tries again. It goes first because of when it
   starts: at 22:35 UK Flex answered every time, but on both nights it started
   after the price step (about 22:43) it refused (December 2026).
2. **Gateway pre-flight**: ``price_retrival.gateway.gateway_status``. If the
   Gateway isn't up and logged in (e.g. the weekly 2FA tap is overdue), the
   price step is **skipped**, not retried.
3. **Prices**: ``update_core.main`` for each watchlist (``DEFAULT_LISTS``),
   incremental from each ticker's last bar.
4. **Fundamentals** (weekly, no Gateway needed): when the newest successful
   EDGAR fetch in ``fetch_log`` is ``FUNDAMENTALS_EVERY_DAYS`` or more days
   old, one ``bulk_fetch_fundamentals`` pass over ``FUNDAMENTALS_LISTS``;
   otherwise the step reports "not due" and does nothing.
5. **Staleness**: the age of the newest data, judged against thresholds, so a
   missed run is visible in the log and in ``rosmerta refresh status``.

Every run appends one JSON line to ``RUN_LOG`` (default
``~/Library/Logs/rosmerta/refresh.jsonl``) and prints a readable summary
(launchd sends stdout to ``refresh.out.log`` next to it). The exit code is 0
when every step that ran succeeded (a Flex soft throttle is only a warning) and
nothing is stale, else 1.

The steps are injectable (``run(..., steps=...)``) so the orchestration is
unit-tested without IB, Flex or the DB.
"""
from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Optional

import numpy as np

from utils.logs import default_log_dir, quiet_loggers

#: Watchlists refreshed by default.
DEFAULT_LISTS = ('core', 'benchmarks', 'holdings', 'fx')
#: Bar sizes refreshed per list (default: hourly only). FX keeps daily bars too.
LIST_BAR_SIZES = {'fx': ('1 hour', '1 day')}
#: Run log (JSON lines). Override with the ROSMERTA_LOG_DIR environment variable.
LOG_DIR = default_log_dir()
RUN_LOG = LOG_DIR / 'refresh.jsonl'

#: Staleness thresholds. Prices: business days since a list's *oldest* last bar
#: (so one ticker stuck behind is caught). Fundamentals: calendar days since the
#: last successful EDGAR fetch; the weekly step keeps it under 7, so 14 means
#: a whole weekly pass was missed. Trades: calendar days since the last
#: successful trades step in the run log (the newest trade itself depends on bg
#: trading, so it is only reported, never judged).
PRICE_MAX_BUSINESS_DAYS = 2
FUNDAMENTALS_MAX_DAYS = 14
TRADES_REFRESH_MAX_DAYS = 4

#: Weekly fundamentals step. Watchlists with EDGAR filers (benchmarks are ETFs,
#: so they're left out). A pass runs when the newest successful fundamentals
#: fetch is this many calendar days old; inside a pass, tickers fetched in the
#: last FUNDAMENTALS_EVERY_DAYS - 1 days (e.g. by hand) are skipped. Foreign
#: filers (20-F / IFRS: ASML, NVO, TSM, ...) have no US-GAAP facts and come back
#: empty every pass; that's reported, not an error.
FUNDAMENTALS_LISTS = ('core', 'holdings')
FUNDAMENTALS_EVERY_DAYS = 7

#: ``warning``: worth seeing, but the run still counts as good (IB's soft Flex
#: throttle; the staleness check fails the run if it goes on for days).
OK, WARNING, SKIPPED, ERROR = 'ok', 'warning', 'skipped', 'error'


@dataclass
class StepResult:
    name: str
    status: str
    detail: str = ''
    counts: dict = field(default_factory=dict)
    seconds: float = 0.0


# ============================================================
# Staleness (pure evaluation + a read-only loader)
# ============================================================
def business_days_between(earlier: date, later: date) -> int:
    """Weekdays after ``earlier`` up to and including ``later`` (0 if same day)."""
    if earlier >= later:
        return 0
    day = timedelta(days=1)
    return int(np.busday_count(earlier + day, later + day))


def evaluate_staleness(facts: dict, today: date,
                       price_max_bdays: int = PRICE_MAX_BUSINESS_DAYS,
                       fundamentals_max_days: int = FUNDAMENTALS_MAX_DAYS,
                       trades_max_days: int = TRADES_REFRESH_MAX_DAYS) -> dict:
    """Judge freshness from ``facts`` (see ``load_staleness_facts``).

    Returns ``{'checks': [{name, value, age, limit, stale, note}], 'stale': bool}``.
    The prices age counts weekdays only, so a Monday run isn't stale because of the
    weekend. US holidays aren't known here, so the day after one can read one day
    old.
    """
    checks = []
    for lst, info in sorted(facts.get('prices', {}).items()):
        oldest, newest, n, behind = (info.get('oldest_last_bar'), info.get('newest_last_bar'),
                                     info.get('tickers', 0), info.get('tickers_behind', 0))
        if oldest is None:
            checks.append({'name': f'prices:{lst}', 'value': None, 'age': None,
                           'limit': price_max_bdays, 'stale': True, 'note': 'no bars stored'})
            continue
        age = business_days_between(oldest.date(), today)
        note = f'{n} tickers; newest {newest:%Y-%m-%d}'
        if behind:
            note += f'; {behind} behind the newest'
        checks.append({'name': f'prices:{lst}', 'value': f'{oldest:%Y-%m-%d}', 'age': age,
                       'limit': price_max_bdays, 'stale': age > price_max_bdays,
                       'note': note})
    f = facts.get('fundamentals_last_success')
    if f is not None:
        age = (today - f.date()).days
        checks.append({'name': 'fundamentals', 'value': f'{f:%Y-%m-%d}', 'age': age,
                       'limit': fundamentals_max_days, 'stale': age > fundamentals_max_days,
                       'note': 'last successful EDGAR fetch (weekly step)'})
    t = facts.get('trades_last_refresh')
    newest_trade = facts.get('newest_trade')
    trade_note = f'newest trade {newest_trade:%Y-%m-%d}' if newest_trade else 'no trades stored'
    if t is not None:
        age = (today - t.date()).days
        checks.append({'name': 'trades', 'value': f'{t:%Y-%m-%d}', 'age': age,
                       'limit': trades_max_days, 'stale': age > trades_max_days,
                       'note': f'last successful trades step; {trade_note}'})
    else:
        checks.append({'name': 'trades', 'value': None, 'age': None, 'limit': trades_max_days,
                       'stale': False, 'note': f'no scheduled trades run logged yet; {trade_note}'})
    return {'checks': checks, 'stale': any(c['stale'] for c in checks)}


_LAST_BARS_SQL = """
SELECT wm.list_name, COUNT(*), MIN(x.last_bar), MAX(x.last_bar),
       COUNT(*) FILTER (WHERE x.last_bar < (SELECT MAX(p2.timestamp) FROM price_bars p2
                                            JOIN watchlist_members w2 ON w2.stock_id = p2.stock_id
                                            WHERE w2.list_name = wm.list_name
                                              AND p2.bar_size = '1 hour')
                                      - INTERVAL '1 day')
FROM (SELECT stock_id, MAX(timestamp) AS last_bar
      FROM price_bars WHERE bar_size = '1 hour' GROUP BY stock_id) x
JOIN watchlist_members wm ON wm.stock_id = x.stock_id
JOIN stocks s ON s.stock_id = x.stock_id AND s.is_active
WHERE wm.list_name = ANY(%s)
GROUP BY wm.list_name
"""


def load_staleness_facts(conn, lists=DEFAULT_LISTS, run_log: Path = None) -> dict:
    """Read-only facts for ``evaluate_staleness`` from the DB and the run log."""
    facts = {'prices': {}}
    with conn.cursor() as cur:
        cur.execute(_LAST_BARS_SQL, (list(lists),))
        for lst, n, oldest, newest, behind in cur.fetchall():
            facts['prices'][lst] = {'tickers': n, 'oldest_last_bar': oldest,
                                    'newest_last_bar': newest, 'tickers_behind': behind}
        cur.execute("SELECT MAX(fetched_at) FROM fetch_log "
                    "WHERE data_type = 'fundamentals' AND status = 'success'")
        facts['fundamentals_last_success'] = cur.fetchone()[0]
        cur.execute("SELECT MAX(trade_datetime) FROM trade")
        facts['newest_trade'] = cur.fetchone()[0]
    for lst in lists:
        facts['prices'].setdefault(lst, {'tickers': 0, 'oldest_last_bar': None})
    facts['trades_last_refresh'] = last_step_success(run_log or RUN_LOG, 'trades')
    return facts


# ============================================================
# Run log
# ============================================================
def append_run(record: dict, path: Path = None) -> Path:
    path = Path(path or RUN_LOG)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a') as fh:
        fh.write(json.dumps(record, default=str) + '\n')
    return path


def read_runs(path: Path = None, limit: Optional[int] = None) -> list[dict]:
    """Runs from the log, oldest first; malformed lines are skipped."""
    path = Path(path or RUN_LOG)
    if not path.exists():
        return []
    runs = []
    for line in path.read_text().splitlines():
        try:
            runs.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return runs[-limit:] if limit else runs


def last_step_success(path: Path, step: str) -> Optional[datetime]:
    """When ``step`` last finished ``ok`` according to the run log."""
    for run in reversed(read_runs(path)):
        for s in run.get('steps', []):
            if s.get('name') == step and s.get('status') == OK:
                return datetime.fromisoformat(run['finished'])
    return None


# ============================================================
# Steps (real implementations; tests pass stand-ins)
# ============================================================
def step_gateway(host='127.0.0.1', port=4001) -> StepResult:
    from price_retrival.gateway import gateway_status, summary_line
    s = gateway_status(host, port)
    return StepResult('gateway', OK if s['ok'] else ERROR, summary_line(s),
                      {'account_type': s['account_type'], 'clock_skew_s': s['clock_skew_s']})


def step_prices(lists=DEFAULT_LISTS) -> StepResult:
    from workflows.refresh_data import update_core
    counts = {'tickers': 0, 'success': 0, 'empty': 0, 'error': 0, 'bars': 0}
    failed, rebased = [], []
    for lst in lists:
        for r in (r for size in LIST_BAR_SIZES.get(lst, ('1 hour',))
                  for r in update_core.main(stock_list=lst, bar_size=size)):
            counts['tickers'] += 1
            counts[r.status] = counts.get(r.status, 0) + 1
            counts['bars'] += r.records or 0
            if r.status == 'error':
                failed.append(f'{r.symbol}: {r.error}')
            if getattr(r, 'rebase', None):
                rebased.append(f'{r.symbol}: {r.rebase}')
    status = ERROR if counts['error'] else OK
    detail = f"{counts['bars']} bars across {counts['tickers']} tickers ({', '.join(lists)})"
    if rebased:
        detail += '; rescaled: ' + '; '.join(rebased)
    if failed:
        detail += '; errors: ' + '; '.join(failed[:5]) + (' …' if len(failed) > 5 else '')
    return StepResult('prices', status, detail, counts)


def step_trades() -> StepResult:
    """One Flex attempt. Never retried here."""
    from dotenv import load_dotenv
    load_dotenv()
    from db_config import get_db_config
    from price_retrival.trades_api import IBTradesFetcher
    token, query = os.getenv('IB_FLEX_TOKEN'), os.getenv('IB_FLEX_TRADES_QUERY_ID')
    if not token or not query:
        return StepResult('trades', ERROR, 'IB_FLEX_TOKEN / IB_FLEX_TRADES_QUERY_ID not set')
    with IBTradesFetcher(token=token, query_id=query, db_config=get_db_config()) as f:
        df, summary = f.get_trades(save_to_db=True)
        reason = getattr(f, 'last_error', None)
        throttled = getattr(f, 'throttled', False)
    if df is None and throttled:
        return StepResult('trades', WARNING, f'{reason}; the next scheduled run will try '
                          f'again (stale after {TRADES_REFRESH_MAX_DAYS} days)')
    if df is None:
        cause = reason or 'see log above'
        return StepResult('trades', ERROR, f'Flex download failed ({cause}); '
                          'the next scheduled run will try once more')
    if summary is None:
        return StepResult('trades', ERROR, f'{len(df)} rows downloaded but the DB save '
                          'failed and was rolled back')
    return StepResult('trades', OK, f"{summary['inserted']} new, "
                      f"{summary['skipped_duplicate']} already stored", dict(summary))


def fundamentals_due(last_success: Optional[datetime], today: date,
                     every_days: int = FUNDAMENTALS_EVERY_DAYS) -> bool:
    """Whether a weekly fundamentals pass is due (by calendar date, so a run
    a few minutes earlier in the evening than last week's still counts)."""
    return last_success is None or (today - last_success.date()).days >= every_days


def summarise_fundamentals(results) -> StepResult:
    """StepResult for a fundamentals pass from its ``FetchResult`` list.

    ``empty`` (no US-GAAP data, e.g. foreign filers) is reported, not an error.
    The step fails on any ``error`` result, or when tickers were attempted and
    none succeeded (EDGAR down or the user agent refused).
    """
    counts = {'due': True, 'tickers': len(results), 'success': 0, 'empty': 0,
              'skipped': 0, 'error': 0, 'periods': 0}
    empty, failed = [], []
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
        counts['periods'] += r.records or 0
        if r.status == 'empty':
            empty.append(r.symbol)
        elif r.status == 'error':
            failed.append(f'{r.symbol}: {r.error}')
    attempted = counts['tickers'] - counts['skipped']
    status = ERROR if failed or (attempted and not counts['success']) else OK
    detail = (f"{counts['success']} updated ({counts['periods']} periods), "
              f"{counts['skipped']} fetched recently, {counts['empty']} without EDGAR data")
    if empty:
        detail += ' (' + ', '.join(empty[:15]) + (' …' if len(empty) > 15 else '') + ')'
    if failed:
        detail += '; errors: ' + '; '.join(failed[:5]) + (' …' if len(failed) > 5 else '')
    return StepResult('fundamentals', status, detail, counts)


def step_fundamentals(lists=FUNDAMENTALS_LISTS, today: Optional[date] = None) -> StepResult:
    """Weekly EDGAR fundamentals pass (no Gateway needed); "not due" otherwise."""
    import psycopg2
    from dotenv import load_dotenv
    load_dotenv()
    from db_config import get_db_config
    from price_retrival.bulk_fetch import bulk_fetch_fundamentals, get_watchlist_tickers

    db_config = get_db_config()
    conn = psycopg2.connect(**db_config, connect_timeout=10)
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("SELECT MAX(fetched_at) FROM fetch_log "
                        "WHERE data_type = 'fundamentals' AND status = 'success'")
            last = cur.fetchone()[0]
        tickers, seen = [], set()
        for lst in lists:
            for t in get_watchlist_tickers(conn, lst) or []:
                if t['symbol'] not in seen:
                    seen.add(t['symbol'])
                    tickers.append(t)
    finally:
        conn.close()

    today = today or date.today()
    if not fundamentals_due(last, today):
        return StepResult('fundamentals', OK,
                          f'not due: last successful EDGAR fetch {last:%Y-%m-%d} '
                          f'(weekly, every {FUNDAMENTALS_EVERY_DAYS} days)', {'due': False})
    user_agent = os.getenv('email')
    if not user_agent:
        return StepResult('fundamentals', ERROR, "'email' not set in .env (SEC requires a "
                          'contact User-Agent)')
    results = bulk_fetch_fundamentals(tickers, db_config, user_agent=user_agent,
                                      max_age_days=FUNDAMENTALS_EVERY_DAYS - 1)
    return summarise_fundamentals(results)


def step_staleness(lists=DEFAULT_LISTS, today: Optional[date] = None) -> tuple[StepResult, dict]:
    import psycopg2
    from db_config import get_db_config
    conn = psycopg2.connect(**get_db_config(), connect_timeout=10)
    try:
        conn.set_session(readonly=True)
        facts = load_staleness_facts(conn, lists)
    finally:
        conn.close()
    report = evaluate_staleness(facts, today or date.today())
    stale = [c['name'] for c in report['checks'] if c['stale']]
    return (StepResult('staleness', ERROR if stale else OK,
                       'stale: ' + ', '.join(stale) if stale else 'all fresh'), report)


# ============================================================
# Orchestration
# ============================================================
def quiet_ib_logging(level: int = logging.WARNING) -> None:
    """Keep ib_insync's INFO chatter (with account details) out of the run logs.

    ``setup_logging`` already does this for the CLI; this covers ``run()``
    called directly (tests, other scripts). See ``utils.logs.QUIET_LOGGERS``.
    """
    quiet_loggers(level)


def credit_trades_refresh(report: dict, when: datetime) -> dict:
    """Mark the trades check fresh as of ``when`` (this run's trades step
    succeeded, but the run log is only written after the staleness check)."""
    checks = []
    for c in report['checks']:
        if c['name'] == 'trades':
            note = c['note'].split('; ', 1)[-1] if '; ' in c['note'] else c['note']
            c = {**c, 'value': f'{when:%Y-%m-%d}', 'age': 0, 'stale': False,
                 'note': f'trades step succeeded in this run; {note}'}
        checks.append(c)
    return {'checks': checks, 'stale': any(c['stale'] for c in checks)}
def _timed(fn: Callable, *args, **kwargs):
    t = time.monotonic()
    try:
        out = fn(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - a scheduled run logs and carries on
        name = getattr(fn, 'step_name', fn.__name__.replace('step_', ''))
        out = StepResult(name, ERROR, f'{type(exc).__name__}: {exc}')
    res, extra = (out if isinstance(out, tuple) else (out, None))
    res.seconds = round(time.monotonic() - t, 1)
    return res, extra


def run(lists=DEFAULT_LISTS, prices: bool = True, trades: bool = True,
        fundamentals: bool = True,
        steps: Optional[dict] = None, log_path: Optional[Path] = None,
        now: Optional[Callable[[], datetime]] = None) -> dict:
    """One scheduled refresh. Returns the run record (also appended to the log).

    ``steps`` overrides any of ``gateway``, ``prices``, ``trades``,
    ``fundamentals``, ``staleness`` (callables matching ``step_*``), for tests.
    """
    quiet_ib_logging()
    steps = {'gateway': step_gateway, 'prices': step_prices, 'trades': step_trades,
             'fundamentals': step_fundamentals, 'staleness': step_staleness,
             **(steps or {})}
    now = now or (lambda: datetime.now(timezone.utc))
    record = {'started': now().isoformat(), 'lists': list(lists), 'steps': []}

    if trades:                       # first: Flex refuses later in the evening
        res, _ = _timed(steps['trades'])
        record['steps'].append(vars(res))
    if prices:
        gw, _ = _timed(steps['gateway'])
        record['steps'].append(vars(gw))
        if gw.status == OK:
            res, _ = _timed(steps['prices'], lists)
        else:
            res = StepResult('prices', SKIPPED, f'Gateway not ready: {gw.detail}')
        record['steps'].append(vars(res))
    if fundamentals:
        res, _ = _timed(steps['fundamentals'])
        record['steps'].append(vars(res))
    res, report = _timed(steps['staleness'], lists)
    finished = now()
    trades_step = next((s for s in record['steps'] if s['name'] == 'trades'), None)
    if report and trades_step and trades_step['status'] == OK:
        # The run log doesn't hold this run yet, so credit its trades step here.
        report = credit_trades_refresh(report, finished)
        stale = [c['name'] for c in report['checks'] if c['stale']]
        res.status = ERROR if stale else OK
        res.detail = 'stale: ' + ', '.join(stale) if stale else 'all fresh'
    record['steps'].append(vars(res))
    record['staleness'] = report
    record['finished'] = finished.isoformat()
    record['ok'] = all(s['status'] in (OK, WARNING) for s in record['steps'])
    record['exit_code'] = 0 if record['ok'] else 1
    append_run(record, log_path)
    return record


def format_run(record: dict) -> str:
    """Readable multi-line summary of a run record."""
    lines = [f"Refresh {record['started'][:19]} → {record['finished'][11:19]} UTC "
             f"({', '.join(record['lists'])}): {'OK' if record['ok'] else 'PROBLEMS'}"]
    for s in record['steps']:
        mark = {OK: '✓', WARNING: '!', SKIPPED: '–', ERROR: '✗'}.get(s['status'], '?')
        lines.append(f"  {mark} {s['name']:<10} {s['detail']} ({s['seconds']}s)")
    for c in (record.get('staleness') or {}).get('checks', []):
        flag = 'STALE' if c['stale'] else 'fresh'
        age = '—' if c['age'] is None else c['age']
        lines.append(f"    {flag:<5} {c['name']:<16} {c['value'] or '—'} (age {age}, "
                     f"limit {c['limit']}) {c['note']}")
    return '\n'.join(lines)
