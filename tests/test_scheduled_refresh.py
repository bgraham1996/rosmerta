"""Scheduled data refresh orchestration (``workflows.refresh_data.scheduled``).

No IB, Flex or DB: every step is a stand-in, and the run log goes to tmp_path.
"""
from datetime import date, datetime, timezone

import pytest

from workflows.refresh_data import scheduled as sr


def _ts(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


# ------------------------------------------------------------- staleness
def test_business_days_between_skips_weekends():
    fri, mon, tue = date(2026, 12, 4), date(2026, 12, 7), date(2026, 12, 8)
    assert sr.business_days_between(fri, mon) == 1
    assert sr.business_days_between(fri, tue) == 2
    assert sr.business_days_between(mon, mon) == 0
    assert sr.business_days_between(tue, mon) == 0


def _facts(**over):
    f = {'prices': {'core': {'tickers': 97, 'oldest_last_bar': _ts('2026-12-10 21:00'),
                             'newest_last_bar': _ts('2026-12-10 21:00'), 'tickers_behind': 0}},
         'fundamentals_last_success': _ts('2026-12-08 22:46'),   # weekly step: < 14 days
         'newest_trade': _ts('2026-11-04 20:25'),
         'trades_last_refresh': _ts('2026-12-10 22:40')}
    f.update(over)
    return f


def test_fresh_data():
    r = sr.evaluate_staleness(_facts(), date(2026, 12, 11))
    assert not r['stale']
    names = {c['name']: c for c in r['checks']}
    assert names['prices:core']['age'] == 1 and 'newest trade 2026-11-04' in names['trades']['note']


def test_prices_stale_after_two_missed_weekdays_but_not_over_a_weekend():
    f = _facts()
    f['prices']['core']['oldest_last_bar'] = _ts('2026-12-04 21:00')       # Friday
    assert not sr.evaluate_staleness(f, date(2026, 12, 7))['stale']        # Monday
    assert sr.evaluate_staleness(f, date(2026, 12, 9))['stale']            # Wednesday


def test_one_ticker_behind_counts_and_missing_list_is_stale():
    f = _facts()
    f['prices']['core'].update(oldest_last_bar=_ts('2026-11-12 17:00'), tickers_behind=1)
    f['prices']['benchmarks'] = {'tickers': 0, 'oldest_last_bar': None}
    r = sr.evaluate_staleness(f, date(2026, 12, 11))
    by = {c['name']: c for c in r['checks']}
    assert by['prices:core']['stale'] and '1 behind' in by['prices:core']['note']
    assert by['prices:benchmarks']['stale'] and by['prices:benchmarks']['note'] == 'no bars stored'


def test_trades_and_fundamentals_thresholds():
    r = sr.evaluate_staleness(_facts(trades_last_refresh=_ts('2026-12-01 22:40'),
                                     fundamentals_last_success=_ts('2026-10-01 00:00')),
                              date(2026, 12, 11))
    by = {c['name']: c for c in r['checks']}
    assert by['trades']['stale'] and by['fundamentals']['stale']
    never = sr.evaluate_staleness(_facts(trades_last_refresh=None), date(2026, 12, 11))
    assert not {c['name']: c for c in never['checks']}['trades']['stale']


class _Cur:
    def __init__(self):
        self.q = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.q.append(sql)

    def fetchall(self):
        return [('core', 97, _ts('2026-11-12 17:00'), _ts('2026-11-12 17:00'), 0)]

    def fetchone(self):
        return (_ts('2026-11-17 22:46'),) if 'fetch_log' in self.q[-1] else (_ts('2026-11-04'),)


class _Conn:
    def cursor(self):
        return _Cur()


def test_load_staleness_facts(tmp_path):
    f = sr.load_staleness_facts(_Conn(), ('core', 'benchmarks'), run_log=tmp_path / 'none.jsonl')
    assert f['prices']['core']['tickers'] == 97
    assert f['prices']['benchmarks']['oldest_last_bar'] is None
    assert f['fundamentals_last_success'].day == 17 and f['newest_trade'].day == 4
    assert f['trades_last_refresh'] is None


# ---------------------------------------------------------- orchestration
def _steps(gateway_ok=True, prices_raises=False, calls=None):
    calls = calls if calls is not None else []

    def gateway():
        calls.append('gateway')
        return sr.StepResult('gateway', sr.OK if gateway_ok else sr.ERROR,
                             'OK' if gateway_ok else 'DOWN: waiting for 2FA')

    def prices(lists):
        calls.append(('prices', tuple(lists)))
        if prices_raises:
            raise RuntimeError('IB pacing violation')
        return sr.StepResult('prices', sr.OK, '10 bars', {'bars': 10})

    def trades():
        calls.append('trades')
        return sr.StepResult('trades', sr.OK, '0 new')

    def fundamentals():
        calls.append('fundamentals')
        return sr.StepResult('fundamentals', sr.OK, 'not due', {'due': False})

    def staleness(lists):
        calls.append('staleness')
        return sr.StepResult('staleness', sr.OK, 'all fresh'), {'checks': [], 'stale': False}

    return {'gateway': gateway, 'prices': prices, 'trades': trades,
            'fundamentals': fundamentals, 'staleness': staleness}


def test_run_all_ok_logs_one_line(tmp_path):
    calls, log = [], tmp_path / 'refresh.jsonl'
    rec = sr.run(lists=('core',), steps=_steps(calls=calls), log_path=log)
    assert rec['ok'] and rec['exit_code'] == 0
    assert calls == ['trades', 'gateway', ('prices', ('core',)), 'fundamentals', 'staleness']
    assert [s['name'] for s in sr.read_runs(log)[0]['steps']] == \
        ['trades', 'gateway', 'prices', 'fundamentals', 'staleness']
    assert 'OK' in sr.format_run(rec).splitlines()[0]


def test_gateway_down_skips_prices_but_trades_still_run_once(tmp_path):
    calls = []
    rec = sr.run(steps=_steps(gateway_ok=False, calls=calls), log_path=tmp_path / 'r.jsonl')
    by = {s['name']: s for s in rec['steps']}
    assert by['prices']['status'] == sr.SKIPPED and '2FA' in by['prices']['detail']
    assert calls.count('trades') == 1 and not any(isinstance(c, tuple) for c in calls)
    assert rec['exit_code'] == 1


def test_a_failing_step_is_recorded_and_the_run_carries_on(tmp_path):
    rec = sr.run(steps=_steps(prices_raises=True), log_path=tmp_path / 'r.jsonl')
    by = {s['name']: s for s in rec['steps']}
    assert by['prices']['status'] == sr.ERROR and 'IB pacing violation' in by['prices']['detail']
    assert by['trades']['status'] == sr.OK and by['staleness']['status'] == sr.OK
    assert rec['exit_code'] == 1


def test_this_runs_trades_success_counts_as_fresh(tmp_path):
    steps = _steps()
    stale_trades = {'checks': [{'name': 'trades', 'value': None, 'age': None, 'limit': 4,
                                'stale': True, 'note': 'old; newest trade 2026-11-04'}],
                    'stale': True}
    steps['staleness'] = lambda lists: (sr.StepResult('staleness', sr.ERROR, 'stale: trades'),
                                        stale_trades)
    rec = sr.run(steps=steps, log_path=tmp_path / 'r.jsonl',
                 now=lambda: _ts('2026-12-11 13:34'))
    check = rec['staleness']['checks'][0]
    assert not check['stale'] and check['value'] == '2026-12-11' and check['age'] == 0
    assert 'newest trade 2026-11-04' in check['note']
    assert rec['steps'][-1]['status'] == sr.OK and rec['exit_code'] == 0


def test_run_quiets_ib_insync_info_logging(tmp_path, caplog):
    import logging
    logging.getLogger('ib_insync').setLevel(logging.INFO)
    sr.run(steps=_steps(), log_path=tmp_path / 'r.jsonl')
    assert logging.getLogger('ib_insync').level == logging.WARNING
    with caplog.at_level(logging.INFO):
        logging.getLogger('ib_insync.wrapper').info('updatePortfolio: account=U123')
        logging.getLogger('ib_insync.wrapper').error('Error 200: No security definition')
        logging.getLogger('price_retrival.ib_api').info('Saved 14 1 hour bars')
    text = caplog.text
    assert 'U123' not in text and 'Error 200' in text and 'Saved 14' in text


def test_a_trades_failure_does_not_stop_prices(tmp_path):
    calls = []
    steps = _steps(calls=calls)
    steps['trades'] = lambda: sr.StepResult('trades', sr.ERROR, 'Flex throttled')
    rec = sr.run(steps=steps, log_path=tmp_path / 'r.jsonl')
    by = {s['name']: s['status'] for s in rec['steps']}
    assert by['trades'] == sr.ERROR and by['prices'] == sr.OK
    assert 'gateway' in calls and rec['exit_code'] == 1


@pytest.mark.parametrize('throttled,status', [(True, sr.WARNING), (False, sr.ERROR)])
def test_step_trades_warns_only_for_the_soft_throttle(monkeypatch, throttled, status):
    class Fetcher:
        last_error = 'Flex said no'

        def __init__(self, **kw):
            self.throttled = throttled

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def get_trades(self, save_to_db):
            return None, None

    monkeypatch.setenv('IB_FLEX_TOKEN', 't')
    monkeypatch.setenv('IB_FLEX_TRADES_QUERY_ID', 'q')
    monkeypatch.setattr('price_retrival.trades_api.IBTradesFetcher', Fetcher)
    res = sr.step_trades()
    assert res.status == status and 'Flex said no' in res.detail


def test_a_trades_warning_passes_the_run_but_is_not_a_success(tmp_path):
    log, steps = tmp_path / 'r.jsonl', _steps()
    steps['trades'] = lambda: sr.StepResult('trades', sr.WARNING, 'throttled')
    rec = sr.run(steps=steps, log_path=log)
    assert rec['ok'] and rec['exit_code'] == 0
    assert '! trades' in sr.format_run(rec)
    # So the staleness check still counts the days since a real success.
    assert sr.last_step_success(log, 'trades') is None


def test_flags_skip_steps(tmp_path):
    calls = []
    sr.run(prices=False, trades=False, fundamentals=False, steps=_steps(calls=calls),
           log_path=tmp_path / 'r.jsonl')
    assert calls == ['staleness']


def test_run_log_round_trip_and_last_trades_success(tmp_path):
    log = tmp_path / 'r.jsonl'
    clock = iter([_ts('2026-12-08 22:35'), _ts('2026-12-08 22:45'),
                  _ts('2026-12-09 22:35'), _ts('2026-12-09 22:45')])
    sr.run(steps=_steps(), log_path=log, now=lambda: next(clock))
    bad = _steps()
    bad['trades'] = lambda: sr.StepResult('trades', sr.ERROR, 'Flex throttled')
    sr.run(steps=bad, log_path=log, now=lambda: next(clock))
    log.write_text(log.read_text() + 'not json\n')
    assert len(sr.read_runs(log)) == 2 and len(sr.read_runs(log, limit=1)) == 1
    assert sr.last_step_success(log, 'trades') == _ts('2026-12-08 22:45')
    assert sr.last_step_success(tmp_path / 'missing.jsonl', 'trades') is None


# ---------------------------------------------------------- weekly fundamentals
def test_fundamentals_due_weekly_by_calendar_date():
    last = _ts('2026-12-08 22:36')                       # last Tuesday's pass
    assert not sr.fundamentals_due(last, date(2026, 12, 14))
    # A week later counts even if tonight's run starts a few minutes earlier.
    assert sr.fundamentals_due(last, date(2026, 12, 15))
    assert sr.fundamentals_due(None, date(2026, 12, 15))


def _fr(symbol, status, records=0, error=None):
    from price_retrival.bulk_fetch import FetchResult
    return FetchResult(symbol=symbol, status=status, records=records, error=error)


def test_fundamentals_pass_with_foreign_filers_empty_is_ok():
    res = sr.summarise_fundamentals([_fr('AAPL', 'success', 60), _fr('MSFT', 'success', 58),
                                     _fr('ASML', 'empty'), _fr('NVO', 'empty'),
                                     _fr('PFE', 'skipped')])
    assert res.status == sr.OK
    assert res.counts['success'] == 2 and res.counts['periods'] == 118
    assert '2 updated' in res.detail and '1 fetched recently' in res.detail
    assert '2 without EDGAR data (ASML, NVO)' in res.detail


def test_fundamentals_errors_or_nothing_succeeding_fail_the_step():
    err = sr.summarise_fundamentals([_fr('AAPL', 'success', 60),
                                     _fr('KO', 'error', error='DB save failed')])
    assert err.status == sr.ERROR and 'KO: DB save failed' in err.detail
    # Every attempted ticker empty: EDGAR is down or refusing us.
    down = sr.summarise_fundamentals([_fr('AAPL', 'empty'), _fr('MSFT', 'empty')])
    assert down.status == sr.ERROR
    # Everything fetched recently (e.g. by hand): nothing attempted, fine.
    assert sr.summarise_fundamentals([_fr('AAPL', 'skipped')]).status == sr.OK


def test_failing_fundamentals_step_fails_the_run(tmp_path):
    steps = _steps()
    steps['fundamentals'] = lambda: sr.StepResult('fundamentals', sr.ERROR, 'EDGAR 403')
    rec = sr.run(steps=steps, log_path=tmp_path / 'r.jsonl')
    assert rec['exit_code'] == 1
    assert {s['name']: s for s in rec['steps']}['staleness']['status'] == sr.OK
