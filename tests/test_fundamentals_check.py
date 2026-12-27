"""price_retrival/fundamentals_check.py: the fundamentals gap detector (pure) and
the `check fundamentals` command, on synthetic rows. No DB, no network."""
import pandas as pd
import pytest

from price_retrival import fundamentals_check as fc

FULL = {c: 1.0 for c in fc.FIELD_COLUMNS + ['gross_profit']}


def row(symbol, end, label, fy, **fields):
    """One stored row; fields default to filled, pass name=None to empty one."""
    vals = dict(FULL)
    vals.update(fields)
    return {'symbol': symbol, 'period_end': pd.Timestamp(end), 'period_type': label,
            'fiscal_year': fy, **vals}


def frame(*rows):
    return pd.DataFrame(list(rows), columns=fc.ROW_COLUMNS)


def calendar_year(symbol, year, **fields):
    """Q1-Q3 + FY rows for a calendar-year filer, Q4 derived (as the fetcher stores it)."""
    ends = [f'{year}-03-31', f'{year}-06-30', f'{year}-09-30', f'{year}-12-31']
    rows = [row(symbol, e, f'Q{i + 1}', year, **fields) for i, e in enumerate(ends)]
    rows.append(row(symbol, ends[-1], 'FY', year, **fields))
    return rows


AS_OF = pd.Timestamp('2023-02-15')


def kinds(issues):
    return issues['kind'].tolist()


def test_clean_calendar_years_have_no_findings():
    rows = frame(*calendar_year('AAA', 2021), *calendar_year('AAA', 2022))
    assert fc.find_issues(rows, ['AAA'], as_of=AS_OF).empty


def test_52_week_calendar_is_not_a_gap():
    # JNJ-like: ends drift to the first days of a month, steps of 84-98 days.
    ends = ['2021-01-03', '2021-04-04', '2021-07-04', '2021-10-03', '2022-01-02',
            '2022-04-03', '2022-07-03', '2022-10-02', '2023-01-01']
    labels = ['Q4', 'Q2', 'Q3', 'Q4', 'Q1', 'Q2', 'Q3', 'Q4', 'Q1']
    rows = frame(*[row('JNJ', e, lab, 2021) for e, lab in zip(ends, labels)])
    issues = fc.find_issues(rows, ['JNJ'], as_of=AS_OF)
    assert fc.MISSING_QUARTER not in kinds(issues)


def test_16_week_quarter_is_not_a_gap_but_a_missing_one_still_is():
    # PEP-like 12/12/12/16-week year: Q4 runs ~112 days.
    ends = ['2022-03-19', '2022-06-11', '2022-09-03', '2022-12-31', '2023-03-25']
    rows = frame(*[row('PEP', e, 'Q1', 2022) for e in ends])
    assert fc.MISSING_QUARTER not in kinds(fc.find_issues(rows, ['PEP'], as_of=AS_OF))
    # Drop the 12-week Q3: a 28-week step is one missing quarter.
    rows = frame(*[row('PEP', e, 'Q1', 2022) for e in ends if e != '2022-09-03'])
    mq = fc.find_issues(rows, ['PEP'], as_of=AS_OF).query("kind == 'missing_quarter'")
    assert len(mq) == 1


def test_missing_quarter_between_two_stored_ones():
    rows = frame(*[r for r in calendar_year('AAA', 2022) if r['period_end'].month != 6])
    issues = fc.find_issues(rows, ['AAA'], as_of=AS_OF)
    mq = issues[issues['kind'] == fc.MISSING_QUARTER]
    assert len(mq) == 1
    assert abs((mq['period_end'].iloc[0] - pd.Timestamp('2022-06-30')).days) <= 10
    assert mq['detail'].iloc[0] == 'no row near this date'


def test_two_missing_quarters_in_one_long_step():
    rows = frame(row('AAA', '2022-03-31', 'Q1', 2022), row('AAA', '2022-12-31', 'Q4', 2022))
    mq = fc.find_issues(rows, ['AAA'], as_of=AS_OF).query("kind == 'missing_quarter'")
    assert len(mq) == 2


def test_q4_only_in_the_10k_is_noted():
    rows = frame(*[r for r in calendar_year('AAA', 2022)
                   if not (r['period_type'] == 'Q4')],
                 row('AAA', '2023-03-31', 'Q1', 2023))
    mq = fc.find_issues(rows, ['AAA'], as_of=AS_OF).query("kind == 'missing_quarter'")
    assert len(mq) == 1
    assert mq['detail'].iloc[0].startswith('FY row at 2022-12-31')


def test_label_clash_two_q3s():
    # KO 2022: 07-01 and 09-30 both stored as Q3.
    rows = frame(row('KO', '2022-04-01', 'Q2', 2022), row('KO', '2022-07-01', 'Q3', 2022),
                 row('KO', '2022-09-30', 'Q3', 2022), row('KO', '2022-12-31', 'Q4', 2022))
    lc = fc.find_issues(rows, ['KO'], as_of=AS_OF).query("kind == 'label_clash'")
    assert len(lc) == 1
    assert lc['detail'].iloc[0] == 'FY2022 Q3: 2022-07-01, 2022-09-30'


def test_ytd_only_cash_flow_shows_as_missing_fields():
    rows = frame(row('AAA', '2022-03-31', 'Q1', 2022),
                 row('AAA', '2022-06-30', 'Q2', 2022, operating_cash_flow=None, capex=None,
                     free_cash_flow=None),
                 row('AAA', '2022-09-30', 'Q3', 2022, operating_cash_flow=None, capex=None,
                     free_cash_flow=None),
                 row('AAA', '2022-12-31', 'Q4', 2022))
    mf = fc.find_issues(rows, ['AAA'], as_of=AS_OF).query("kind == 'missing_fields'")
    assert mf['detail'].tolist() == ['cash_flow', 'cash_flow']
    assert [d.month for d in mf['period_end']] == [6, 9]


def test_partly_filled_group_is_not_missing():
    rows = frame(*calendar_year('AAA', 2022, capex=None, free_cash_flow=None, eps_basic=None))
    assert fc.find_issues(rows, ['AAA'], as_of=AS_OF).empty


def test_no_data_and_stale():
    rows = frame(*calendar_year('OLD', 2021))
    issues = fc.find_issues(rows, ['OLD', 'ASML'], as_of=AS_OF)
    assert issues[['symbol', 'kind']].values.tolist() == [['ASML', 'no_data'], ['OLD', 'stale']]
    assert issues['detail'].iloc[1] == f"latest period {(AS_OF - pd.Timestamp('2021-12-31')).days} days old"


def test_since_limits_period_findings_not_no_data_or_stale():
    old_hole = [r for r in calendar_year('AAA', 2019) if r['period_end'].month != 6]
    rows = frame(*old_hole, *calendar_year('AAA', 2020), *calendar_year('AAA', 2021),
                 *calendar_year('AAA', 2022))
    assert kinds(fc.find_issues(rows, ['AAA', 'ZZZ'], as_of=AS_OF)) == ['missing_quarter', 'no_data']
    assert kinds(fc.find_issues(rows, ['AAA', 'ZZZ'], as_of=AS_OF,
                                since=pd.Timestamp('2021-01-01'))) == ['no_data']


def test_findings_sorted_by_symbol_then_kind_order():
    rows = frame(row('BBB', '2022-03-31', 'Q1', 2022, revenue=None),
                 row('BBB', '2022-12-31', 'Q4', 2022))
    issues = fc.find_issues(rows, ['BBB', 'AAA'], as_of=AS_OF)
    assert issues[['symbol', 'kind']].values.tolist() == [
        ['AAA', 'no_data'], ['BBB', 'missing_quarter'], ['BBB', 'missing_quarter'],
        ['BBB', 'missing_fields']]


def test_summarise_counts_and_zero_rows():
    rows = frame(row('BBB', '2022-03-31', 'Q1', 2022, revenue=None),
                 row('BBB', '2022-06-30', 'Q2', 2022))
    issues = fc.find_issues(rows, ['AAA', 'BBB', 'CCC'], as_of=pd.Timestamp('2022-08-01'))
    s = fc.summarise(issues, ['AAA', 'BBB', 'CCC']).set_index('symbol')
    assert s.loc['BBB', 'missing_fields'] == 1
    assert s.loc['AAA', 'no_data'] == 1 and s.loc['CCC', 'no_data'] == 1
    assert s.loc['BBB'].sum() == 1


def test_field_coverage_counts_distinct_quarter_ends():
    rows = frame(row('AAA', '2022-03-31', 'Q1', 2022),
                 row('AAA', '2022-06-30', 'Q2', 2022, operating_cash_flow=None, capex=None,
                     free_cash_flow=None),
                 # the same end under a second label merges into one quarter
                 row('AAA', '2022-06-30', 'Q3', 2022, operating_cash_flow=None, capex=None,
                     free_cash_flow=None),
                 row('AAA', '2022-12-31', 'FY', 2022))
    cov = fc.field_coverage(rows).set_index('group')
    assert cov.loc['revenue', 'quarters'] == 2
    assert cov.loc['cash_flow', 'filled'] == 1
    assert cov.loc['cash_flow', 'share'] == pytest.approx(0.5)


def test_expected_gaps_spacing():
    ends = [pd.Timestamp('2022-03-31'), pd.Timestamp('2023-03-31')]
    gaps = fc.expected_gaps(ends)
    assert len(gaps) == 3
    assert [g.month for g in gaps] == [6, 9, 12]


# ---------------------------------------------------------------- loaders + CLI
class _Cursor:
    def __init__(self, results):
        self.results, self.calls = results, []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        self.calls.append((sql, params))

    def fetchall(self):
        return self.results.pop(0)


class _Conn:
    def __init__(self, results):
        self.cur = _Cursor(results)

    def cursor(self):
        return self.cur

    def set_session(self, **kw):
        self.session = kw

    def close(self):
        pass


def test_gross_profit_above_revenue_is_implausible():
    rows = frame(row('AAA', '2022-09-30', 'Q3', 2022, revenue=10.0, gross_profit=4.0),
                 row('AAA', '2022-12-31', 'Q4', 2022, revenue=10.0, gross_profit=28.5),
                 row('AAA', '2022-12-31', 'FY', 2022, revenue=40.0, gross_profit=-5.0))
    issues = fc.find_issues(rows, ['AAA'], as_of=AS_OF)
    assert issues[['kind', 'detail']].values.tolist() == [
        [fc.IMPLAUSIBLE, 'Q4: gross profit 2.85x revenue']]
    assert fc.find_issues(rows, ['AAA'], as_of=AS_OF, since='2023-01-01').empty


def test_impossible_q4_revenue_is_implausible():
    def year(fy, q4):
        *quarters, fourth, fy_row = calendar_year('AAA', fy, revenue=10.0, gross_profit=None)
        return [*quarters, {**fourth, 'revenue': q4}, fy_row]
    rows = frame(*year(2020, -3.7), *year(2021, 0.01), *year(2022, 3.0))     # 0.3x is seasonal
    issues = fc.find_issues(rows, ['AAA'], as_of=AS_OF)
    assert issues[issues['kind'] == fc.IMPLAUSIBLE]['detail'].tolist() == [
        "Q4: revenue -0.37x the other quarters' average",
        "Q4: revenue 0.00x the other quarters' average"]


def test_loaders_shape_and_params():
    r = row('AAA', '2022-03-31', 'Q1', 2022)
    conn = _Conn([[('AAA',), ('BBB',)], [tuple(r[c] for c in fc.ROW_COLUMNS)]])
    assert fc.load_members(conn, ['core']) == ['AAA', 'BBB']
    df = fc.load_rows(conn, ('core', 'holdings'))
    assert list(df.columns) == fc.ROW_COLUMNS
    assert df['period_end'].dtype.kind == 'M'
    assert conn.cur.calls[1][1] == (['core', 'holdings'],)
    assert "source = 'edgar'" in conn.cur.calls[1][0]


def _run_cli(monkeypatch, members, rows, *args):
    from click.testing import CliRunner
    import psycopg2
    import main
    monkeypatch.setattr(psycopg2, 'connect', lambda **kw: _Conn([]))
    monkeypatch.setattr(fc, 'load_members', lambda conn, names: list(members))
    monkeypatch.setattr(fc, 'load_rows', lambda conn, names: rows)
    return CliRunner().invoke(main.cli, ['check', 'fundamentals', *args])


def test_cli_detail_shows_every_kind(monkeypatch):
    rows = frame(row('KO', '2022-09-30', 'Q3', 2022, revenue=1.0, gross_profit=2.5))
    for kind in fc.KINDS:
        issues = pd.DataFrame([('KO', kind, pd.Timestamp('2022-09-30'), 'why')],
                              columns=fc.FINDING_COLUMNS)
        monkeypatch.setattr(fc, 'find_issues', lambda *a, _i=issues, **k: _i)
        res = _run_cli(monkeypatch, ['KO'], rows, '--detail', '--kind', kind)
        assert res.exit_code == 0 and kind in res.output, res.output


def test_cli_summary_and_detail(monkeypatch):
    rows = frame(row('KO', '2022-07-01', 'Q3', 2022), row('KO', '2022-09-30', 'Q3', 2022))
    res = _run_cli(monkeypatch, ['KO', 'ASML'], rows, '--as-of', '2022-11-01')
    assert res.exit_code == 0, res.output
    assert 'KO' in res.output and 'ASML' in res.output
    assert '2 of 2 stocks have findings' in res.output

    res = _run_cli(monkeypatch, ['KO', 'ASML'], rows, '--as-of', '2022-11-01', '--detail',
                   '--kind', 'label_clash', '--symbol', 'ko')
    assert res.exit_code == 0, res.output
    assert 'FY2022 Q3: 2022-07-01, 2022-09-30' in res.output
    assert 'ASML' not in res.output.split('Stored quarters')[0]


def test_cli_clean(monkeypatch):
    rows = frame(*calendar_year('AAA', 2022))
    res = _run_cli(monkeypatch, ['AAA'], rows, '--as-of', '2023-02-01')
    assert res.exit_code == 0, res.output
    assert 'No findings' in res.output
