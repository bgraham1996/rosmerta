"""Trading-day rules (``utils.bars.session_day`` etc., design cross-currency.md D7/D8)."""
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from price_retrival import continuous
from utils.bars import resample_ohlcv, session_date, session_day, session_day_sql

UTC = timezone.utc


@pytest.mark.parametrize('ts, sec_type, day', [
    # equities: New York date; RTH bars are the same as the UTC date
    (datetime(2026, 12, 18, 14, 30, tzinfo=UTC), 'STK', date(2026, 12, 18)),
    (datetime(2026, 12, 18, 20, 0, tzinfo=UTC), 'STK', date(2026, 12, 18)),
    (datetime(2026, 12, 19, 0, 30, tzinfo=UTC), 'STK', date(2026, 12, 18)),   # after-hours
    # FX: the day rolls at 17:00 New York (22:00Z winter, 21:00Z summer)
    (datetime(2026, 12, 18, 21, 59, tzinfo=UTC), 'CASH', date(2026, 12, 18)),
    (datetime(2026, 12, 18, 22, 0, tzinfo=UTC), 'CASH', date(2026, 12, 19)),
    (datetime(2026, 12, 20, 22, 0, tzinfo=UTC), 'CASH', date(2026, 12, 21)),  # Sunday open -> Monday
    (datetime(2026, 7, 1, 21, 0, tzinfo=UTC), 'CASH', date(2026, 7, 2)),      # summer: 17:00 EDT
    # CME futures: 17:00 Chicago (23:00Z winter, 22:00Z summer)
    (datetime(2026, 12, 13, 23, 0, tzinfo=UTC), 'FUT', date(2026, 12, 14)),
    (datetime(2026, 12, 14, 21, 0, tzinfo=UTC), 'FUT', date(2026, 12, 14)),
    (datetime(2026, 3, 15, 22, 0, tzinfo=UTC), 'CONTFUT', date(2026, 3, 16)),
    (datetime(2026, 12, 18, 10, 0), 'STK', date(2026, 12, 18)),             # naive = UTC
    (datetime(2026, 12, 19, 0, 30, tzinfo=UTC), 'WEIRD', date(2026, 12, 18)),  # unknown -> STK
])
def test_session_date_and_day(ts, sec_type, day):
    assert session_date(ts, sec_type) == day
    got = session_day(pd.Series([ts]), sec_type).iloc[0]
    assert got == pd.Timestamp(day, tz='UTC')


def test_session_day_sql_names_every_zone():
    sql = session_day_sql('pb.timestamp', 's.sec_type')
    assert sql.startswith('(CASE s.sec_type')
    assert "WHEN 'CASH' THEN ((pb.timestamp AT TIME ZONE 'America/New_York') + INTERVAL '7 hours')::date" in sql
    assert "WHEN 'FUT' THEN ((pb.timestamp AT TIME ZONE 'America/Chicago') + INTERVAL '7 hours')::date" in sql
    assert "ELSE (pb.timestamp AT TIME ZONE 'America/New_York')::date END" in sql


def _bars(rows):
    df = pd.DataFrame(rows, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
    df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
    return df


def test_fx_daily_resample_follows_the_ny_close():
    # Friday 17:00 NY = 22:00Z ends Friday; Sunday 22:00Z opens Monday.
    df = _bars([('2026-12-18 20:00', 1.0, 1.1, 0.9, 1.05, 0),
                ('2026-12-18 21:00', 1.05, 1.2, 1.0, 1.10, 0),
                ('2026-12-20 22:00', 1.10, 1.3, 1.1, 1.20, 0),
                ('2026-12-21 10:00', 1.20, 1.25, 1.15, 1.22, 0)])
    out = resample_ohlcv(df, 'B', sec_type='CASH')
    assert out['timestamp'].dt.date.tolist() == [date(2026, 12, 18), date(2026, 12, 21)]
    assert out['close'].tolist() == [1.10, 1.22] and out['open'].tolist() == [1.0, 1.10]
    utc = resample_ohlcv(df, 'B')                     # legacy: Sunday's hour joins Friday's bin
    assert len(utc) == 2 and utc['close'].iloc[0] == 1.20


def test_weekly_groups_sessions():
    # The Sunday-evening hour belongs to the week ending the following Friday.
    df = _bars([('2026-12-18 15:00', 1, 1, 1, 1, 0), ('2026-12-20 22:00', 2, 2, 2, 2, 0)])
    out = resample_ohlcv(df, 'W-FRI', sec_type='CASH')
    assert out['timestamp'].dt.date.tolist() == [date(2026, 12, 18), date(2026, 12, 25)]


def test_equity_daily_unchanged_for_rth_bars():
    df = _bars([('2026-12-17 14:30', 1, 2, 1, 2, 10), ('2026-12-17 20:00', 2, 3, 2, 3, 10),
                ('2026-12-18 14:30', 3, 3, 2, 2, 10)])
    a = resample_ohlcv(df, 'B', sec_type='STK')
    b = resample_ohlcv(df, 'B')
    pd.testing.assert_frame_equal(a.reset_index(drop=True), b.reset_index(drop=True))


def test_futures_roll_counts_sunday_evening_towards_monday():
    t = lambda s: datetime.fromisoformat(s).replace(tzinfo=UTC)  # noqa: E731
    front = {'symbol': 'ESZ', 'expiry': date(2026, 12, 18), 'candles': [
        (t('2026-12-11 15:00'), 1, 1, 1, 1, 500), (t('2026-12-14 15:00'), 1, 1, 1, 1, 400)]}
    nxt = {'symbol': 'ESH', 'expiry': date(2027, 3, 19), 'candles': [
        (t('2026-12-11 15:00'), 1, 1, 1, 1, 100), (t('2026-12-13 23:00'), 1, 1, 1, 1, 300),
        (t('2026-12-14 15:00'), 1, 1, 1, 1, 300)]}
    assert continuous._daily_volume(nxt['candles'])[date(2026, 12, 14)] == 600
    # Monday's session (Sunday 17:00 CT onwards) is where ESH's volume overtakes
    assert continuous._find_roll_ts(front, nxt) == t('2026-12-13 23:00')
