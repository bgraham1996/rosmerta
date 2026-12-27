"""Purged walk-forward splits: train on the past, test on the next block.

Neighbouring rows share most of their forward window, so a random split leaks.
Here a training row is used only if its whole forward window, plus an embargo,
ended before the test block starts.
"""

from dataclasses import dataclass

import pandas as pd

#: Extra bars between the last training window and the first test date.
EMBARGO_BARS = 5


@dataclass(frozen=True)
class Fold:
    train: pd.DatetimeIndex
    test: pd.DatetimeIndex


def walk_forward(dates, horizon, first_test, test_months=6, embargo=EMBARGO_BARS):
    """Expanding-window folds over ``dates`` (the trading days, sorted).

    The first test block starts at ``first_test``; each lasts ``test_months``.
    """
    dates = pd.DatetimeIndex(dates)
    if horizon < 1 or test_months < 1 or embargo < 0:
        raise ValueError("horizon and test_months must be at least 1, embargo at least 0")
    folds, first = [], pd.Timestamp(first_test)
    for k in range(10_000):
        # From the first start each time, so month-end days don't drift
        start = first + pd.DateOffset(months=k * test_months)
        end = first + pd.DateOffset(months=(k + 1) * test_months)
        if len(dates) == 0 or start > dates[-1]:
            break
        test = dates[(dates >= start) & (dates < end)]
        if len(test) == 0:
            continue
        train = dates[:max(dates.get_loc(test[0]) - horizon - embargo, 0)]
        if len(train) == 0:
            raise ValueError(f"No training data before {start.date()}; start testing later")
        folds.append(Fold(train, test))
    return folds
