"""Clustering (``price_models/clustering.py``) on data with known groups, and the
``rosmerta cluster`` commands over the synthetic universe. DB-free."""
import numpy as np
import pandas as pd
import pytest
from click.testing import CliRunner
from rich.console import Console

import main
from feature_sources import long_source
from price_models import clustering as cl


@pytest.fixture
def blobs():
    """Three well-separated groups of 12, 9 and 6 stocks over four features."""
    rng = np.random.default_rng(3)
    rows = [rng.normal(c, 0.05, 4) for c, n in ((0.1, 12), (0.5, 9), (0.9, 6)) for _ in range(n)]
    return pd.DataFrame(rows, index=[f"S{i:02d}" for i in range(27)], columns=list("abcd"))


def moving(groups, weeks=104, noise=0.01, seed=5):
    """Weekly returns: a market, one factor per group, and noise."""
    rng = np.random.default_rng(seed)
    market = rng.normal(0, 0.03, weeks)
    out = {}
    for g, names in groups.items():
        factor = rng.normal(0, 0.02, weeks)
        for n in names:
            out[n] = market + factor + rng.normal(0, noise, weeks)
    return pd.DataFrame(out, index=pd.date_range("2024-01-05", periods=weeks, freq="W-FRI"))


GROUPS = {"x": [f"X{i}" for i in range(6)], "y": [f"Y{i}" for i in range(5)],
          "z": [f"Z{i}" for i in range(4)]}


@pytest.mark.parametrize("method", cl.METHODS)
def test_finds_known_groups_and_their_number(blobs, method):
    r = cl.cluster(blobs, method=method)
    assert r.k == 3 and r.agreement == 1.0 and r.silhouette > 0.7
    # numbered by size
    assert [set(r.labels.index[r.labels == c]) for c in (1, 2, 3)] == [
        set(blobs.index[:12]), set(blobs.index[12:21]), set(blobs.index[21:])]


def test_result_does_not_depend_on_row_order(blobs):
    a = cl.cluster(blobs)
    b = cl.cluster(blobs.sample(frac=1, random_state=1))
    pd.testing.assert_series_equal(a.labels.sort_index(), b.labels.sort_index())


def test_missing_features_drop_the_stock_and_say_so(blobs):
    blobs.loc["S03", "b"] = np.nan
    r = cl.cluster(blobs)
    assert r.dropped == ["S03"] and "S03" not in r.labels


def test_an_outlier_does_not_decide_k(blobs):
    blobs.loc["S00"] = 40.0
    r = cl.cluster(blobs)
    # every k isolates it, so none qualifies: falls back to the best score
    assert (r.scores["smallest"] < cl.MIN_CLUSTER).all() and r.k in r.scores.index


def test_groups_of_features_count_equally():
    f = pd.DataFrame(np.random.default_rng(0).normal(size=(50, 4)), columns=list("abcd"))
    f["flat"] = 1.0
    z = cl.scaled(f, {"many": ["a", "b", "c"]})
    assert "flat" not in z
    total = (z ** 2).mean()
    assert total[["a", "b", "c"]].sum() == pytest.approx(1.0) and total["d"] == pytest.approx(1.0)


def test_bad_arguments(blobs):
    with pytest.raises(ValueError, match="method"):
        cl.cluster(blobs, method="dbscan")
    with pytest.raises(ValueError, match="between 2 and 26"):
        cl.cluster(blobs, k=27)
    with pytest.raises(ValueError, match="too few"):
        cl.cluster(blobs.head(2))


def test_moves_groups_by_shared_factor_not_by_market():
    returns = moving(GROUPS)
    labels, dropped = cl.cluster_moves(returns, k=3)
    assert dropped == []
    assert [set(labels.index[labels == c]) for c in (1, 2, 3)] == [set(g) for g in GROUPS.values()]
    co = cl.comovement(labels, cl.excess_returns(returns),
                       pd.Series({n: "s1" if n < "Y3" else "s2" for n in returns}))
    assert co["same_cluster"] > 0.5 > 0 > co["different_cluster"]
    assert co["same_cluster"] > co["same_sector"]


def test_moves_leaves_out_short_histories():
    returns = moving(GROUPS)
    returns.iloc[:60, 0] = np.nan
    labels, dropped = cl.cluster_moves(returns, k=3)
    assert dropped == ["X0"] and "X0" not in labels
    with pytest.raises(ValueError, match="k must be"):
        cl.cluster_moves(returns, k=14)


def test_describe_names_what_stands_out():
    assert cl.describe(pd.Series({"trend": 0.8, "volatility": 0.2, "stretch": 0.52})) == (
        "high trend, low volatility")
    assert cl.describe(pd.Series({"trend": 0.55})) == "near average"


# ----------------------------------------------------------------------- CLI
@pytest.fixture
def run(monkeypatch):
    class Conn:
        def set_session(self, readonly):
            assert readonly

        def close(self):
            pass

    source = long_source()
    source.comparison.members["lists"] = ["core, holdings"] + ["core"] * 6
    monkeypatch.setattr("psycopg2.connect", lambda **kw: Conn())
    monkeypatch.setattr("features.load_source", lambda conn, universe: source)

    def invoke(*args):
        monkeypatch.setattr(main, "console", Console(width=200))
        return CliRunner().invoke(main.cli, ["--no-log-file", "cluster", *args])
    return invoke


def test_moves_command(run):
    out = run("moves", "--k", "2")
    assert out.exit_code == 0, out.output
    assert "P1●" in out.output and "P2●" not in out.output
    assert "too little history): NEW" in out.output and "same sector" in out.output
    only = run("moves", "--k", "2", "--symbol", "lone")
    assert only.exit_code == 0 and "LONE" in only.output
    assert run("moves", "--symbol", "NOPE", "--k", "2").exit_code == 1
    assert "k must be" in run("moves", "--k", "6").output


def test_behaviour_command(run):
    out = run("behaviour", "--k", "2", "--as-of", "2023-03-17")
    assert out.exit_code == 0, out.output
    assert "2023-03-17" in out.output and "Silhouette" in out.output
    assert run("behaviour", "--as-of", "1999-01-01").exit_code == 1
