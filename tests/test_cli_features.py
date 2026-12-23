"""``rosmerta features …`` over the synthetic universe. DB-free: the connection
and the loader are stubbed."""
import sys

import pandas as pd
import pytest
from click.testing import CliRunner
from rich.console import Console

import features
import main
from feature_sources import long_source


class ReadOnlyConn:
    readonly = closed = False

    def set_session(self, readonly):
        self.readonly = readonly

    def close(self):
        self.closed = True


@pytest.fixture(scope="module")
def source():
    return long_source()


@pytest.fixture
def run(monkeypatch, source):
    conn = ReadOnlyConn()

    def load(c, universe):
        assert c.readonly and universe == "core+holdings"
        return source

    monkeypatch.setattr("psycopg2.connect", lambda **kw: conn)
    monkeypatch.setattr(sys.modules["features.build"], "load_source", load)

    def invoke(*args):
        # A new console per call, so it writes to CliRunner's stdout
        monkeypatch.setattr(main, "console", Console(width=200))
        result = CliRunner().invoke(main.cli, ["--no-log-file", "features", *args])
        invoke.conn = conn
        return result
    return invoke


def no_db(*a, **k):
    pytest.fail("connected to the database")


def test_list_and_show_need_no_database(run, monkeypatch):
    monkeypatch.setattr("psycopg2.connect", no_db)
    out = run("list")
    assert out.exit_code == 0
    assert "range_position_52w" in out.output and "v1" in out.output
    assert "max_forward_gain" not in out.output        # looks ahead, not offered
    out = run("show", "v1")
    assert out.exit_code == 0
    for f in features.get_set("v1"):
        assert f.key in out.output
    assert features.get_set("v1").fingerprint in out.output


def test_every_feature_has_a_description():
    assert not [d.name for d in features.list_features() if not d.summary]


@pytest.mark.parametrize("command", ["show", "build", "coverage"])
def test_unknown_set_is_a_usage_error(run, monkeypatch, command):
    monkeypatch.setattr("psycopg2.connect", no_db)
    out = run(command, "v9")
    assert out.exit_code == 2 and "Registered: price-ranked, v1" in out.output


def test_build_without_out_writes_nothing(run, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    out = run("build", "v1")
    assert out.exit_code == 0, out.output
    assert "41 features" in out.output and "Nothing written" in out.output
    assert run.conn.closed and not list(tmp_path.iterdir())


@pytest.mark.parametrize("name", ["m.csv", "m.csv.gz"])
def test_build_writes_the_matrix(run, source, tmp_path, name):
    path = tmp_path / name
    out = run("build", "v1", "--start", "2023-05-01", "--as-of", "2023-05-31", "--out", str(path))
    assert out.exit_code == 0, out.output
    got = pd.read_csv(path, parse_dates=["date"], index_col=["date", "symbol"])
    want, _ = features.build(None, "v1", source=source, start="2023-05-01", as_of="2023-05-31")
    pd.testing.assert_frame_equal(got, want, check_dtype=False)


def test_build_checks_the_file_before_doing_any_work(run, tmp_path, monkeypatch):
    monkeypatch.setattr("psycopg2.connect", no_db)
    monkeypatch.setattr("importlib.util.find_spec", lambda name: None)
    old = tmp_path / "old.csv"
    old.write_text("keep me")
    for path, message in ((old, "--force"), (tmp_path / "m.xlsx", ".csv"),
                          (tmp_path / "m.parquet", "pyarrow"), (tmp_path / "no" / "m.csv", "directory")):
        out = run("build", "v1", "--out", str(path))
        assert out.exit_code == 2 and message in out.output
    assert old.read_text() == "keep me"


def test_force_overwrites(run, tmp_path):
    old = tmp_path / "old.csv"
    old.write_text("old")
    out = run("build", "v1", "--start", "2023-06-01", "--out", str(old), "--force")
    assert out.exit_code == 0 and old.read_text().startswith("date,symbol,")


def test_dates_without_data_are_clear_errors(run):
    out = run("build", "v1", "--as-of", "1999-01-01")
    assert out.exit_code == 1 and "No stored prices on or before 1999-01-01" in out.output
    out = run("build", "v1", "--start", "2050-01-01")
    assert out.exit_code == 1 and "No rows match" in out.output
    assert run("build", "v1", "--as-of", "June").exit_code == 2


def test_coverage_lists_thinnest_first_by_feature_and_by_stock(run, source):
    out = run("coverage", "v1")
    assert out.exit_code == 0, out.output
    _, cov = features.build(None, "v1", source=source)
    rows = [k for line in out.output.splitlines() for k in cov.index if f" {k} " in line]
    assert rows == list(cov["all"].sort_values(kind="stable").index)
    out = run("coverage", "v1", "--by-stock")
    lines = [line for line in out.output.splitlines() if "│" in line]
    assert len(lines) == 7 and "NEW" in lines[0]       # listed last, so thinnest
