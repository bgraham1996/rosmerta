"""db_config.get_db_config: env vars win, defaults point at a local Postgres."""
import db_config

DB_VARS = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASS")


def test_no_db_returns_none():
    assert db_config.get_db_config(no_db=True) is None


def test_defaults_are_local(monkeypatch):
    for var in DB_VARS:
        monkeypatch.delenv(var, raising=False)
    cfg = db_config.get_db_config()
    assert cfg == {
        "host": "localhost",
        "port": 5432,
        "dbname": "stocks",
        "user": "stock_user",
        "password": "",
    }


def test_env_overrides_defaults(monkeypatch):
    monkeypatch.setenv("DB_HOST", "db.example")
    monkeypatch.setenv("DB_PORT", "6543")
    monkeypatch.setenv("DB_NAME", "other")
    monkeypatch.setenv("DB_USER", "someone")
    monkeypatch.setenv("DB_PASS", "x")
    cfg = db_config.get_db_config()
    assert cfg["host"] == "db.example"
    assert cfg["port"] == 6543
    assert (cfg["dbname"], cfg["user"], cfg["password"]) == ("other", "someone", "x")
