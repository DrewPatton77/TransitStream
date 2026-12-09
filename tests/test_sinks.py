from helpers import envelope, flatten

from transitstream.streaming import sinks


class FakeCursor:
    def __init__(self):
        self.calls = []

    def executemany(self, sql, rows):
        self.calls.append((sql, list(rows)))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConnection:
    def __init__(self):
        self.cursor_obj = FakeCursor()

    def cursor(self):
        return self.cursor_obj

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeBatch:
    """Stands in for a Spark DataFrame: select(...).collect() returns the given rows."""

    def __init__(self, rows):
        self.rows = rows

    def select(self, *cols):
        return self

    def collect(self):
        return self.rows


def test_timescale_write_sends_rows_and_uses_the_configured_port(monkeypatch):
    conn = FakeConnection()
    captured = {}

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return conn

    monkeypatch.setattr(sinks.psycopg, "connect", fake_connect)
    monkeypatch.setenv("TIMESCALE_PORT", "5435")
    monkeypatch.setenv("TIMESCALE_PASSWORD", "secret")
    rows = [(1796682634, 1796682641.4, "1441", "75682869", 51.09, -113.95)]

    sinks.write_timescale(FakeBatch(rows), 3)

    assert captured["port"] == 5435
    assert captured["password"] == "secret"
    sql, sent = conn.cursor_obj.calls[0]
    assert sent == rows
    # Replays after a crash must not fail or duplicate rows.
    assert "ON CONFLICT (vehicle_id, feed_ts) DO NOTHING" in sql


def test_timescale_write_skips_an_empty_batch(monkeypatch):
    def boom(**kwargs):
        raise AssertionError("should not connect for an empty batch")

    monkeypatch.setattr(sinks.psycopg, "connect", boom)
    sinks.write_timescale(FakeBatch([]), 0)


def test_landing_write_creates_one_parquet_folder_per_batch(
    spark, tmp_path, monkeypatch
):
    monkeypatch.setattr(sinks, "LANDING_DIR", str(tmp_path))
    df = flatten(spark, envelope(), envelope(vehicle={"vehicle": {"id": "1442"}}))

    sinks.write_landing(df, 7)

    out = tmp_path / "vehicle_positions" / "batch_0000000007"
    assert spark.read.parquet(str(out)).count() == 2


def test_landing_write_replay_overwrites_instead_of_duplicating(
    spark, tmp_path, monkeypatch
):
    monkeypatch.setattr(sinks, "LANDING_DIR", str(tmp_path))
    df = flatten(spark, envelope())

    sinks.write_landing(df, 7)
    sinks.write_landing(df, 7)

    out = tmp_path / "vehicle_positions" / "batch_0000000007"
    assert spark.read.parquet(str(out)).count() == 1


def test_landing_write_skips_an_empty_batch(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(sinks, "LANDING_DIR", str(tmp_path))

    sinks.write_landing(flatten(spark, "not json"), 1)

    assert not (tmp_path / "vehicle_positions").exists()
