"""The HTTP API end to end: a real database holding a batch run and a live run, the real
read-only connection pool, FastAPI's test client."""

import uuid
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import numpy as np
import psycopg
import pytest
from fastapi.testclient import TestClient

from tests.conftest import _create_database, _drop_database
from tests.fake_log import FakeConsumerLog, FakeSink, FakeTopicLog
from tests.test_engine_db import SESS, SYMBOLS, make_vendor
from tests.test_stream_consumer import CONFIG, LIVE_DAYS, ROOT
from trendpipe.api.app import connection_kwargs, create_app
from trendpipe.config import Settings
from trendpipe.engine.runner import backtest
from trendpipe.etl.pipeline import ingest
from trendpipe.migrate import migrate
from trendpipe.stream.consumer import LiveConsumer
from trendpipe.stream.replay import Chaos, load_sessions, replay
from trendpipe.universe import load_snapshot, read_snapshot

pytestmark = pytest.mark.db
IST = ZoneInfo("Asia/Kolkata")


@pytest.fixture(scope="module")
def api_db(server_url):
    """A committed database with ingested data, a batch backtest and a live run."""
    name = f"trendpipe_api_{uuid.uuid4().hex[:8]}"
    url = _create_database(server_url, name)
    with psycopg.connect(url, autocommit=True) as conn:
        migrate(conn)
        load_snapshot(conn, read_snapshot(ROOT / CONFIG.universe.snapshot_file, index_code="NIFTY50"),
                      CONFIG.universe.benchmarks)
        ingest(conn, CONFIG, make_vendor(), symbols=SYMBOLS + ["NIFTYBEES"], end=SESS[-1],
               now=datetime.combine(SESS[-1], time(21, 0), IST).astimezone(timezone.utc), sleep=lambda s: None)
        batch = backtest(conn, CONFIG)
        log = FakeTopicLog(CONFIG.stream.partitions)
        replay(FakeSink(CONFIG.stream.bars_topic, log), load_sessions(conn, CONFIG, SESS[-LIVE_DAYS], SESS[-1]),
               topic=CONFIG.stream.bars_topic, partitions=CONFIG.stream.partitions, chaos=Chaos.demo())
        LiveConsumer(conn, CONFIG, FakeConsumerLog(log), FakeSink()).run_forever(idle_exit_seconds=0)
        live_run = conn.execute("SELECT run_id FROM strategy_run WHERE run_type = 'live_sim'").fetchone()[0]
    yield {"url": url, "batch": str(batch.run_id), "live": str(live_run)}
    _drop_database(server_url, name)


@pytest.fixture(scope="module")
def client(api_db):
    with TestClient(create_app(Settings(database_url=api_db["url"]), CONFIG)) as c:
        yield c


# ---------------------------------------------------------------- runs

def test_runs_are_listed_and_the_live_run_is_the_default(client, api_db):
    runs = client.get("/runs").json()
    assert {r["run_id"] for r in runs} == {api_db["batch"], api_db["live"]}
    assert all(len(r["config_hash"]) == 64 and r["code_version"] for r in runs)
    assert client.get("/positions/latest").json()["run"]["run_id"] == api_db["live"]
    one = client.get(f"/runs/{api_db['batch']}").json()
    assert one["data_watermark"]["input_sha256"] and one["metrics"]["strategy_net"]


# ---------------------------------------------------------------- signals

def test_signals_for_a_session(client, api_db):
    d = SESS[-1]
    body = client.get(f"/signals/{d}").json()
    assert body["trade_date"] == d.isoformat() and body["run"]["run_type"] == "live_sim"
    rows = body["signals"]
    assert {r["symbol"] for r in rows} == set(SYMBOLS)                   # every name with data
    longs = [r for r in rows if r["signal"] == 1]
    assert body["longs"] == len(longs) > 0
    assert all(r["target_weight"] > 0 for r in longs) and all(r["target_weight"] is None for r in rows
                                                              if r["signal"] == 0)
    assert body["gross_target"] == pytest.approx(sum(r["target_weight"] for r in longs))

    only = client.get(f"/signals/{d}", params={"only_long": True}).json()["signals"]
    assert [r["symbol"] for r in only] == [r["symbol"] for r in longs]
    batch = client.get(f"/signals/{d}", params={"run_id": api_db["batch"]}).json()["signals"]
    assert batch == rows                                                   # live equals batch


def test_a_day_without_a_session_is_404_with_its_neighbours(client):
    saturday = next(SESS[-20] + timedelta(days=k) for k in range(7) if (SESS[-20] + timedelta(days=k)).weekday() == 5)
    r = client.get(f"/signals/{saturday}")
    assert r.status_code == 404
    detail = r.json()["detail"]
    assert date.fromisoformat(detail["previous_session"]) < saturday < date.fromisoformat(detail["next_session"])


@pytest.mark.parametrize("path, status", [
    ("/signals/2024-13-01", 422),                                     # not a date
    ("/signals/2024-06-28?run_id=not-a-uuid", 422),
    (f"/signals/2024-06-28?run_id={uuid.uuid4()}", 404),               # no such run
    ("/pnl?start=2024-06-20&end=2024-06-10", 422),                    # backwards window
    ("/pnl?start=2030-01-01", 404),                                    # no sessions there
])
def test_bad_requests(client, path, status):
    assert client.get(path).status_code == status


# ---------------------------------------------------------------- positions

def test_latest_positions_live_and_backtest(client, api_db):
    live = client.get("/positions/latest").json()
    assert live["source"] == "position" and live["decision_date"] == SESS[-1].isoformat()
    assert live["gross_exposure"] == pytest.approx(sum(p["weight"] for p in live["positions"]))
    assert live["cash"] == pytest.approx(max(0.0, 1 - live["gross_exposure"]))
    batch = client.get("/positions/latest", params={"run_id": api_db["batch"]}).json()
    assert batch["source"] == "target_weight"
    assert batch["positions"] == live["positions"]                    # no risk rejection on clean data


# ---------------------------------------------------------------- P&L

def test_pnl_window_and_summary(client):
    start, end = SESS[-30], SESS[-10]
    body = client.get("/pnl", params={"start": start.isoformat(), "end": end.isoformat()}).json()
    daily = body["daily"]
    assert body["start"] == start.isoformat() and body["end"] == end.isoformat()
    assert [d["trade_date"] for d in daily] == [s.isoformat() for s in SESS if start <= s <= end]
    net = np.array([d["net_return"] for d in daily])
    s = body["summary"]
    assert s["sessions"] == len(daily)
    assert s["total_return_net"] == pytest.approx(np.prod(1 + net) - 1)
    full = {d["trade_date"]: d for d in client.get("/pnl").json()["daily"]}
    before = full[SESS[SESS.index(start) - 1].isoformat()]["nav_net"]
    assert s["total_return_net"] == pytest.approx(daily[-1]["nav_net"] / before - 1, rel=1e-9)
    assert s["total_return_gross"] >= s["total_return_net"] and s["costs"] >= 0


# ---------------------------------------------------------------- health

def test_health_reports_consumer_data_and_dq(client):
    h = client.get("/health").json()
    assert h["status"] == "ok", h["reasons"]
    c = h["consumer"]
    assert c["lag"] == 0 and c["outbox_pending"] == 0
    assert c["last_processed_session"] == SESS[-1].isoformat() and c["last_processed_at"]
    assert h["data"]["last_bar_date"] == SESS[-1].isoformat()
    assert h["data"]["last_ingestion"]["status"] == "succeeded"
    dq = h["data_quality"]
    assert dq["quarantined_rows"] >= 1                                 # INFY's bad tick
    assert any(i["check_name"] == "price_spike" for i in dq["latest_quarantined"])


def test_health_degrades_when_the_consumer_goes_quiet(client, api_db):
    with psycopg.connect(api_db["url"], autocommit=True) as w:
        w.execute("UPDATE consumer_heartbeat SET updated_at = now() - interval '10 minutes'")
        try:
            h = client.get("/health")
            assert h.status_code == 200 and h.json()["status"] == "degraded"
            assert any("heartbeat is" in r for r in h.json()["reasons"])
        finally:
            w.execute("UPDATE consumer_heartbeat SET updated_at = now()")


def test_database_down_is_503_and_health_says_down():
    dead = Settings(database_url="postgresql://nobody:x@127.0.0.1:1/none")
    with TestClient(create_app(dead, CONFIG)) as c:
        h = c.get("/health")
        assert h.status_code == 503 and h.json()["status"] == "down"
        assert c.get("/pnl").status_code == 503


def test_api_connections_cannot_write(api_db):
    with psycopg.connect(api_db["url"], **connection_kwargs(CONFIG)) as conn:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            conn.execute("DELETE FROM strategy_run")
