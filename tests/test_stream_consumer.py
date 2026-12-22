"""The live consumer against a real database and an in-memory Kafka.

The demo promise: kill the consumer anywhere, start it again, and positions and P&L are
the same as if it had never stopped. With harmless chaos (duplicates, shuffled and
out-of-order bars, garbage), they also equal the batch backtest exactly.
"""

from datetime import date, datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tests.fake_log import Crash, FakeConsumerLog, FakeSink, FakeTopicLog
from tests.test_engine_db import SESS, SYMBOLS, make_vendor
from trendpipe.config import load_config
from trendpipe.engine import store
from trendpipe.engine.runner import backtest
from trendpipe.etl.pipeline import ingest
from trendpipe.stream import live
from trendpipe.stream.consumer import LiveConsumer
from trendpipe.stream.replay import Chaos, load_sessions, replay
from trendpipe.universe import load_snapshot, read_snapshot

pytestmark = pytest.mark.db

ROOT = Path(__file__).resolve().parents[1]
_base = load_config(ROOT / "config" / "strategy.yaml")
# Six test names give about three longs. At the spec's 10% cap all three would sit at
# exactly 10% every day and nothing would trade, so the cap is raised here to let the
# inverse-vol weights move and produce orders.
CONFIG = _base.model_copy(update={
    "strategy": _base.strategy.model_copy(update={"max_weight": 0.5}),
    "risk": _base.risk.model_copy(update={"per_name_cap": 0.5}),
    "data": _base.data.model_copy(update={"start_date": date(2023, 1, 1)}),
    "ingestion": _base.ingestion.model_copy(update={
        "requests_per_second": 1000.0, "max_attempts": 2, "backoff_base_seconds": 0.0, "max_workers": 4,
        "special_sessions_file": ROOT / "data" / "calendar" / "nse_special_sessions.csv"}),
})
LIVE_DAYS = 15
IST = ZoneInfo("Asia/Kolkata")


def with_stream(**kw):
    return CONFIG.model_copy(update={"stream": CONFIG.stream.model_copy(update=kw)})


def with_risk(config, **kw):
    return config.model_copy(update={"risk": config.risk.model_copy(update=kw)})


@pytest.fixture(scope="module")
def _unused():
    return None


@pytest.fixture
def db(conn):
    load_snapshot(conn, read_snapshot(ROOT / CONFIG.universe.snapshot_file, index_code="NIFTY50"),
                  CONFIG.universe.benchmarks)
    ingest(conn, CONFIG, make_vendor(), symbols=SYMBOLS + ["NIFTYBEES"], end=SESS[-1],
           now=datetime.combine(SESS[-1], time(21, 0), IST).astimezone(timezone.utc), sleep=lambda s: None)
    return conn


def topic_with(db, config, chaos: Chaos) -> FakeTopicLog:
    log = FakeTopicLog(config.stream.partitions)
    sessions = load_sessions(db, config, SESS[-LIVE_DAYS], SESS[-1])
    replay(FakeSink(config.stream.bars_topic, log), sessions, topic=config.stream.bars_topic,
           partitions=config.stream.partitions, chaos=chaos)
    return log


def consume(db, config, log: FakeTopicLog, *, seed=0, crash_after=None, sink=None):
    sink = sink or FakeSink()
    consumer = LiveConsumer(db, config, FakeConsumerLog(log, seed=seed, crash_after=crash_after), sink)
    return consumer.run_forever(idle_exit_seconds=0), sink


OUTPUTS = {
    "signal": ("trade_date, instrument_id, n_bars, sma_fast, sma_slow, signal", "trade_date, instrument_id"),
    "target_weight": ("trade_date, instrument_id, vol_20d, raw_weight, target_weight", "trade_date, instrument_id"),
    "portfolio_daily": ("trade_date, gross_return, cost_return, net_return, turnover, gross_exposure, cash_weight, "
                        "n_long, nav_gross, nav_net, benchmark_return", "trade_date"),
    "position": ("decision_date, instrument_id, weight", "decision_date, instrument_id"),
    "order_intent": ("decision_date, instrument_id, side, current_weight, target_weight, delta_weight, status, "
                     "reject_reasons", "decision_date, instrument_id"),
    "stream_session": ("trade_date, status, bars, orders, rejected", "trade_date"),
    "outbox": ("topic, msg_key, payload", "msg_key"),
}


def stored(db, table, run_id):
    cols, order = OUTPUTS[table]
    return db.execute(f"SELECT {cols} FROM {table} WHERE run_id = %s ORDER BY {order}", (run_id,)).fetchall()


def run_of(db, config):
    run = live.find_live_run(db, config)
    assert run is not None
    return run.run_id


def strip_run(rows, run_id):
    """Outbox payloads and keys embed the run id; compare them without it."""
    s = str(run_id)
    return [tuple(str(v).replace(s, "<run>") for v in r) for r in rows]


# ---------------------------------------------------------------- correctness

def test_live_run_with_harmless_chaos_equals_the_batch_backtest(db):
    config = with_stream(consumer_group="eq")
    batch = backtest(db, config)
    stats, sink = consume(db, config, topic_with(db, config, Chaos.demo()), seed=3)
    run_id = run_of(db, config)

    assert [s.status for s in stats.sessions] == ["applied"] * LIVE_DAYS
    for table in ("signal", "target_weight", "portfolio_daily"):
        assert stored(db, table, run_id) == stored(db, table, batch.run_id), table
    # No risk breach on clean data: positions are the targets, every order accepted.
    live_targets = [r for r in stored(db, "target_weight", run_id) if r[0] >= SESS[-LIVE_DAYS]]
    assert [(d, i, w) for d, i, _, _, w in live_targets] == stored(db, "position", run_id)
    assert {r[6] for r in stored(db, "order_intent", run_id)} == {"accepted"}

    events = dict(db.execute("SELECT event_type, count(*) FROM stream_event WHERE run_id = %s GROUP BY 1",
                             (run_id,)).fetchall())
    assert events.get("malformed") == 2 and events.get("duplicate", 0) > 0 and events.get("out_of_order", 0) > 0
    assert "late" not in events

    outbox = stored(db, "outbox", run_id)
    published = sink.sent[config.stream.orders_topic]
    assert sorted(k for k, _ in published) == sorted(r[1] for r in outbox)       # each message exactly once
    assert db.execute("SELECT count(*) FROM outbox WHERE run_id = %s AND published_at IS NULL",
                      (run_id,)).fetchone()[0] == 0


@pytest.mark.parametrize("where", [0.01, 0.2, 0.45, 0.7, 0.99])
def test_killed_and_restarted_consumer_stores_exactly_what_an_uninterrupted_one_does(db, where):
    reference = with_stream(consumer_group="ref")
    topic = topic_with(db, reference, Chaos.demo())
    consume(db, reference, topic, seed=1)
    ref_run = run_of(db, reference)

    crash_after = max(1, int(where * sum(len(p) for p in topic.data)))
    config = with_stream(consumer_group=f"crash{crash_after}")
    with pytest.raises(Crash):
        consume(db, config, topic, seed=2, crash_after=crash_after)
    consume(db, config, topic, seed=5)                          # restart, different interleaving
    run_id = run_of(db, config)

    for table in OUTPUTS:
        a, b = stored(db, table, ref_run), stored(db, table, run_id)
        if table == "outbox":
            a, b = strip_run(a, ref_run), strip_run(b, run_id)
        assert a == b, f"{table} differs after a crash at message {crash_after}"
    offsets = live.read_offsets(db, run_id, config.stream.bars_topic)
    assert offsets == live.read_offsets(db, ref_run, config.stream.bars_topic)


def test_crash_between_commit_and_publish_republishes_on_restart(db):
    config = with_stream(consumer_group="outbox")
    topic = topic_with(db, config, Chaos())
    first = FakeSink()
    first.fail_flush = True                                     # dies the first time it publishes
    with pytest.raises(Crash):
        consume(db, config, topic, sink=first)
    run_id = run_of(db, config)
    assert db.execute("SELECT count(*) FROM stream_session WHERE run_id = %s", (run_id,)).fetchone()[0] == 1
    unpublished = db.execute("SELECT count(*) FROM outbox WHERE run_id = %s AND published_at IS NULL",
                             (run_id,)).fetchone()[0]
    assert unpublished > 0

    _, second = consume(db, config, topic)
    keys = [k for k, _ in second.sent[config.stream.orders_topic]]
    total = db.execute("SELECT count(*) FROM outbox WHERE run_id = %s", (run_id,)).fetchone()[0]
    assert len(keys) == len(set(keys)) == total                 # the leftover session's messages included


def test_consumer_killed_while_seeding_leaves_no_run_and_seeds_again_on_restart(db, monkeypatch):
    reference = with_stream(consumer_group="seedref")
    topic = topic_with(db, reference, Chaos())
    consume(db, reference, topic)
    ref_run = run_of(db, reference)

    config = with_stream(consumer_group="seedkill")
    write_outputs = store.write_outputs

    def killed(*args, **kwargs):
        rows = write_outputs(*args, **kwargs)
        raise Crash(f"killed mid-seed after writing {rows}")     # the seed's transaction never commits
    with monkeypatch.context() as m:
        m.setattr(store, "write_outputs", killed)
        with pytest.raises(Crash):
            consume(db, config, topic)
    # Neither 'running' (which a restart would resume with no history) nor 'failed': absent.
    assert db.execute("SELECT count(*) FROM strategy_run WHERE consumer_group = %s",
                      (config.stream.consumer_group,)).fetchone()[0] == 0

    consume(db, config, topic)                                  # restart
    run_id = run_of(db, config)
    for table in OUTPUTS:
        a, b = stored(db, table, ref_run), stored(db, table, run_id)
        if table == "outbox":
            a, b = strip_run(a, ref_run), strip_run(b, run_id)
        assert a == b, f"{table} differs after a crash while seeding"


def test_restart_after_the_end_does_nothing(db):
    config = with_stream(consumer_group="idle")
    topic = topic_with(db, config, Chaos())
    consume(db, config, topic)
    run_id = run_of(db, config)
    before = {t: stored(db, t, run_id) for t in OUTPUTS}
    stats, _ = consume(db, config, topic)
    assert stats.sessions == [] and stats.consumed == 0
    assert {t: stored(db, t, run_id) for t in OUTPUTS} == before


# ---------------------------------------------------------------- late data and risk

def test_late_bars_are_not_applied_and_stale_names_are_not_traded(db):
    config = with_stream(consumer_group="late", partitions=1)      # one partition: "late" is unambiguous
    stats, _ = consume(db, config, topic_with(db, config, Chaos(late=4, seed=11)))
    run_id = run_of(db, config)
    late = db.execute("SELECT instrument_id, trade_date FROM stream_event WHERE run_id = %s AND event_type = 'late'",
                      (run_id,)).fetchall()
    assert len(late) == 4
    for iid, d in late:   # never stored, so the session ran without it
        assert live.stored_bar(db, run_id, iid, d) is None

    rejected = db.execute(
        "SELECT instrument_id, decision_date, current_weight, reject_reasons FROM order_intent "
        "WHERE run_id = %s AND status = 'rejected'", (run_id,)).fetchall()
    reasons = [r.split(":")[0] for *_, rs in rejected for r in rs]
    assert "stale_data" in reasons
    # A stale name keeps its old weight; if that pushes the book over 100%, the gross cap
    # rejects that session's buys too. Nothing else may reject on clean data.
    assert set(reasons) <= {"stale_data", "gross_cap"}
    for iid, d, current, _ in rejected:   # a rejected name keeps what it held
        held = db.execute("SELECT weight FROM position WHERE run_id = %s AND decision_date = %s "
                          "AND instrument_id = %s", (run_id, d, iid)).fetchone()
        assert (held[0] if held else 0.0) == current
    assert db.execute("SELECT count(*) FROM risk_breach WHERE run_id = %s AND check_name = 'stale_data'",
                      (run_id,)).fetchone()[0] == reasons.count("stale_data")
    assert db.execute("SELECT max(gross_exposure) FROM portfolio_daily WHERE run_id = %s",
                      (run_id,)).fetchone()[0] <= 1.0 + 1e-12      # the cap held


def test_per_name_cap_rejections_are_logged_with_the_limit(db):
    # The engine sizes up to 50% here; the risk limit is tighter, so some targets breach it.
    config = with_risk(with_stream(consumer_group="cap"), per_name_cap=0.34)
    consume(db, config, topic_with(db, config, Chaos()))
    run_id = run_of(db, config)
    rows = db.execute("SELECT limit_value, observed_value, reason FROM risk_breach "
                      "WHERE run_id = %s AND check_name = 'per_name_cap'", (run_id,)).fetchall()
    assert rows and all(lim == 0.34 and obs > 0.34 and "per_name_cap" in reason for lim, obs, reason in rows)
    rejected = db.execute("SELECT count(*) FROM order_intent WHERE run_id = %s AND status = 'rejected' "
                          "AND target_weight > 0.34", (run_id,)).fetchone()[0]
    assert rejected == len(rows)
    # No accepted order ever takes a name above the limit.
    assert db.execute("SELECT count(*) FROM order_intent WHERE run_id = %s AND status = 'accepted' "
                      "AND target_weight > 0.34", (run_id,)).fetchone()[0] == 0
