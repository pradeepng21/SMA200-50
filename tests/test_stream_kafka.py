"""End to end through a real broker (Redpanda): KafkaSink -> topic -> KafkaLog -> consumer.

Needs KAFKA_BOOTSTRAP_SERVERS (default localhost:19092, the compose broker) and the test
database. Skipped when the broker is unreachable, unless REQUIRE_KAFKA=1. Uses fresh
topic names, so it never touches the demo topics.
"""

import os
import uuid

import pytest

from tests.test_stream_consumer import CONFIG, LIVE_DAYS, SESS, db  # noqa: F401  (db is a fixture)
from trendpipe.compare import compare_runs
from trendpipe.engine.runner import backtest
from trendpipe.stream import live
from trendpipe.stream.consumer import LiveConsumer
from trendpipe.stream.replay import Chaos, load_sessions, replay

pytestmark = [pytest.mark.db, pytest.mark.kafka]
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")


@pytest.fixture
def broker():
    try:
        from confluent_kafka.admin import AdminClient
        AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 3000}).list_topics(timeout=3)
    except Exception as exc:  # noqa: BLE001
        if os.environ.get("REQUIRE_KAFKA") == "1":
            pytest.fail(f"Kafka required but unreachable at {BOOTSTRAP}: {exc}")
        pytest.skip(f"Kafka unreachable at {BOOTSTRAP}")
    return BOOTSTRAP


def test_replay_through_redpanda_matches_the_batch(db, broker):  # noqa: F811
    from trendpipe.stream.transport import KafkaLog, KafkaSink, ensure_topics

    tag = uuid.uuid4().hex[:8]
    config = CONFIG.model_copy(update={"stream": CONFIG.stream.model_copy(update={
        "bars_topic": f"test.bars.{tag}", "orders_topic": f"test.orders.{tag}", "consumer_group": f"test-{tag}"})})
    s = config.stream
    ensure_topics(broker, {s.bars_topic: s.partitions, s.orders_topic: 1})
    try:
        sessions = load_sessions(db, config, SESS[-LIVE_DAYS], SESS[-1])
        replay(KafkaSink(broker), sessions, topic=s.bars_topic, partitions=s.partitions, chaos=Chaos.demo())

        source = KafkaLog(broker, s.bars_topic, s.consumer_group)
        try:
            stats = LiveConsumer(db, config, source, KafkaSink(broker)).run_forever(idle_exit_seconds=5)
        finally:
            source.close()
        assert len(stats.sessions) == LIVE_DAYS and stats.events.get("malformed") == 2

        run = live.find_live_run(db, config)
        batch = backtest(db, config)
        assert all(d.differing == 0 and d.rows_a == d.rows_b for d in compare_runs(db, str(run.run_id), str(batch.run_id)))

        # What reached the orders topic is exactly the outbox.
        from confluent_kafka import Consumer
        reader = Consumer({"bootstrap.servers": broker, "group.id": f"check-{tag}", "auto.offset.reset": "earliest"})
        reader.subscribe([s.orders_topic])
        keys = []
        for _ in range(200):
            m = reader.poll(0.5)
            if m is not None and not m.error():
                keys.append(m.key().decode())
            elif m is None and keys:
                break
        reader.close()
        outbox = [r[0] for r in db.execute("SELECT msg_key FROM outbox WHERE run_id = %s", (run.run_id,))]
        assert sorted(keys) == sorted(outbox)
    finally:
        from confluent_kafka.admin import AdminClient
        AdminClient({"bootstrap.servers": broker}).delete_topics([s.bars_topic, s.orders_topic])
