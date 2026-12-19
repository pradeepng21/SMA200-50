"""Kafka behind two small interfaces, so the consumer logic can run against an in-memory
log in tests (deterministic interleavings, crashes at any message).

The consumer assigns partitions itself, at offsets read from PostgreSQL. Kafka's consumer
group offsets are committed only as a courtesy for monitoring tools such as `rpk group
describe`: the database is the source of truth.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Protocol

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Message:
    partition: int
    offset: int
    value: bytes | None


class MessageLog(Protocol):
    def partitions(self) -> list[int]: ...
    def assign(self, offsets: dict[int, int | None]) -> None: ...       # None: from the beginning
    def poll(self, timeout: float) -> Message | None: ...
    def high_watermarks(self) -> dict[int, int]: ...
    def commit(self, offsets: dict[int, int]) -> None: ...
    def close(self) -> None: ...


class Sink(Protocol):
    def produce(self, topic: str, key: str, value: bytes, partition: int | None = None) -> None: ...
    def flush(self, timeout: float = 10.0) -> int: ...                     # messages still undelivered


def ensure_topics(bootstrap: str, topics: dict[str, int], *, recreate: tuple[str, ...] = ()) -> None:
    """Create topics with the given partition counts if missing; delete and recreate the
    ones in `recreate` (used to start a demo replay from a clean topic)."""
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if recreate:
        for name, fut in admin.delete_topics(list(recreate), operation_timeout=15).items():
            try:
                fut.result()
            except KafkaException as exc:
                if "UNKNOWN_TOPIC" not in str(exc):
                    raise
        _wait_absent(admin, recreate)
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(name, num_partitions=n, replication_factor=1) for name, n in topics.items() if name not in existing]
    for name, fut in (admin.create_topics(new, operation_timeout=15).items() if new else []):
        try:
            fut.result()
            log.info("topic created", extra={"topic": name})
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def _wait_absent(admin, names, tries: int = 50) -> None:
    import time

    for _ in range(tries):
        if not set(names) & set(admin.list_topics(timeout=5).topics):
            return
        time.sleep(0.2)


class KafkaLog:
    def __init__(self, bootstrap: str, topic: str, group: str) -> None:
        from confluent_kafka import Consumer

        self.topic = topic
        self._assigned: list[int] = []
        self._consumer = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "enable.partition.eof": False,
        })

    def partitions(self) -> list[int]:
        meta = self._consumer.list_topics(self.topic, timeout=10).topics.get(self.topic)
        if meta is None or meta.error is not None or not meta.partitions:
            raise RuntimeError(f"topic {self.topic} is not available")
        return sorted(meta.partitions)

    def assign(self, offsets: dict[int, int | None]) -> None:
        from confluent_kafka import OFFSET_BEGINNING, TopicPartition

        self._assigned = sorted(offsets)
        self._consumer.assign([TopicPartition(self.topic, p, OFFSET_BEGINNING if o is None else o)
                               for p, o in offsets.items()])

    def poll(self, timeout: float) -> Message | None:
        msg = self._consumer.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            log.warning("kafka error", extra={"error": str(msg.error())})
            return None
        return Message(msg.partition(), msg.offset(), msg.value())

    def high_watermarks(self) -> dict[int, int]:
        """End offsets of the assigned partitions. Every fetch response carries them, so the
        cached value is fresh while consuming and costs nothing. Asking the broker
        (cached=False) took about 1.7 s per call for 3 partitions in Docker, so it is only
        a fallback for a partition with no fetch yet."""
        from confluent_kafka import TopicPartition

        out = {}
        for p in self._assigned:
            tp = TopicPartition(self.topic, p)
            _, high = self._consumer.get_watermark_offsets(tp, cached=True)
            if high is None or high < 0:
                _, high = self._consumer.get_watermark_offsets(tp, timeout=2, cached=False)
            out[p] = high
        return out

    def commit(self, offsets: dict[int, int]) -> None:
        from confluent_kafka import KafkaException, TopicPartition

        try:
            self._consumer.commit(offsets=[TopicPartition(self.topic, p, o) for p, o in offsets.items()],
                                  asynchronous=True)
        except KafkaException as exc:   # monitoring only; the database holds the real offsets
            log.warning("kafka offset commit failed", extra={"error": str(exc)})

    def close(self) -> None:
        self._consumer.close()


class KafkaSink:
    def __init__(self, bootstrap: str) -> None:
        from confluent_kafka import Producer

        self._producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,   # no duplicates from producer retries
            "acks": "all",
            "linger.ms": 5,
        })

    def produce(self, topic: str, key: str, value: bytes, partition: int | None = None) -> None:
        kwargs = {"partition": partition} if partition is not None else {}
        while True:
            try:
                self._producer.produce(topic, key=key.encode(), value=value, **kwargs)
                break
            except BufferError:            # local queue full: let it drain
                self._producer.poll(0.1)
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> int:
        return self._producer.flush(timeout)
