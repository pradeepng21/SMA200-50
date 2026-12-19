"""An in-memory Kafka: partitions are lists, consumption order is controlled, and a crash
can be injected at any message, so streaming behaviour is tested deterministically."""

from __future__ import annotations

import random

from trendpipe.stream.transport import Message


class Crash(BaseException):
    """Simulates the process being killed: not an Exception, so nothing catches it on the way out."""


class FakeTopicLog:
    def __init__(self, partitions: int) -> None:
        self.data: list[list[bytes | None]] = [[] for _ in range(partitions)]

    def append(self, partition: int, value: bytes | None) -> None:
        self.data[partition].append(value)


class FakeSink:
    """Producer side: bars go to a FakeTopicLog; anything else is recorded per topic."""

    def __init__(self, bars_topic: str | None = None, log: FakeTopicLog | None = None) -> None:
        self.bars_topic, self.log = bars_topic, log
        self.sent: dict[str, list[tuple[str, bytes]]] = {}
        self.fail_flush = False

    def produce(self, topic, key, value, partition=None):
        if self.log is not None and topic == self.bars_topic:
            self.log.append(partition, value)
        else:
            self.sent.setdefault(topic, []).append((key, value))

    def flush(self, timeout=10.0):
        if self.fail_flush:
            raise Crash("killed while publishing")
        return 0


class FakeConsumerLog:
    """Consumer side. Interleaves partitions pseudo-randomly (seeded), like a real broker
    would, and can crash after a given number of messages."""

    def __init__(self, topic_log: FakeTopicLog, seed: int = 0, crash_after: int | None = None) -> None:
        self.topic_log = topic_log
        self.rng = random.Random(seed)
        self.crash_after = crash_after
        self.delivered = 0
        self.positions: dict[int, int] = {}
        self.committed: dict[int, int] = {}

    def partitions(self):
        return list(range(len(self.topic_log.data)))

    def assign(self, offsets):
        self.positions = {p: (0 if o is None else o) for p, o in offsets.items()}

    def poll(self, timeout):
        ready = [p for p, pos in self.positions.items() if pos < len(self.topic_log.data[p])]
        if not ready:
            return None
        if self.crash_after is not None and self.delivered >= self.crash_after:
            raise Crash(f"killed after {self.delivered} messages")
        p = self.rng.choice(ready)
        off = self.positions[p]
        self.positions[p] += 1
        self.delivered += 1
        return Message(p, off, self.topic_log.data[p][off])

    def high_watermarks(self):
        return {p: len(v) for p, v in enumerate(self.topic_log.data)}

    def commit(self, offsets):
        self.committed.update(offsets)

    def close(self):
        pass
