"""The strategy consumer: bars topic in, targets and order intents out.

On start it finds its live run (by consumer group) and resumes at the offsets stored with
that run's last applied session. With no run yet, it reads from the beginning, and the
first session to close becomes the run's live start (history before it is batch-seeded).

It keeps no state that the database doesn't. Killing it at any instant and starting it
again gives the same stored positions and P&L as never stopping.
"""

from __future__ import annotations

import json
import logging
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass, field

import psycopg

from trendpipe.config import AppConfig
from trendpipe.stream import live
from trendpipe.stream.assembler import SessionAssembler, Verdict
from trendpipe.stream.messages import Bar, Malformed, decode
from trendpipe.stream.transport import MessageLog, Sink

log = logging.getLogger(__name__)


@dataclass
class ConsumerStats:
    consumed: int = 0
    sessions: list = field(default_factory=list)
    events: dict = field(default_factory=dict)
    published: int = 0


class LiveConsumer:
    def __init__(self, conn: psycopg.Connection, config: AppConfig, source: MessageLog, sink: Sink, *,
                 clock: Callable[[], float] = time.monotonic, heartbeat_every: float = 5.0) -> None:
        self.conn, self.config, self.source, self.sink = conn, config, source, sink
        self.topic = config.stream.bars_topic
        self.clock = clock
        self.heartbeat_every = heartbeat_every
        self.stats = ConsumerStats()
        self.run: live.LiveRun | None = None
        self._deferred: list[tuple] = []        # events seen before the run exists
        self._stop = False

    def stop(self, *_: object) -> None:
        self._stop = True

    def install_signal_handlers(self) -> None:
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)

    # ---------------------------------------------------------------- main loop

    def run_forever(self, *, idle_exit_seconds: float | None = None, max_messages: int | None = None) -> ConsumerStats:
        self.run = live.find_live_run(self.conn, self.config)
        offsets = live.read_offsets(self.conn, self.run.run_id, self.topic) if self.run else {}
        partitions = self.source.partitions()
        self.source.assign({p: offsets.get(p) for p in partitions})
        self.symbols = self.run.symbols if self.run else live.universe_symbols(self.conn, self.config)
        self.assembler = SessionAssembler(partitions, self.run.last_session if self.run else None, offsets)
        log.info("consumer started", extra={
            "run_id": str(self.run.run_id) if self.run else None, "resume_offsets": offsets,
            "last_session": self.run.last_session.isoformat() if self.run else None})
        self._publish_outbox()

        last_message = last_beat = self.clock()
        while not self._stop:
            msg = self.source.poll(0.5)
            now = self.clock()
            if now - last_beat >= self.heartbeat_every:
                self._heartbeat()
                last_beat = now
            if msg is None:
                if idle_exit_seconds is not None and now - last_message >= idle_exit_seconds:
                    break
                continue
            last_message = now
            self.stats.consumed += 1
            self._handle(msg.partition, msg.offset, msg.value)
            while (d := self.assembler.ready()) is not None:
                self._close_session(d)
            if max_messages is not None and self.stats.consumed >= max_messages:
                break
        self._heartbeat()
        return self.stats

    # ---------------------------------------------------------------- messages

    def _event(self, partition: int, offset: int, kind: str, instrument_id: int | None, d, raw: bytes | None,
               detail: str) -> None:
        self.stats.events[kind] = self.stats.events.get(kind, 0) + 1
        ev = (partition, offset, kind, instrument_id, d, live.payload_dict(raw), detail)
        if self.run is None:
            self._deferred.append(ev)
        else:
            live.log_event(self.conn, self.run.run_id, self.topic, *ev)

    def _handle(self, partition: int, offset: int, raw: bytes | None) -> None:
        try:
            msg = decode(raw)
        except Malformed as exc:
            self._event(partition, offset, "malformed", None, None, raw, str(exc))
            return
        if isinstance(msg, Bar) and msg.symbol not in self.symbols:
            self._event(partition, offset, "malformed", None, msg.trade_date, raw,
                        f"unknown symbol {msg.symbol!r}: not in the universe or benchmarks")
            return
        verdict = self.assembler.offer(partition, offset, msg)
        if not isinstance(msg, Bar):
            return
        iid = self.symbols[msg.symbol]
        if verdict is Verdict.DUPLICATE:
            first = self.assembler.buffered(msg.trade_date, msg.symbol)
            same = first == msg
            self._event(partition, offset, "duplicate", iid, msg.trade_date, raw,
                        "same bar delivered again; ignored" if same
                        else "second, different bar for an open session; the first is kept")
        elif verdict is Verdict.OUT_OF_ORDER:
            self._event(partition, offset, "out_of_order", iid, msg.trade_date, raw,
                        "arrived after a newer bar on its partition; buffered and applied in order")
        elif verdict is Verdict.CLOSED:
            stored = live.stored_bar(self.conn, self.run.run_id, iid, msg.trade_date) if self.run else None
            same = stored is not None and tuple(stored) == (msg.open, msg.high, msg.low, msg.close, msg.adj_open,
                                                            msg.adj_close, msg.volume)
            if same:
                self._event(partition, offset, "duplicate", iid, msg.trade_date, raw,
                            "re-delivery of a bar already applied; ignored")
            else:
                self._event(partition, offset, "late", iid, msg.trade_date, raw,
                            "arrived after its session closed; not applied (history is never rewritten)")

    # ---------------------------------------------------------------- sessions

    def _close_session(self, d) -> None:
        if self.run is None:
            self.run = live.seed_live_run(self.conn, self.config, d)
            self.symbols = self.run.symbols
        t0 = time.perf_counter()
        bars = self.assembler.take(d)
        outcome = live.apply_session(self.conn, self.config, self.run, d, bars, self.assembler.commit_offsets(),
                                     self._deferred)
        self._deferred = []
        self.stats.sessions.append(outcome)
        self.source.commit(self.assembler.commit_offsets())
        t1 = time.perf_counter()
        self._publish_outbox()
        t2 = time.perf_counter()
        self._heartbeat()
        log.info("session applied", extra={
            "trade_date": d.isoformat(), "status": outcome.status, "bars": outcome.bars, "orders": outcome.orders,
            "rejected": outcome.rejected, "apply_ms": round((t1 - t0) * 1000), "publish_ms": round((t2 - t1) * 1000),
            "heartbeat_ms": round((time.perf_counter() - t2) * 1000)})

    def _publish_outbox(self) -> None:
        """Send what is committed but not yet published. Runs after every session and on
        start, which is what makes a crash between commit and publish harmless."""
        if self.run is None:
            return
        while rows := live.pending_outbox(self.conn, self.run.run_id):
            for _, topic, key, payload in rows:
                self.sink.produce(topic, key, json.dumps(payload, separators=(",", ":")).encode())
            if self.sink.flush(30) > 0:
                log.warning("outbox publish incomplete; will retry")
                return
            live.mark_published(self.conn, [r[0] for r in rows])
            self.stats.published += len(rows)

    def _heartbeat(self) -> None:
        lag = None
        try:
            highs = self.source.high_watermarks()
            committed = self.assembler.commit_offsets()
            lag = sum(max(0, h - committed.get(p, 0)) for p, h in highs.items())
        except Exception as exc:  # noqa: BLE001 - lag is best effort
            log.warning("could not read high watermarks", extra={"error": str(exc)})
        live.heartbeat(self.conn, self.config.stream.consumer_group, self.run, lag, self.stats.consumed)
