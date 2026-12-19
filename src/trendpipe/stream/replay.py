"""Replay producer: publish stored daily bars to the bars topic, session by session, at a
chosen speed, optionally with chaos.

For each session it sends every bar (keyed by symbol), then a session_end marker on
every partition. The bars come from the clean layer, already adjusted. A live feed would
send as-traded prices and need Part A's corporate-action handling; see docs/streaming.md.

Chaos (seeded, so a run can be repeated exactly):
  duplicates  each bar is sent a second time with this probability: right away, or after
              its session has closed
  shuffle     bars of a session go out in random order
  early       this fraction of the next session's bars go out before today's marker
              (out of order across sessions)
  late        this many bars are held back and sent after the *next* session's markers
              (the session closes without them)
  malformed   this many garbage messages
duplicates, shuffle, early and malformed must not change any stored result; late bars do.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date

import psycopg

from trendpipe.config import AppConfig
from trendpipe.engine import store as engine_store
from trendpipe.stream.messages import Bar, SessionEnd, encode, partition_for
from trendpipe.stream.transport import Sink

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Chaos:
    duplicates: float = 0.0
    shuffle: bool = False
    early: float = 0.0
    late: int = 0
    malformed: int = 0
    seed: int = 11

    @classmethod
    def demo(cls) -> Chaos:
        """Everything that must be harmless: the stored result has to equal the batch."""
        return cls(duplicates=0.05, shuffle=True, early=0.03, late=0, malformed=2)


@dataclass
class ReplayStats:
    sessions: int = 0
    bars: int = 0
    duplicates: int = 0
    early: int = 0
    late: int = 0
    malformed: int = 0


def load_sessions(conn: psycopg.Connection, config: AppConfig, start: date, end: date) -> list[tuple[date, list[Bar]]]:
    uni = engine_store.current_universe(conn, config.universe.index_code, config.universe.benchmark)
    rows = conn.execute(
        "SELECT i.symbol, b.trade_date, b.open, b.high, b.low, b.close, b.adj_open, b.adj_close, b.volume "
        "FROM bar_daily b JOIN instrument i USING (instrument_id) "
        "WHERE b.instrument_id = ANY(%s) AND b.trade_date BETWEEN %s AND %s ORDER BY b.trade_date, i.symbol",
        (uni.instrument_ids + [uni.benchmark_id], start, end)).fetchall()
    sessions: dict[date, list[Bar]] = {}
    for sym, d, o, h, l, c, ao, ac, v in rows:
        sessions.setdefault(d, []).append(Bar(sym, d, o, h, l, c, ao, ac, v))
    return sorted(sessions.items())


def replay(sink: Sink, sessions: list[tuple[date, list[Bar]]], *, topic: str, partitions: int,
           speed: float = 0.0, chaos: Chaos = Chaos(), sleep: Callable[[float], None] = time.sleep) -> ReplayStats:
    rng = random.Random(chaos.seed)
    stats = ReplayStats()
    plan = [(d, list(bars)) for d, bars in sessions]

    # Pick the late bars up front: held back from their session, sent one session later.
    late_from: dict[int, list[Bar]] = {}
    candidates = [(i, b) for i, (_, bars) in enumerate(plan[:-1]) for b in bars]
    for i, b in rng.sample(candidates, min(chaos.late, len(candidates))):
        plan[i][1].remove(b)
        late_from.setdefault(i + 1, []).append(b)

    resend_after_close: list[Bar] = []
    malformed_at = set(rng.sample(range(len(plan)), min(chaos.malformed, len(plan))))

    def send_bar(b: Bar) -> None:
        sink.produce(topic, b.symbol, encode(b), partition_for(b.symbol, partitions))

    for i, (d, bars) in enumerate(plan):
        if chaos.shuffle:
            rng.shuffle(bars)
        outgoing = list(bars)
        if chaos.early and i + 1 < len(plan):
            # Some of tomorrow's bars are mixed in with today's: today's bars that follow
            # one on the same partition arrive out of order.
            nxt = plan[i + 1][1]
            for b in [b for b in nxt if rng.random() < chaos.early]:
                nxt.remove(b)
                outgoing.insert(rng.randrange(len(outgoing) + 1), b)
                stats.early += 1
        for b in outgoing:
            send_bar(b)
            stats.bars += 1
            if rng.random() < chaos.duplicates:
                stats.duplicates += 1
                if rng.random() < 0.5:
                    send_bar(b)                      # immediately: the session is still open
                else:
                    resend_after_close.append(b)     # after the marker: possibly closed by then
        if i in malformed_at:
            sink.produce(topic, "garbage", b'{"type": "bar", "symbol": "RELIANCE", "close": "oops"}',
                         partition_for("garbage", partitions))
            stats.malformed += 1
        for p in range(partitions):
            sink.produce(topic, f"session_end:{d}", encode(SessionEnd(d)), p)
        for b in resend_after_close:
            send_bar(b)
        resend_after_close = []
        for b in late_from.pop(i, []):               # held from the previous session
            send_bar(b)
            stats.late += 1
        stats.sessions += 1
        sink.flush(30)
        log.info("session replayed", extra={"trade_date": d.isoformat(), "bars": len(bars)})
        if speed > 0:
            sleep(1.0 / speed)
    return stats
