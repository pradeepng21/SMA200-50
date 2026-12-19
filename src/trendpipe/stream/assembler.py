"""Turning a stream of messages into complete sessions. Pure logic: no Kafka, no database.

Rules:
  * A session closes when every partition has delivered a session_end marker for it or a
    later one. Sessions close in date order.
  * Bars for a closed session are not applied (CLOSED). The consumer then decides from
    the database whether it is a harmless re-delivery (duplicate) or a genuinely late bar.
  * A second bar for the same symbol and open session is a DUPLICATE. The first is kept.
  * A bar older than the newest one already seen on its partition is OUT_OF_ORDER. It is
    still accepted: order only matters at session close.

Offsets: the safe position to commit for a partition is the oldest message it has that
is not applied yet (the low watermark), or the next unread offset if nothing is pending.
After a restart, everything from there is read again; anything already applied is
recognised by its key and skipped.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from enum import Enum

from trendpipe.stream.messages import Bar, SessionEnd


class Verdict(Enum):
    ACCEPTED = "accepted"
    OUT_OF_ORDER = "out_of_order"
    DUPLICATE = "duplicate"
    CLOSED = "closed"            # its session has already been applied
    MARKER = "marker"
    OLD_MARKER = "old_marker"    # a marker for a session that is already closed


@dataclass(frozen=True)
class Pending:
    bar: Bar
    partition: int
    offset: int


class SessionAssembler:
    def __init__(self, partitions: Iterable[int], last_closed: date | None,
                 next_offsets: dict[int, int] | None = None) -> None:
        self.partitions = sorted(partitions)
        self.last_closed = last_closed
        self._next = dict(next_offsets or {})                       # partition -> next unread offset
        self._bars: dict[date, dict[str, Pending]] = {}
        self._marker_dates: set[date] = set()
        self._marker_high: dict[int, date] = {}                     # newest marker seen per partition
        self._newest_bar: dict[int, date] = {}
        self._pending: dict[int, list[tuple[int, date]]] = {p: [] for p in self.partitions}

    # ---------------------------------------------------------------- input

    def offer(self, partition: int, offset: int, msg: Bar | SessionEnd) -> Verdict:
        self._next[partition] = offset + 1
        d = msg.trade_date
        closed = self.last_closed is not None and d <= self.last_closed
        if isinstance(msg, SessionEnd):
            if closed:
                return Verdict.OLD_MARKER
            self._marker_dates.add(d)
            if partition not in self._marker_high or d > self._marker_high[partition]:
                self._marker_high[partition] = d
            self._pending[partition].append((offset, d))
            return Verdict.MARKER
        if closed:
            return Verdict.CLOSED
        session = self._bars.setdefault(d, {})
        if msg.symbol in session:
            return Verdict.DUPLICATE
        late_in_partition = partition in self._newest_bar and d < self._newest_bar[partition]
        if not late_in_partition:
            self._newest_bar[partition] = d
        session[msg.symbol] = Pending(msg, partition, offset)
        self._pending[partition].append((offset, d))
        return Verdict.OUT_OF_ORDER if late_in_partition else Verdict.ACCEPTED

    def buffered(self, d: date, symbol: str) -> Bar | None:
        p = self._bars.get(d, {}).get(symbol)
        return p.bar if p else None

    # ---------------------------------------------------------------- output

    def ready(self) -> date | None:
        """The next session that every partition has passed, if any."""
        if any(p not in self._marker_high for p in self.partitions):
            return None
        horizon = min(self._marker_high[p] for p in self.partitions)
        candidates = [d for d in set(self._bars) | self._marker_dates
                      if (self.last_closed is None or d > self.last_closed) and d <= horizon]
        return min(candidates) if candidates else None

    def take(self, d: date) -> list[Pending]:
        """Remove session d (and anything older) and return its bars."""
        bars = list(self._bars.pop(d, {}).values())
        for old in [x for x in self._bars if x < d]:
            bars += self._bars.pop(old).values()        # cannot happen when closing in order; kept for safety
        self._marker_dates = {x for x in self._marker_dates if x > d}
        for p in self.partitions:
            self._pending[p] = [(o, x) for o, x in self._pending[p] if x > d]
        self.last_closed = d
        return sorted(bars, key=lambda b: (b.partition, b.offset))

    def commit_offsets(self) -> dict[int, int]:
        """Next offset to resume from, per partition that has been read."""
        out = {}
        for p in self.partitions:
            if self._pending[p]:
                out[p] = min(o for o, _ in self._pending[p])
            elif p in self._next:
                out[p] = self._next[p]
        return out
