"""Wire format of the bars topic, and its validation.

Two message types, JSON-encoded:

    {"type": "bar", "symbol": "RELIANCE", "trade_date": "2026-12-01", "open": ..., "high": ...,
     "low": ..., "close": ..., "adj_open": ..., "adj_close": ..., "volume": ...}
    {"type": "session_end", "trade_date": "2026-12-01"}

Bars are keyed by symbol, so one symbol always lands in the same partition and stays in
order. A session_end marker goes to *every* partition. A session is complete once every
partition has passed its marker: a watermark across partitions.

Floats travel as JSON numbers, which Python writes with repr and reads back exactly, so
a replayed bar is bit-identical to the stored one.
"""

from __future__ import annotations

import json
import math
import zlib
from dataclasses import asdict, dataclass
from datetime import date


class Malformed(ValueError):
    pass


@dataclass(frozen=True)
class Bar:
    symbol: str
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    adj_open: float
    adj_close: float
    volume: int | None


@dataclass(frozen=True)
class SessionEnd:
    trade_date: date


def partition_for(symbol: str, partitions: int) -> int:
    """Stable symbol-to-partition mapping, used by the producer and by tests."""
    return zlib.crc32(symbol.encode()) % partitions


def encode(msg: Bar | SessionEnd) -> bytes:
    if isinstance(msg, Bar):
        body = {"type": "bar", **asdict(msg), "trade_date": msg.trade_date.isoformat()}
    else:
        body = {"type": "session_end", "trade_date": msg.trade_date.isoformat()}
    return json.dumps(body, separators=(",", ":")).encode()


_PRICES = ("open", "high", "low", "close", "adj_open", "adj_close")


def decode(value: bytes | None) -> Bar | SessionEnd:
    """Parse and sanity-check one message. A Malformed message is logged and skipped."""
    if not value:
        raise Malformed("empty message")
    try:
        body = json.loads(value)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise Malformed(f"not JSON: {exc}") from exc
    if not isinstance(body, dict):
        raise Malformed("not a JSON object")
    try:
        d = date.fromisoformat(body["trade_date"])
    except (KeyError, TypeError, ValueError) as exc:
        raise Malformed(f"bad or missing trade_date: {body.get('trade_date')!r}") from exc

    kind = body.get("type")
    if kind == "session_end":
        return SessionEnd(d)
    if kind != "bar":
        raise Malformed(f"unknown message type {kind!r}")

    symbol = body.get("symbol")
    if not isinstance(symbol, str) or not symbol:
        raise Malformed("bar without a symbol")
    prices = {}
    for k in _PRICES:
        v = body.get(k)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v <= 0:
            raise Malformed(f"{symbol} {d}: {k} must be a positive number, got {v!r}")
        prices[k] = float(v)
    o, h, l, c = prices["open"], prices["high"], prices["low"], prices["close"]
    if not (l <= min(o, c) and max(o, c) <= h):
        raise Malformed(f"{symbol} {d}: low {l} / high {h} do not bracket open {o} and close {c}")
    volume = body.get("volume")
    if volume is not None and (not isinstance(volume, int) or isinstance(volume, bool) or volume < 0):
        raise Malformed(f"{symbol} {d}: bad volume {volume!r}")
    return Bar(symbol, d, volume=volume, **prices)
