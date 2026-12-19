"""The live run in the database: seeding, reading its bars, and applying one session.

apply_session() is the unit of crash safety. In ONE transaction it writes:
    the session's bars (stream_bar), signals, targets and P&L (the engine's step()),
    order intents, risk breaches and positions, the outbox messages, the stream_session
    row, and the Kafka offsets to resume from.
A crash before commit leaves no trace, and the session is replayed. A crash after commit
leaves offsets past it, so it is never applied twice; the stream_session primary key
would refuse a second attempt anyway.
"""

from __future__ import annotations

import json
import logging
import socket
from dataclasses import dataclass
from datetime import date, timedelta
from uuid import UUID

import numpy as np
import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from trendpipe.config import AppConfig
from trendpipe.engine import store as engine_store
from trendpipe.engine.runner import backtest, step
from trendpipe.stream.assembler import Pending
from trendpipe.stream.risk import RiskResult, pre_trade

log = logging.getLogger(__name__)


@dataclass
class LiveRun:
    run_id: UUID
    live_start: date
    end_date: date                  # last session applied with data: the engine's "previous"
    last_session: date              # last session closed, with or without data
    instrument_ids: list[int]       # the engine's column order
    bench_id: int
    symbols: dict[str, int]         # symbol -> instrument_id (universe + benchmark)

    @property
    def names(self) -> list[str]:
        by_id = {v: k for k, v in self.symbols.items()}
        return [by_id[i] for i in self.instrument_ids]


def _universe_symbols(conn, ids: list[int], bench_id: int) -> dict[str, int]:
    return dict(conn.execute("SELECT symbol, instrument_id FROM instrument WHERE instrument_id = ANY(%s)",
                             (ids + [bench_id],)).fetchall())


def find_live_run(conn: psycopg.Connection, config: AppConfig) -> LiveRun | None:
    row = conn.execute(
        "SELECT run_id, live_start, end_date, universe_snapshot_id, config_hash FROM strategy_run "
        "WHERE run_type = 'live_sim' AND status = 'running' AND consumer_group = %s",
        (config.stream.consumer_group,)).fetchone()
    if row is None:
        return None
    run_id, live_start, end_date, snapshot_id, config_hash = row
    if config_hash != config.strategy.config_hash():
        raise RuntimeError(f"live run {run_id} uses a different strategy config; stop it before changing config")
    uni = engine_store.universe_of_snapshot(conn, snapshot_id, config.universe.benchmark)
    last = conn.execute("SELECT max(trade_date) FROM stream_session WHERE run_id = %s", (run_id,)).fetchone()[0]
    return LiveRun(run_id, live_start, end_date, max(filter(None, [last, end_date])), uni.instrument_ids,
                   uni.benchmark_id, _universe_symbols(conn, uni.instrument_ids, uni.benchmark_id))


def universe_symbols(conn: psycopg.Connection, config: AppConfig) -> dict[str, int]:
    uni = engine_store.current_universe(conn, config.universe.index_code, config.universe.benchmark)
    return _universe_symbols(conn, uni.instrument_ids, uni.benchmark_id)


def seed_live_run(conn: psycopg.Connection, config: AppConfig, live_start: date) -> LiveRun:
    """Batch the history before the first streamed session, then keep the run open."""
    result = backtest(conn, config, until=live_start - timedelta(days=1), run_type="live_sim",
                      live=(config.stream.consumer_group, live_start))
    log.info("live run seeded", extra={"run_id": str(result.run_id), "live_start": live_start.isoformat(),
                                       "seeded_through": result.end.isoformat()})
    run = find_live_run(conn, config)
    assert run is not None
    return run


class StreamBars:
    """The live run's bars: the clean layer before live_start, the stream from then on."""

    def __init__(self, run_id: UUID, live_start: date) -> None:
        self.run_id, self.live_start = run_id, live_start

    _UNION = """
        SELECT trade_date, adj_open, adj_close FROM bar_daily
        WHERE instrument_id = i.id AND trade_date < %(live)s
        UNION ALL
        SELECT trade_date, adj_open, adj_close FROM stream_bar
        WHERE run_id = %(run)s AND instrument_id = i.id AND trade_date >= %(live)s AND trade_date <= %(through)s
    """

    def tails(self, conn, ids, through, n):
        rows = conn.execute(
            f"""SELECT i.id, b.trade_date, b.adj_open, b.adj_close
                FROM unnest(%(ids)s::int[]) AS i(id)
                CROSS JOIN LATERAL (SELECT * FROM ({self._UNION}) u ORDER BY trade_date DESC LIMIT %(n)s) b
                ORDER BY 1, 2""",
            {"ids": ids, "live": self.live_start, "run": self.run_id, "through": through, "n": n}).fetchall()
        return pd.DataFrame(rows, columns=["instrument_id", "trade_date", "adj_open", "adj_close"]).astype(
            {"adj_open": "float64", "adj_close": "float64"})

    def counts(self, conn, ids, through):
        rows = conn.execute(
            f"""SELECT i.id, (SELECT count(*) FROM ({self._UNION}) u)
                FROM unnest(%(ids)s::int[]) AS i(id)""",
            {"ids": ids, "live": self.live_start, "run": self.run_id, "through": through}).fetchall()
        return {i: c for i, c in rows if c}


def executed_weights(conn: psycopg.Connection, run: LiveRun):
    """Weights actually held after a decision: positions once live, targets in the seed."""
    def held(decision_date: date) -> np.ndarray:
        if decision_date >= run.live_start:
            return engine_store.weights_at(conn, run.run_id, "position", "weight", decision_date, run.instrument_ids)
        return engine_store.weights_at(conn, run.run_id, "target_weight", "target_weight", decision_date,
                                       run.instrument_ids)
    return held


@dataclass(frozen=True)
class SessionOutcome:
    trade_date: date
    status: str
    bars: int
    orders: int = 0
    rejected: int = 0


def apply_session(conn: psycopg.Connection, config: AppConfig, run: LiveRun, d: date, bars: list[Pending],
                  offsets: dict[int, int], deferred_events: list[tuple] | None = None) -> SessionOutcome:
    topic = config.stream.bars_topic
    with conn.transaction():
        for ev in deferred_events or []:
            log_event(conn, run.run_id, topic, *ev)
        _insert_stream_bars(conn, run, bars, topic)
        universe = set(run.instrument_ids)
        has_data = any(run.symbols[p.bar.symbol] in universe for p in bars)
        if not has_data:
            outcome = SessionOutcome(d, "empty", len(bars))
        else:
            held = executed_weights(conn, run)
            result = step(conn, config, run.run_id, run.instrument_ids, run.bench_id, run.end_date, d,
                          bars=StreamBars(run.run_id, run.live_start), executed=held)
            current = held(run.end_date)
            target = result.target[-1]
            has = result.panel.has_bar
            last_row = np.array([np.flatnonzero(has[:, j])[-1] if has[:, j].any() else -1
                                 for j in range(has.shape[1])])
            age = np.where(last_row >= 0, (len(result.panel.dates) - 1) - last_row, np.inf).astype(float)
            risk = pre_trade(current, target, age, config.risk, run.names)
            _write_orders(conn, config, run, d, risk)
            conn.execute("UPDATE strategy_run SET end_date = %s WHERE run_id = %s", (d, run.run_id))
            rejected = sum(1 for o in risk.orders if not o.accepted)
            outcome = SessionOutcome(d, "applied", len(bars), len(risk.orders), rejected)
        conn.execute(
            "INSERT INTO stream_session (run_id, trade_date, status, bars, orders, rejected) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (run.run_id, d, outcome.status, outcome.bars, outcome.orders, outcome.rejected))
        store_offsets(conn, run.run_id, topic, offsets)
    if outcome.status == "applied":
        run.end_date = d
    run.last_session = d
    return outcome


def _insert_stream_bars(conn, run: LiveRun, bars: list[Pending], topic: str) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO stream_bar (run_id, instrument_id, trade_date, open, high, low, close, adj_open, adj_close, "
            "volume, topic, partition, kafka_offset) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (run_id, instrument_id, trade_date) DO NOTHING",
            [(run.run_id, run.symbols[p.bar.symbol], p.bar.trade_date, p.bar.open, p.bar.high, p.bar.low,
              p.bar.close, p.bar.adj_open, p.bar.adj_close, p.bar.volume, topic, p.partition, p.offset)
             for p in bars])


def _write_orders(conn, config: AppConfig, run: LiveRun, d: date, risk: RiskResult) -> None:
    ids, names = run.instrument_ids, run.names
    orders_topic = config.stream.orders_topic
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO order_intent (run_id, decision_date, instrument_id, execution_date, side, current_weight, "
            "target_weight, delta_weight, status, reject_reasons) VALUES (%s, %s, %s, NULL, %s, %s, %s, %s, %s, %s)",
            [(run.run_id, d, ids[o.index], o.side, o.current, o.target, o.delta,
              "accepted" if o.accepted else "rejected", list(o.reasons) or None) for o in risk.orders])
        cur.executemany(
            "INSERT INTO risk_breach (run_id, decision_date, check_name, instrument_id, limit_value, observed_value, "
            "reason) VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            [(run.run_id, d, b.check, ids[b.index] if b.index is not None else None, b.limit,
              b.observed if np.isfinite(b.observed) else None, b.reason) for b in risk.breaches])
        held = np.flatnonzero(risk.positions > 0)
        cur.executemany(
            "INSERT INTO position (run_id, decision_date, instrument_id, weight) VALUES (%s, %s, %s, %s)",
            [(run.run_id, d, ids[j], float(risk.positions[j])) for j in held])
        outbox = [(f"{run.run_id}:{d}:{names[o.index]}", {
            "type": "order_intent", "run_id": str(run.run_id), "decision_date": d.isoformat(),
            "execute_at": "next_open", "symbol": names[o.index], "side": o.side, "current_weight": o.current,
            "target_weight": o.target, "delta_weight": o.delta,
            "status": "accepted" if o.accepted else "rejected", "reject_reasons": list(o.reasons)})
            for o in risk.orders]
        outbox.append((f"{run.run_id}:{d}:positions", {
            "type": "target_positions", "run_id": str(run.run_id), "decision_date": d.isoformat(),
            "positions": {names[j]: float(risk.positions[j]) for j in held},
            "gross_exposure": float(risk.positions.sum())}))
        cur.executemany(
            "INSERT INTO outbox (run_id, topic, msg_key, payload) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (run_id, topic, msg_key) DO NOTHING",
            [(run.run_id, orders_topic, k, Jsonb(v)) for k, v in outbox])


def log_event(conn, run_id: UUID, topic: str, partition: int, offset: int, event_type: str,
              instrument_id: int | None, d: date | None, payload: dict | None, detail: str) -> None:
    conn.execute(
        "INSERT INTO stream_event (run_id, topic, partition, kafka_offset, event_type, instrument_id, trade_date, "
        "payload, detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        (run_id, topic, partition, offset, event_type, instrument_id, d, Jsonb(payload) if payload else None, detail))


def stored_bar(conn, run_id: UUID, instrument_id: int, d: date) -> tuple | None:
    return conn.execute(
        "SELECT open, high, low, close, adj_open, adj_close, volume FROM stream_bar "
        "WHERE run_id = %s AND instrument_id = %s AND trade_date = %s", (run_id, instrument_id, d)).fetchone()


def store_offsets(conn, run_id: UUID, topic: str, offsets: dict[int, int]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO consumer_offset (run_id, topic, partition, next_offset) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (run_id, topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset, "
            "updated_at = now()", [(run_id, topic, p, o) for p, o in offsets.items()])


def read_offsets(conn, run_id: UUID, topic: str) -> dict[int, int]:
    return dict(conn.execute("SELECT partition, next_offset FROM consumer_offset WHERE run_id = %s AND topic = %s",
                             (run_id, topic)).fetchall())


def pending_outbox(conn, run_id: UUID, limit: int = 5000) -> list[tuple[int, str, str, dict]]:
    return conn.execute("SELECT outbox_id, topic, msg_key, payload FROM outbox WHERE run_id = %s "
                        "AND published_at IS NULL ORDER BY outbox_id LIMIT %s", (run_id, limit)).fetchall()


def mark_published(conn, ids: list[int]) -> None:
    if ids:
        conn.execute("UPDATE outbox SET published_at = now() WHERE outbox_id = ANY(%s)", (ids,))


def heartbeat(conn, group: str, run: LiveRun | None, lag: int | None, consumed: int) -> None:
    conn.execute(
        "INSERT INTO consumer_heartbeat (consumer_group, run_id, last_session, lag, messages_consumed, host, updated_at) "
        "VALUES (%s, %s, %s, %s, %s, %s, now()) ON CONFLICT (consumer_group) DO UPDATE SET run_id = EXCLUDED.run_id, "
        "last_session = EXCLUDED.last_session, lag = EXCLUDED.lag, messages_consumed = EXCLUDED.messages_consumed, "
        "host = EXCLUDED.host, updated_at = now()",
        (group, run.run_id if run else None, run.last_session if run else None, lag, consumed, socket.gethostname()))


def payload_dict(raw: bytes | None) -> dict | None:
    try:
        body = json.loads(raw) if raw else None
        return body if isinstance(body, dict) else {"raw": str(body)[:500]}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"raw": (raw or b"")[:500].decode("utf-8", "replace")}
