from datetime import date

import numpy as np
import pytest

from trendpipe.config import RiskConfig
from trendpipe.stream.assembler import SessionAssembler, Verdict
from trendpipe.stream.messages import Bar, Malformed, SessionEnd, decode, encode
from trendpipe.stream.risk import pre_trade

D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)


def bar(symbol, d, close=100.0):
    return Bar(symbol, d, close, close * 1.01, close * 0.99, close, close, close, 1000)


# ---------------------------------------------------------------- messages

def test_bars_round_trip_exactly():
    b = Bar("M&M", D1, (0.1 + 0.2) * 10_000, 3104.123456789012, 2999.5, 3001.25, 1234.5678901234567, 1235.0, 42)
    assert decode(encode(b)) == b
    assert decode(encode(SessionEnd(D1))) == SessionEnd(D1)


@pytest.mark.parametrize("raw", [
    b"", b"not json", b"[1,2]", b'{"type":"bar","trade_date":"2026-13-01"}',
    b'{"type":"tick","trade_date":"2026-12-01"}',
    b'{"type":"bar","trade_date":"2026-12-01","symbol":"X","open":1,"high":1,"low":1,"close":-1,"adj_open":1,"adj_close":1}',
    b'{"type":"bar","trade_date":"2026-12-01","symbol":"X","open":1,"high":0.9,"low":0.8,"close":1,"adj_open":1,"adj_close":1}',
    b'{"type":"bar","trade_date":"2026-12-01","symbol":"X","open":true,"high":1,"low":1,"close":1,"adj_open":1,"adj_close":1}',
    b'{"type":"bar","trade_date":"2026-12-01","open":1,"high":1,"low":1,"close":1,"adj_open":1,"adj_close":1}',
])
def test_bad_messages_are_malformed(raw):
    with pytest.raises(Malformed):
        decode(raw)


# ---------------------------------------------------------------- assembler

def test_session_closes_only_when_every_partition_has_passed_it():
    a = SessionAssembler([0, 1], last_closed=None)
    assert a.offer(0, 0, bar("A", D1)) is Verdict.ACCEPTED
    assert a.offer(1, 0, bar("B", D1)) is Verdict.ACCEPTED
    assert a.offer(0, 1, SessionEnd(D1)) is Verdict.MARKER
    assert a.ready() is None                       # partition 1 has not passed D1 yet
    a.offer(1, 1, SessionEnd(D1))
    assert a.ready() == D1
    assert [p.bar.symbol for p in a.take(D1)] == ["A", "B"]
    assert a.ready() is None
    assert a.commit_offsets() == {0: 2, 1: 2}


def test_commit_offset_stops_at_the_oldest_unapplied_message():
    a = SessionAssembler([0, 1], last_closed=None)
    a.offer(0, 0, bar("A", D1))
    a.offer(0, 1, bar("A", D2))                    # tomorrow's bar, already here
    a.offer(0, 2, SessionEnd(D1))
    a.offer(1, 0, SessionEnd(D1))
    a.take(a.ready())
    assert a.commit_offsets() == {0: 1, 1: 1}       # resume at the D2 bar: it is not applied yet


def test_out_of_order_duplicate_and_closed_bars():
    a = SessionAssembler([0], last_closed=D1)
    assert a.offer(0, 0, bar("A", D3)) is Verdict.ACCEPTED
    assert a.offer(0, 1, bar("B", D2)) is Verdict.OUT_OF_ORDER     # older than a bar already seen
    assert a.offer(0, 2, bar("B", D2, close=101)) is Verdict.DUPLICATE
    assert a.buffered(D2, "B").close == 100                          # the first one is kept
    assert a.offer(0, 3, bar("C", D1)) is Verdict.CLOSED
    assert a.offer(0, 4, SessionEnd(D1)) is Verdict.OLD_MARKER
    a.offer(0, 5, SessionEnd(D3))
    assert a.ready() == D2 and [p.bar.symbol for p in a.take(D2)] == ["B"]
    assert a.ready() == D3


def test_a_session_with_a_marker_but_no_bars_still_closes():
    a = SessionAssembler([0], last_closed=None)
    a.offer(0, 0, SessionEnd(D1))
    assert a.ready() == D1 and a.take(D1) == []


# ---------------------------------------------------------------- risk

LIMITS = RiskConfig(per_name_cap=0.10, gross_cap=1.0, max_bar_age_sessions=0)
NAMES = ["A", "B", "C"]


def test_clean_rebalance_is_accepted():
    r = pre_trade(np.array([0.05, 0.10, 0.0]), np.array([0.06, 0.08, 0.0]), np.zeros(3), LIMITS, NAMES)
    assert [(o.index, o.side, o.accepted) for o in r.orders] == [(0, "BUY", True), (1, "SELL", True)]
    assert r.positions.tolist() == [0.06, 0.08, 0.0] and r.breaches == []


def test_per_name_cap_breach_is_rejected_and_logged():
    r = pre_trade(np.array([0.05, 0.0, 0.0]), np.array([0.12, 0.0, 0.0]), np.zeros(3), LIMITS, NAMES)
    (o,) = r.orders
    assert not o.accepted and o.reasons[0].startswith("per_name_cap: A target 12.00% > limit 10.00%")
    assert r.positions[0] == 0.05
    assert [(b.check, b.limit, b.observed) for b in r.breaches] == [("per_name_cap", 0.10, 0.12)]


def test_stale_data_blocks_trading_in_both_directions():
    r = pre_trade(np.array([0.05, 0.08, 0.0]), np.array([0.07, 0.02, 0.0]), np.array([2.0, 1.0, 0.0]), LIMITS, NAMES)
    assert all(not o.accepted and "stale_data" in o.reasons[0] for o in r.orders)
    assert r.positions.tolist() == [0.05, 0.08, 0.0]


def test_gross_cap_rejects_the_buys():
    limits = RiskConfig(per_name_cap=1.0, gross_cap=1.0, max_bar_age_sessions=0)
    r = pre_trade(np.array([0.5, 0.4, 0.1]), np.array([0.6, 0.45, 0.0]), np.zeros(3), limits, NAMES)
    accepted = {NAMES[o.index]: o.accepted for o in r.orders}
    assert accepted == {"A": False, "B": False, "C": True}          # the sell still goes through
    assert r.positions.tolist() == [0.5, 0.4, 0.0]
    assert any(b.check == "gross_cap" and b.index is None and b.observed == pytest.approx(1.05) for b in r.breaches)
