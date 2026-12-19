"""Pre-trade risk checks. Pure: weights in, decisions out.

An order intent is the change from the weight currently held to the new target, for one
name. Every intent passes three checks before it may be emitted:

  stale_data    the name has no bar within `max_bar_age_sessions` of the decision session.
                No trading on a stale price, in either direction.
  per_name_cap  the target weight is above the per-name limit.
  gross_cap     the book after the accepted trades would exceed gross exposure; then every
                buy is rejected (sells only reduce exposure).

A rejected intent keeps the current weight for that name, and its reasons are recorded.
Every breach is also returned with its limit and the value that broke it.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from trendpipe.config import RiskConfig

_EPS = 1e-12


@dataclass(frozen=True)
class Order:
    index: int                # position in the instrument vector
    current: float
    target: float
    accepted: bool
    reasons: tuple[str, ...] = ()

    @property
    def delta(self) -> float:
        return self.target - self.current

    @property
    def side(self) -> str:
        return "BUY" if self.delta > 0 else "SELL"


@dataclass(frozen=True)
class Breach:
    check: str
    index: int | None         # None for portfolio-level checks
    limit: float
    observed: float
    reason: str


@dataclass(frozen=True)
class RiskResult:
    orders: list[Order]
    breaches: list[Breach]
    positions: np.ndarray     # weights held after the accepted orders
    gross: float = field(default=0.0)


def pre_trade(current: np.ndarray, target: np.ndarray, bar_age: np.ndarray, limits: RiskConfig,
              names: list[str]) -> RiskResult:
    """current, target, bar_age: one entry per instrument. bar_age is sessions since the
    name's last bar (inf if it never had one)."""
    reasons: dict[int, list[str]] = {}
    breaches: list[Breach] = []
    for j in np.flatnonzero(np.abs(target - current) > _EPS):
        j = int(j)
        reasons[j] = []
        if bar_age[j] > limits.max_bar_age_sessions:
            age = "never traded" if np.isinf(bar_age[j]) else f"last bar {int(bar_age[j])} session(s) old"
            r = f"stale_data: {names[j]} {age} (limit {limits.max_bar_age_sessions})"
            reasons[j].append(r)
            breaches.append(Breach("stale_data", j, float(limits.max_bar_age_sessions), float(bar_age[j]), r))
        if target[j] > limits.per_name_cap + _EPS:
            r = f"per_name_cap: {names[j]} target {target[j]:.2%} > limit {limits.per_name_cap:.2%}"
            reasons[j].append(r)
            breaches.append(Breach("per_name_cap", j, limits.per_name_cap, float(target[j]), r))

    positions = current.copy()
    for j, rs in reasons.items():
        if not rs:
            positions[j] = target[j]

    gross = float(positions.sum())
    if gross > limits.gross_cap + _EPS:
        r = f"gross_cap: exposure after trading {gross:.2%} > limit {limits.gross_cap:.2%}; buys rejected"
        breaches.append(Breach("gross_cap", None, limits.gross_cap, gross, r))
        for j, rs in reasons.items():
            if not rs and target[j] > current[j]:
                rs.append(r)
                positions[j] = current[j]
        gross = float(positions.sum())

    orders = [Order(j, float(current[j]), float(target[j]), not rs, tuple(rs)) for j, rs in sorted(reasons.items())]
    return RiskResult(orders, breaches, positions, gross)
