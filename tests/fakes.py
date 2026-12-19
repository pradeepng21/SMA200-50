"""A fake Yahoo: deterministic, offline, and as awkward as the real one.

It holds the true as-traded history and serves it the way Yahoo does: prices divided
(and volumes multiplied) by every split known at request time, and actions listed only
on rows inside the requested window. It can also be told to fail, or to send bad rows.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from datetime import date

import numpy as np
import pandas as pd

from trendpipe.etl.adjust import product_after
from trendpipe.etl.sources import BAR_COLUMNS, RawResponse


def random_walk(sessions: Iterable[date], start_price: float = 1000.0, seed: int = 0,
                daily_vol: float = 0.01) -> pd.DataFrame:
    """Consistent OHLCV bars (low <= open, close <= high) on the given sessions."""
    days = list(sessions)
    rng = np.random.default_rng(seed)
    close = start_price * np.exp(np.cumsum(rng.normal(0, daily_vol, len(days))))
    open_ = np.concatenate([[start_price], close[:-1]]) * np.exp(rng.normal(0, daily_vol / 4, len(days)))
    high = np.maximum(open_, close) * (1 + rng.uniform(0.001, 0.01, len(days)))
    low = np.minimum(open_, close) * (1 - rng.uniform(0.001, 0.01, len(days)))
    volume = rng.integers(1_000_000, 5_000_000, len(days)).astype("float64")
    return pd.DataFrame({"trade_date": days, "open": open_, "high": high, "low": low,
                         "close": close, "volume": volume})


class FakeVendor:
    name = "yfinance"

    def __init__(self) -> None:
        self.truth: dict[str, pd.DataFrame] = {}
        self.splits: dict[str, dict[date, float]] = {}
        self.dividends: dict[str, dict[date, float]] = {}
        self.extra_rows: dict[str, list[dict]] = {}       # bad rows appended verbatim (vendor terms)
        self.failures: dict[str, list[Exception]] = {}    # raised in order, one per call
        self.calls: list[tuple[str, date, date]] = []
        self._lock = threading.Lock()

    def add(self, vendor_symbol: str, bars: pd.DataFrame, splits: dict[date, float] | None = None,
            dividends: dict[date, float] | None = None) -> None:
        self.truth[vendor_symbol] = bars.reset_index(drop=True)
        self.splits[vendor_symbol] = dict(splits or {})
        self.dividends[vendor_symbol] = dict(dividends or {})

    def fetch_daily(self, vendor_symbol: str, start: date, end_exclusive: date) -> RawResponse:
        with self._lock:
            self.calls.append((vendor_symbol, start, end_exclusive))
            pending = self.failures.get(vendor_symbol)
            if pending:
                raise pending.pop(0)
        truth = self.truth[vendor_symbol]
        window = truth[(truth["trade_date"] >= start) & (truth["trade_date"] < end_exclusive)]
        known_splits = {d: r for d, r in self.splits[vendor_symbol].items() if d < end_exclusive}
        m = product_after(window["trade_date"], known_splits)

        # Yahoo-style dividend-adjusted close, relative to the request time.
        all_close = truth.set_index("trade_date")["close"]
        div_factor = {}
        for ex, amount in self.dividends[vendor_symbol].items():
            if ex < end_exclusive:
                prev = all_close[all_close.index < ex]
                if len(prev):
                    div_factor[ex] = 1 - amount / prev.iloc[-1]
        adj = product_after(window["trade_date"], div_factor)

        bars = pd.DataFrame({
            "trade_date": window["trade_date"].to_numpy(),
            "open": window["open"].to_numpy() / m,
            "high": window["high"].to_numpy() / m,
            "low": window["low"].to_numpy() / m,
            "close": window["close"].to_numpy() / m,
            "adj_close": window["close"].to_numpy() / m * adj,
            "volume": window["volume"].to_numpy() * m,
        }, columns=BAR_COLUMNS)
        extra = [r for r in self.extra_rows.get(vendor_symbol, []) if start <= r["trade_date"] < end_exclusive]
        if extra:
            bars = pd.concat([bars, pd.DataFrame(extra, columns=BAR_COLUMNS)], ignore_index=True)
            bars = bars.sort_values("trade_date", kind="stable").reset_index(drop=True)

        in_window = lambda d: start <= d < end_exclusive  # noqa: E731
        return RawResponse(
            bars=bars,
            splits={d: r for d, r in known_splits.items() if in_window(d)},
            dividends={d: a / product_after([d], known_splits)[0]
                       for d, a in self.dividends[vendor_symbol].items() if in_window(d)},
        )
