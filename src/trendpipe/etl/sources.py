"""Market data sources.

A source answers one question: daily bars and corporate actions for one ticker over
[start, end). Retries, rate limiting and validation live outside it (fetch.py, dq.py),
so every source, including the test fake, gets the same treatment.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date
from typing import Protocol

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)

BAR_COLUMNS = ["trade_date", "open", "high", "low", "close", "adj_close", "volume"]


class PermanentSourceError(Exception):
    """Retrying cannot help, e.g. the ticker does not exist."""


@dataclass(frozen=True)
class RawResponse:
    """A vendor response, unvalidated.

    bars: one row per vendor row, BAR_COLUMNS, exactly as sent. Prices may be
          split-adjusted, dates may repeat and values may be missing; dq.py deals with it.
    splits: ex_date -> ratio (new shares per old), as reported in this response.
    dividends: ex_date -> amount per share, as reported (split-adjusted like the prices).
    """

    bars: pd.DataFrame
    splits: dict[date, float] = field(default_factory=dict)
    dividends: dict[date, float] = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        return self.bars.empty


class BarSource(Protocol):
    name: str

    def fetch_daily(self, vendor_symbol: str, start: date, end_exclusive: date) -> RawResponse: ...


class YFinanceSource:
    """Yahoo Finance through yfinance.

    The call asks for unadjusted-for-dividends prices (auto_adjust=False) and no vendor
    "repair". Yahoo's Close is still split-adjusted as of the request, which
    normalize.as_traded() undoes using the splits in the same response.
    """

    name = "yfinance"

    def __init__(self, timezone: str = "Asia/Kolkata", timeout: float = 30.0) -> None:
        self._tz = timezone
        self._timeout = timeout

    def fetch_daily(self, vendor_symbol: str, start: date, end_exclusive: date) -> RawResponse:
        import yfinance as yf
        from yfinance import exceptions as yfe

        try:
            df = yf.Ticker(vendor_symbol).history(
                start=start.isoformat(),
                end=end_exclusive.isoformat(),
                interval="1d",
                auto_adjust=False,
                actions=True,
                repair=False,
                keepna=True,
                rounding=False,
                raise_errors=True,
                timeout=self._timeout,
            )
        except (yfe.YFTzMissingError, yfe.YFTickerMissingError, yfe.YFInvalidPeriodError) as exc:
            raise PermanentSourceError(f"{vendor_symbol}: {exc}") from exc
        except yfe.YFPricesMissingError:
            # Yahoo's way of saying "no rows in this window". Whether that is acceptable
            # depends on the calendar, which the caller knows and this class does not.
            return RawResponse(bars=pd.DataFrame(columns=BAR_COLUMNS))
        return self._to_response(df)

    def _to_response(self, df: pd.DataFrame) -> RawResponse:
        if df.empty:
            return RawResponse(bars=pd.DataFrame(columns=BAR_COLUMNS))
        index = df.index.tz_convert(self._tz) if df.index.tz is not None else df.index
        dates = [ts.date() for ts in index]
        splits = {d: float(r) for d, r in zip(dates, df["Stock Splits"]) if r > 0}
        dividends = {d: float(v) for d, v in zip(dates, df["Dividends"]) if v > 0}
        prices = df[["Open", "High", "Low", "Close"]]
        # A row with no prices that only carries an action is not a bar. A row with no
        # prices and no action is kept, so the missing-value check reports it.
        has_action = np.array([d in splits or d in dividends for d in dates], dtype=bool)
        action_only = prices.isna().all(axis=1).to_numpy() & has_action
        bars = pd.DataFrame(
            {
                "trade_date": dates,
                "open": df["Open"].to_numpy(),
                "high": df["High"].to_numpy(),
                "low": df["Low"].to_numpy(),
                "close": df["Close"].to_numpy(),
                "adj_close": df["Adj Close"].to_numpy() if "Adj Close" in df else float("nan"),
                "volume": df["Volume"].to_numpy(dtype="float64"),
            }
        )[~action_only].reset_index(drop=True)
        return RawResponse(bars=bars, splits=splits, dividends=dividends)
