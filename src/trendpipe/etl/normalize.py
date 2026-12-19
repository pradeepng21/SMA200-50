"""Turn a vendor response into as-traded bars and corporate actions.

Yahoo divides every historical price by the splits that happened after it, as of the
moment of the request. The splits it applied are listed in the same response, so
multiplying them back out recovers the price that actually traded:

    as_traded(t) = vendor(t) * product of split ratios with ex_date > t

Example: RELIANCE on 2017-09-06 comes back as about 375. Two 1:1 bonuses followed
(2017-09-07 and 2024-10-28), so the as-traded close is 375 * 2 * 2, about 1,500.

This only works if the response covers every split up to the request time. The loader
guarantees that by always requesting through today, and dropping rows that are not final
only after computing the multipliers. Volume is split-adjusted too (multiplied), so it is
divided back. Dividends are split-adjusted like prices and are converted the same way.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd

from trendpipe.etl.adjust import product_after
from trendpipe.etl.sources import RawResponse

NORMALIZED_COLUMNS = [
    "trade_date", "open", "high", "low", "close", "volume",
    "vendor_close", "vendor_adj_close", "split_multiplier",
]


@dataclass(frozen=True)
class Action:
    ex_date: date
    action_type: str             # split | dividend
    split_ratio: float | None
    cash_amount: float | None    # as paid at the time
    vendor_amount: float | None  # as the vendor reported it


def as_traded(response: RawResponse, start: date, end: date) -> tuple[pd.DataFrame, list[Action]]:
    """Bars within [start, end] in as-traded terms, plus the response's corporate actions.

    Actions are kept from `start` onward, including ones dated after `end` (for example
    a split effective today, when today's bar is not final yet), because the vendor has
    already applied them to the prices.
    """
    bars = response.bars
    multiplier = product_after(bars["trade_date"], response.splits)
    volume = bars["volume"].to_numpy(dtype="float64") / multiplier
    out = pd.DataFrame(
        {
            "trade_date": bars["trade_date"].to_numpy(),
            "open": bars["open"].to_numpy(dtype="float64") * multiplier,
            "high": bars["high"].to_numpy(dtype="float64") * multiplier,
            "low": bars["low"].to_numpy(dtype="float64") * multiplier,
            "close": bars["close"].to_numpy(dtype="float64") * multiplier,
            "volume": pd.array(np.round(volume), dtype="Int64"),
            "vendor_close": bars["close"].to_numpy(dtype="float64"),
            "vendor_adj_close": bars["adj_close"].to_numpy(dtype="float64"),
            "split_multiplier": multiplier,
        },
        columns=NORMALIZED_COLUMNS,
    )
    in_window = (out["trade_date"] >= start) & (out["trade_date"] <= end)
    out = out[in_window.to_numpy(dtype=bool)].reset_index(drop=True)

    actions = [
        Action(d, "split", ratio, None, ratio) for d, ratio in sorted(response.splits.items()) if d >= start
    ]
    for d, amount in sorted(response.dividends.items()):
        if d >= start:
            paid = float(amount * product_after([d], response.splits)[0])
            actions.append(Action(d, "dividend", None, paid, amount))
    return out, actions
