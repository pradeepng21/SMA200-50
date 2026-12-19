"""Response shapes. They double as the OpenAPI schema at /docs."""

from __future__ import annotations

from datetime import date, datetime
from uuid import UUID

from pydantic import BaseModel, Field


class RunInfo(BaseModel):
    """Which run a response comes from: everything needed to trace a number back."""

    run_id: UUID
    run_type: str
    status: str
    strategy: str
    config_hash: str
    code_version: str
    start_date: date | None
    end_date: date | None
    live_start: date | None = None


class RunSummary(RunInfo):
    started_at: datetime
    finished_at: datetime | None
    metrics: dict = Field(default_factory=dict)
    data_watermark: dict = Field(default_factory=dict)


class SignalRow(BaseModel):
    symbol: str
    instrument_id: int
    signal: int = Field(description="1 = long, 0 = flat, at the close of trade_date")
    n_bars: int = Field(description="valid bars up to and including trade_date")
    sma_fast: float | None
    sma_slow: float | None
    vol_20d: float | None = Field(None, description="sigma of daily log returns (longs only)")
    raw_weight: float | None = Field(None, description="1/sigma weight before the per-name cap")
    target_weight: float | None = Field(None, description="weight to trade at the next session's open")


class SignalsResponse(BaseModel):
    run: RunInfo
    trade_date: date
    longs: int
    gross_target: float
    signals: list[SignalRow]


class PositionRow(BaseModel):
    symbol: str
    instrument_id: int
    weight: float


class PositionsResponse(BaseModel):
    run: RunInfo
    decision_date: date = Field(description="close at which these weights were decided")
    executes_at: str = "open of the next session"
    source: str = Field(description="'position' (after live risk checks) or 'target_weight' (backtest)")
    gross_exposure: float
    cash: float
    positions: list[PositionRow]


class PnlRow(BaseModel):
    trade_date: date
    gross_return: float
    cost_return: float
    net_return: float
    turnover: float
    gross_exposure: float
    n_long: int
    nav_gross: float
    nav_net: float
    benchmark_return: float | None


class PnlSummary(BaseModel):
    sessions: int
    total_return_gross: float
    total_return_net: float
    total_return_benchmark: float | None
    volatility_net: float | None
    sharpe_net: float | None
    max_drawdown_net: float
    costs: float = Field(description="sum of daily costs as a fraction of NAV")


class PnlResponse(BaseModel):
    run: RunInfo
    start: date
    end: date
    summary: PnlSummary
    daily: list[PnlRow]


class Health(BaseModel):
    status: str = Field(description="ok | degraded | down")
    reasons: list[str]
    checked_at: datetime
    database: dict
    consumer: dict | None
    data: dict
    data_quality: dict
