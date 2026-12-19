"""Configuration.

Two sources, kept apart on purpose:

* ``Settings``: infrastructure (database URL, log level, path of the config file).
  Read from environment variables or a local ``.env``; nothing secret lives in the repo.
* ``AppConfig``: strategy, universe and data parameters, read from a YAML file.
  The strategy section is hashed, and that hash is stored with every run.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, time
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ConfigError(Exception):
    """Configuration is missing or invalid. The CLI exits with code 2."""


class Settings(BaseSettings):
    """Infrastructure settings. Field names map to environment variables case-insensitively."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str
    kafka_bootstrap_servers: str = "localhost:19092"
    trendpipe_config: Path = Path("config/strategy.yaml")
    log_level: str = "INFO"


def load_settings() -> Settings:
    try:
        return Settings()  # type: ignore[call-arg]
    except ValidationError as exc:
        missing = [".".join(str(p) for p in e["loc"]).upper() for e in exc.errors()]
        raise ConfigError(f"missing or invalid environment settings: {', '.join(missing)}") from exc


class _Strict(BaseModel):
    # extra="forbid" turns a typo such as `sma_fst: 50` into an error instead of a silent default.
    model_config = ConfigDict(extra="forbid", frozen=True)


class StrategyParams(_Strict):
    name: str
    sma_fast: int = Field(gt=0)
    sma_slow: int = Field(gt=0)
    min_bars: int = Field(gt=0)
    vol_window: int = Field(gt=1)
    max_weight: float = Field(gt=0, le=1)
    cost_bps: float = Field(ge=0)

    @model_validator(mode="after")
    def _windows_consistent(self) -> StrategyParams:
        if self.sma_fast >= self.sma_slow:
            raise ValueError("sma_fast must be shorter than sma_slow")
        if self.min_bars < self.sma_slow:
            raise ValueError("min_bars must be at least sma_slow, or the slow SMA is undefined")
        return self

    def config_hash(self) -> str:
        return stable_hash(self.model_dump(mode="json"))


class Benchmark(_Strict):
    symbol: str
    name: str
    asset_class: Literal["index", "etf"]
    yfinance: str


class UniverseConfig(_Strict):
    index_code: str
    snapshot_file: Path
    expected_members: int = Field(gt=0)
    benchmarks: list[Benchmark] = Field(default_factory=list)
    benchmark: str = "NIFTYBEES"     # the buy-and-hold comparison; must be one of `benchmarks`

    @model_validator(mode="after")
    def _benchmark_is_listed(self) -> UniverseConfig:
        if self.benchmarks and self.benchmark not in {b.symbol for b in self.benchmarks}:
            raise ValueError(f"benchmark {self.benchmark!r} is not one of the listed benchmarks")
        return self


class DataConfig(_Strict):
    vendor: Literal["yfinance"]
    start_date: date


class IngestionConfig(_Strict):
    max_workers: int = Field(default=4, ge=1, le=32)
    requests_per_second: float = Field(default=2.0, gt=0)
    max_attempts: int = Field(default=5, ge=1)
    backoff_base_seconds: float = Field(default=1.0, ge=0)
    backoff_cap_seconds: float = Field(default=30.0, ge=0)
    timezone: str = "Asia/Kolkata"
    data_ready_time: time = time(20, 0)
    special_sessions_file: Path | None = None


class DQConfig(_Strict):
    extreme_return: float = Field(default=0.20, gt=0)
    spike_return: float = Field(default=0.25, gt=0)
    spike_max_bars: int = Field(default=3, ge=1)
    stale_run: int = Field(default=5, ge=2)
    vendor_mismatch: float = Field(default=0.005, gt=0)


class StreamConfig(_Strict):
    bars_topic: str = "bars.daily"
    orders_topic: str = "orders.intents"
    partitions: int = Field(default=3, ge=1)
    consumer_group: str = "trendpipe-live"
    replay_speed: float = Field(default=2.0, ge=0)   # sessions per second; 0 = as fast as possible


class RiskConfig(_Strict):
    per_name_cap: float = Field(default=0.10, gt=0, le=1)
    gross_cap: float = Field(default=1.00, gt=0)
    max_bar_age_sessions: int = Field(default=0, ge=0)   # 0: a fresh bar on the decision session itself


class ApiConfig(_Strict):
    heartbeat_stale_seconds: float = Field(default=60.0, gt=0)   # older consumer heartbeat: degraded
    max_lag: int = Field(default=1000, ge=0)                     # more unconsumed messages: degraded
    statement_timeout_ms: int = Field(default=5000, gt=0)


class AppConfig(_Strict):
    strategy: StrategyParams
    universe: UniverseConfig
    data: DataConfig
    ingestion: IngestionConfig = Field(default_factory=IngestionConfig)
    dq: DQConfig = Field(default_factory=DQConfig)
    stream: StreamConfig = Field(default_factory=StreamConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)
    api: ApiConfig = Field(default_factory=ApiConfig)

    def ingestion_hash(self) -> str:
        """Hash of everything that changes what ingestion stores or flags."""
        return stable_hash(
            {
                "data": self.data.model_dump(mode="json"),
                "ingestion": self.ingestion.model_dump(mode="json", exclude={"max_workers"}),
                "dq": self.dq.model_dump(mode="json"),
            }
        )


def load_config(path: Path) -> AppConfig:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"config file is not valid YAML: {path}: {exc}") from exc
    try:
        return AppConfig.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(f"invalid config in {path}:\n{exc}") from exc


def stable_hash(obj: Any) -> str:
    """sha256 of canonical JSON: key order, whitespace and YAML formatting don't change it.

    The input is the *validated* model, so ``cost_bps: 10`` and ``cost_bps: 10.0`` hash
    the same.
    """
    payload = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("ascii")).hexdigest()
