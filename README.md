# trendpipe

A NIFTY 50 trend strategy (50/200-day SMA crossover, inverse-volatility sizing, 10% cap,
next-open execution, 10 bps costs) taken from raw market data to a production-shaped
system:

- **Ingestion with data-quality checks and quarantine**
- **A strategy engine** whose batch and incremental modes give bit-identical results
- **A Kafka live simulation** that survives being killed mid-stream
- **A read-only API**

Everything starts with `docker compose up`.

## Architecture

```mermaid
flowchart LR
    Y[yfinance] -->|"ingest: only missing dates,<br/>retries, rate limit"| RAW[(bar_daily_raw<br/>as traded)]
    RAW -->|14 DQ checks| DQ[(dq_issue<br/>quarantine)]
    RAW -->|"minus quarantined,<br/>x split/dividend factors"| CLEAN[(bar_daily<br/>clean, adjusted)]
    CLEAN -->|"backtest: one vectorised pass"| OUT[(signal<br/>target_weight<br/>portfolio_daily)]
    CLEAN -->|replay + chaos| BARS[[Redpanda<br/>bars.daily]]
    BARS --> CONS["consumer<br/>engine step + risk checks"]
    CONS -->|"one transaction per session:<br/>outputs + offsets + outbox"| OUT
    CONS --> POS[(order_intent<br/>position<br/>risk_breach)]
    CONS -->|outbox, after commit| ORD[[orders.intents]]
    OUT --> API[FastAPI :8000]
    POS --> API
    DQ --> API
```

| Part | What it does | Details |
|---|---|---|
| **A. Ingestion and DQ** | yfinance, incremental and idempotent, with retries, back-off and rate limiting. Prices are converted to **as traded** at the boundary, so they don't depend on when they were fetched. 14 checks run on every load; failing rows are quarantined, never dropped. | [docs/data_quality.md](docs/data_quality.md) |
| **Schema** | Instrument master, raw and clean layers, corporate actions and factors, run log, DQ issues, run outputs and stream state. TimescaleDB hypertables. 8 migrations. | [docs/schema.md](docs/schema.md) |
| **B. Engine** | Pure functions over a price panel. Batch = the whole history; incremental = the same functions on the trailing 203 bars, **bit-identical** (tested). Every run records its config hash, code version and input hash. Scale-tested to 2,000 symbols. | [docs/engine.md](docs/engine.md) |
| **C. Streaming** | The replay producer publishes to Redpanda. The consumer reuses the engine step and applies each session in **one transaction** (outputs, offsets, outbox). Pre-trade risk checks. Killed and restarted on real data with **0 differing rows** against the batch. | [docs/streaming.md](docs/streaming.md) |
| **D. API and operations** | FastAPI (read-only pool), one-command compose, CLI and Makefile, JSON logs, exit codes, CI | below |

Trade-offs, what breaks first at 2,000 symbols on 1-minute bars, and the path to live
trading with a broker: **[DESIGN.md](DESIGN.md)**.

## Quick start

Needs Docker, and network access for yfinance.

```bash
docker compose up -d --build              # db, redpanda, init (schema, universe, calendar), consumer, api
docker compose run --rm cli ingest        # backfill 2015 to today: about 30 s for 52 instruments
docker compose run --rm cli ingest        # again: fetches nothing that is already stored
docker compose run --rm cli dq report     # what the checks found
docker compose run --rm cli backtest      # batch over the whole history: about 10 s, prints the summary
open http://localhost:8000/docs           # the API
```

Host ports: PostgreSQL **5433**, Kafka **19092**, API **8000**. They can be changed in
`.env`; see `.env.example`. On Linux and macOS, `make` wraps every command: `make help`.

## Demo: kill the consumer mid-stream

```bash
docker compose run --rm cli replay --from 2026-12-01 --to 2026-12-01   # seeds the live run
docker compose run --rm cli live status       # repeat until "sessions 1" (about 20 s)
docker compose run --rm cli replay --from 2026-12-02 --to 2026-12-14 --chaos --speed 0.2 &
docker compose run --rm cli live status       # repeat until a few sessions are applied
docker compose kill consumer                  # SIGKILL, mid-stream
docker compose up -d consumer                 # resumes from the offsets stored with its last session
docker compose run --rm cli live status       # 10 sessions, lag 0, outbox pending 0
docker compose run --rm cli backtest          # batch over the same data: prints its run id
docker compose run --rm cli compare <live run id> <batch run id>   # 0 differing rows, exit 0
curl localhost:8000/positions/latest          # positions after risk checks
```

The first session seeds the run from its 200-day history, which takes about 20 s.
Replaying it on its own first, then the rest at one session every 5 s, makes the kill
land while sessions are still arriving. Replay everything at once and the consumer
clears the backlog in seconds, before a `live status` call (a few seconds each) can catch
it. On Windows, run the background replay in a second terminal instead of using `&`.

`make live-reset` starts the live simulation over: it stops the consumer, closes the live
run, recreates the topics and restarts the consumer.

## API

Read-only. The connections are opened with `default_transaction_read_only=on` and a
statement timeout. By default the API serves the **running live run**, or if there is
none, the **latest successful backtest**. `?run_id=` selects any other run. Every
response names its run, config hash and code version.

| Endpoint | Returns |
|---|---|
| `GET /signals/{date}?only_long=` | Each name's signal, SMAs, σ and target weight at that close. A date that is not a session gives 404 with the neighbouring sessions. |
| `GET /positions/latest` | Weights held from the next open. For a live run these are positions after risk checks; for a backtest, the targets. Also gross exposure and cash. |
| `GET /pnl?start=&end=` | Daily gross and net returns, costs, turnover, NAV and benchmark, plus a summary for the window (total return, volatility, Sharpe, max drawdown) |
| `GET /health` | Database latency. Consumer lag, heartbeat age and **last processed session** with its timestamp. Last bar and last ingestion run. **Open DQ issues** by check, and the latest quarantined rows. |
| `GET /runs`, `GET /runs/{id}` | Runs with config hash, code version, data watermark and metrics |

`/health` returns:
- `ok`
- `degraded` (HTTP 200), with the reasons, when the consumer heartbeat is older than
  60 s, the lag exceeds 1,000 messages, or the last ingestion failed
- `down` (HTTP 503) when the database is unreachable

The container healthcheck relies on the 503. Quarantined rows are reported but don't
degrade the status: each is waiting for a decision (`trendpipe dq accept`).

## Commands

| Command | Does |
|---|---|
| `trendpipe init` | Migrate, then load the universe and calendar. Idempotent; runs on every `compose up`. |
| `trendpipe ingest [--symbols A,B] [--end D]` | Fetch what is missing up to the last final session, run DQ, rebuild the clean layer |
| `trendpipe dq report` / `recheck` / `accept ID --note` | Open issues / re-run every check over stored history / release a quarantined row |
| `trendpipe backtest [--until D]` | Batch run over the whole history, stored with lineage, with a summary against buy-and-hold |
| `trendpipe advance --run ID` | Extend a run one session at a time (incremental) |
| `trendpipe bench [--symbols 500 2000]` | Scale test: phase timings and peak memory |
| `trendpipe replay --from D --to D [--chaos] [--late N] [--speed S]` | Publish stored sessions to Kafka |
| `trendpipe consume` | The strategy consumer (the `consumer` service) |
| `trendpipe serve` | The API (the `api` service) |
| `trendpipe live status` / `live stop` / `topics reset` | Live run progress / close it / recreate topics |
| `trendpipe compare RUN_A RUN_B` | Row-by-row comparison of two runs |
| `trendpipe db migrate` / `db status`, `calendar load`, `universe load` | Housekeeping |

Exit codes: `0` ok, `1` failed (including a partial ingestion), `2` bad usage or
configuration, `3` database unreachable (safe to retry). Logs are one JSON object per
line on stderr.

## Configuration

- **Infrastructure** comes from the environment or `.env`: `DATABASE_URL`,
  `KAFKA_BOOTSTRAP_SERVERS`, `LOG_LEVEL`, `TRENDPIPE_CONFIG`. No paths or secrets are in
  the code. The compose password is a development default.
- **Everything else** lives in [config/strategy.yaml](config/strategy.yaml): strategy,
  universe, ingestion, DQ thresholds, stream, risk limits and API thresholds. It is
  validated on load, and unknown keys are errors. The `strategy` section's sha256 is
  stored with every run.

## Tests

```bash
pip install -e ".[dev]"
cp .env.example .env                   # TEST_DATABASE_URL and the broker address
REQUIRE_DB=1 REQUIRE_KAFKA=1 pytest    # about 3 min; needs the compose db and broker
```

154 tests:

- **Unit tests:** hand-checked indicators, sizing and P&L; every DQ check; the session
  assembler; risk checks.
- **Database tests** (real PostgreSQL, offline fake vendor):
  - idempotent and incremental ingestion
  - quarantine
  - no look-ahead, on the pure engine and through the whole pipeline
  - batch equals incremental, exactly
  - consumer killed at 5 points and restarted
  - the API
- **One test through a real Redpanda broker.**

`TEST_DATABASE_URL`'s database is **dropped and recreated** on every run. CI
([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs the suite with PostgreSQL and
Redpanda, plus a clean-checkout `docker compose up`. It has not run yet: the repository
has not been pushed.

## Layout

```
src/trendpipe/
  migrations/   SQL schema, 0001-0008        etl/      ingestion, DQ, calendar, adjustment
  engine/       strategy core, batch, incremental, bench
  stream/       replay, consumer, assembler, risk, Kafka transport
  api/          FastAPI app, queries, response models
  cli.py        every command                config.py settings and validated YAML
config/         strategy.yaml                data/     NSE constituent file, special sessions
docs/           schema, data_quality, engine, streaming
tests/          pytest, with fakes for the vendor and for Kafka
```

## Assumptions and known shortcuts

- **Universe:** NSE's NIFTY 50 list of **15 Dec 2026**, applied to the whole history.
  - **Survivorship bias** flatters the backtest: see
    [docs/schema.md](docs/schema.md#survivorship-bias).
  - Point-in-time membership is supported by the schema (`index_membership`) but **not
    loaded**.
- **Data:**
  - **Yahoo only**, with no second source to reconcile against.
  - **Unrecorded demergers:** TMPV (2025) and ADANIENT (2015) have no Yahoo corporate
    action, so they stay in the adjusted series as flagged −40% days.
  - **TRENT on 1 Jan 2026 (−33%)** is unexplained.
  - Details in [docs/data_quality.md](docs/data_quality.md#where-bad-data-still-gets-through).
- **Interpretations of the spec** (valid bars, σ, marking, costs) are listed in
  [docs/engine.md](docs/engine.md#ambiguities-and-the-reading-chosen).
- **Streaming:**
  - Replay sends **adjusted** prices.
  - There is no spike detection on the stream.
  - A session closes only when the producer's markers arrive.
- **Not built:**
  - the deliberate raw-refresh path (`bar_daily_raw_revision` is in the schema)
  - API authentication
  - partitioning of output tables
- **Kept on purpose, with a measured cost:** per-row foreign keys on the bulk output
  tables. They are 88% of the cost of storing results; see
  [docs/engine.md](docs/engine.md#where-the-time-goes-and-how-to-remove-it).
