# Database schema

PostgreSQL 16 with TimescaleDB 2.32. The schema is eight ordered migrations in
[src/trendpipe/migrations/](../src/trendpipe/migrations/). It also runs on plain
PostgreSQL 15+; only the hypertable conversion is skipped there.

## Layers

```mermaid
erDiagram
    instrument ||--o{ vendor_symbol : "named by"
    instrument ||--o{ universe_snapshot_member : ""
    universe_snapshot ||--|{ universe_snapshot_member : contains
    instrument ||--o{ index_membership : "point-in-time"
    instrument ||--o{ bar_daily_raw : ""
    ingestion_run ||--o{ bar_daily_raw : inserted
    ingestion_run ||--o{ ingestion_run_item : "per symbol"
    ingestion_run ||--o{ dq_check_run : "checks ran"
    ingestion_run ||--o{ dq_issue : found
    bar_daily_raw ||--o| bar_daily : "cleaned + adjusted"
    corporate_action ||--o{ adjustment_factor : "derives"
    adjustment_factor ||--o{ bar_daily : "adj_factor"
    strategy_run ||--o{ signal : ""
    strategy_run ||--o{ target_weight : ""
    strategy_run ||--o{ portfolio_daily : ""
    strategy_run ||--o{ order_intent : ""
    strategy_run ||--o{ position : ""
    strategy_run ||--o{ consumer_offset : ""
    strategy_run ||--o{ stream_bar : ""
```

| Migration | Tables | Purpose |
|---|---|---|
| 0002 reference | `instrument`, `vendor_symbol`, `universe_snapshot(_member)`, `index_membership`, `trading_calendar` | What exists, what it is called, and when it trades |
| 0003 ingestion & DQ | `ingestion_run`, `ingestion_run_item`, `dq_check_run`, `dq_issue` | What was loaded, when, and what was wrong with it |
| 0004 market data | `bar_daily_raw`, `bar_daily_raw_revision`, `corporate_action`, `adjustment_factor`, `bar_daily` | Raw vendor data, then the cleaned and adjusted layer |
| 0005 strategy | `strategy_run`, `signal`, `target_weight`, `portfolio_daily` | Engine outputs, each tied to a run |
| 0006 streaming | `consumer_offset`, `stream_bar`, `stream_event`, `order_intent`, `risk_breach`, `position` | Live-simulation state and outputs |
| 0007 as-traded raw | adds `vendor_close`, `split_multiplier` and `vendor_amount` | Raw prices as traded, with the vendor's values kept for audit |
| 0008 live consumer | `stream_session`, `outbox`, `consumer_heartbeat`; live-run columns on `strategy_run`; `stream_bar.adj_open` | One live run per consumer group, sessions applied once, transactional outbox, health |

0007 is a separate migration rather than an edit to 0004 because the runner refuses
edits to applied migrations.

## How data flows

1. **Raw** (`bar_daily_raw`) stores each vendor row as **as-traded prices**, with the
   vendor's own values beside them (see [data_quality.md](data_quality.md#as-traded-prices)).
   It has no price CHECKs on purpose. A row with `high < low` must be storable, so it can
   be quarantined and reported rather than bounced at insert and lost.
2. **DQ checks** run on every load. Each check writes a `dq_check_run` row, even with
   zero failures, as proof that it ran. Each problem found becomes a `dq_issue`.
   Severity `error` sets `quarantined`.
3. **Clean** (`bar_daily`) is rebuilt from raw. It leaves out every (instrument, date)
   with an open quarantined issue and applies the cumulative adjustment factor. Its CHECK
   constraints repeat the hard rules (positive prices, `low ≤ open, close ≤ high`), so a
   bug in the Python checks causes a loud insert failure instead of a bad bar.
4. **Adjusted prices** are generated columns (`adj_close = close * adj_factor`), so they
   cannot drift from the factor that produced them.

A quarantined row leaves quarantine in one of two ways. A human marks the issue
`accepted` (for example, a real 20% crash). Or the data is fixed and the issue
becomes `resolved`. Nothing is dropped or forward-filled without a row saying so.

## Keys

| Table | Key | Why |
|---|---|---|
| `instrument` | surrogate `instrument_id`; unique `isin`; unique `(exchange, symbol)` | NSE symbols change. ZOMATO became ETERNAL, and TATAMOTORS became TMPV after the 2025 demerger, keeping ISIN INE155A01022. Facts reference the surrogate key, so a rename is one `UPDATE`. A test covers it. |
| `vendor_symbol` | `(vendor, instrument_id)`; unique `(vendor, vendor_symbol)` | Adding a vendor (Kite tokens, jugaad) never touches the master. |
| `bar_daily_raw` | `(instrument_id, source, trade_date)` | The natural key, which makes duplicates impossible. Ingestion uses `ON CONFLICT DO NOTHING`, so a re-run inserts zero rows. The column order serves the incremental loader's "last date for this instrument from this vendor" with one backward index probe. |
| `bar_daily` | `(instrument_id, trade_date)` | One clean bar per day. The engine's warm-up ("last 200 bars of X") is a range scan of this key. |
| `dq_issue` | unique `(check_name, instrument_id, trade_date, source)` | A re-run that finds the same problem updates `last_seen_run_id` and `occurrences` instead of adding a row. DQ is idempotent too. |
| `signal`, `target_weight` | `(run_id, trade_date, instrument_id)` | Outputs belong to a run. Two runs never collide, and re-running one is an upsert. |
| `order_intent` | `(run_id, decision_date, instrument_id)` | The idempotency key. A consumer that re-processes messages after a crash cannot create a second order. |
| `risk_breach` | unique `NULLS NOT DISTINCT (run_id, decision_date, check_name, instrument_id)` | Portfolio-level checks have no instrument. `NULLS NOT DISTINCT` still makes those rows collide. |

Identity columns are `GENERATED ALWAYS`, so application code cannot pick IDs.
`strategy_run.run_id` is a UUID, because runs are created by independent processes
(the backtest CLI and the stream consumer).

## Indexes

Every index has a query behind it:

| Index | Serves |
|---|---|
| `bar_daily_raw (trade_date)`, `bar_daily (trade_date)` | Cross-sectional reads ("all symbols on day t"): calendar gap checks, `/signals/{date}`, the incremental engine step |
| `bar_daily_raw (ingestion_run_id)` | Lineage and rollback: "what did run 42 insert?" |
| `dq_issue (instrument_id, trade_date) WHERE status='open' AND quarantined` | The clean build's exclusion test. Partial, so it stays small however much resolved history piles up. |
| `ingestion_run (job) WHERE status='running'`, unique | The database refuses a second concurrent load of the same job |
| `strategy_run (strategy, run_type, finished_at DESC) WHERE status='succeeded'` | "Latest good backtest", used by the API |
| GiST behind `index_membership_no_overlap` | Both the no-overlap rule and the as-of query `daterange(valid_from, valid_to) @> d` |

## Partitioning

`bar_daily_raw` and `bar_daily` are TimescaleDB hypertables, partitioned on
`trade_date` in **1-year chunks**.

- At 50 names, a year is about 12k rows per chunk. That is small, but it gives chunk
  exclusion on date ranges and lets old years be compressed natively.
- The same layout carries **1-minute bars** with the chunk interval cut to about a day.
  At 2,000 symbols, one session is about 750k rows, which keeps the active chunk
  comfortably in memory.
- Strategy outputs are **not** partitioned. They are keyed by run, and the operational
  pattern is "drop old runs" (`ON DELETE CASCADE` from `strategy_run`), not "query a time
  range across all runs". List partitioning by run is the next step if they grow.
- Hypertables require every unique index to include the partition column. All the keys
  above do, which is one reason `trade_date` is in every bar key.

## Lineage

Every number traces back to its inputs:

- each raw bar → its `ingestion_run` (when, which code version, which config hash)
- each clean bar → its raw row's run (`raw_ingestion_run_id`) and the run that built it
- each signal, weight or P&L row → its `strategy_run` (full config JSON, `config_hash`,
  `code_version` as git SHA plus `-dirty`, and `data_watermark`)

## Prices: types and adjustment

- Prices are `DOUBLE PRECISION`. Vendors deliver floats and the engine computes in
  float64, so NUMERIC would add conversion cost without real precision. Values that
  get reconciled with a broker (fills, cash) would use NUMERIC.
- `split_ratio` is new shares per old share. A 1:2 split and a 1:1 bonus are both 2.0.
  `adjusted(t) = raw(t) × Π price_factor` over ex-dates after t.
- **yfinance caveat:** Yahoo's `Close` is already split-adjusted as of the time it is
  fetched. The loader undoes that using the splits in the same response, so raw prices
  are as traded and don't depend on when they were fetched. Restatements of stored dates
  are reported (`vendor_restatement`), never silently applied. `bar_daily_raw_revision`
  is reserved for a deliberate refresh path, which is not built yet.
- A dividend that goes ex on the same day as a split is quoted per post-split share,
  so its factor uses the previous close per post-split share.

## Survivorship bias

The backtest applies the **15 Dec 2026** NIFTY 50 list (NSE's own file, sha256 recorded
in `universe_snapshot`) to the whole history from 2015. Indices add stocks after they
have grown and drop them after they have shrunk, so this inflates returns:

- Names that left after a collapse are never held. Yes Bank was removed in 2020, after
  its crisis.
- Names that joined later are held years before they were members. Eternal (as Zomato)
  joined in 2025.

`index_membership` already supports a point-in-time universe (half-open validity ranges,
with overlaps impossible). Filling it from NSE's historical index change notices is the
bonus item.
