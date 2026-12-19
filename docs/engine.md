# Strategy engine

## The strategy as implemented

| Rule | Implementation |
|---|---|
| Signal | Long at close *t* if SMA50 > SMA200 of adjusted close, with at least 200 **valid** bars up to *t* |
| σ | Sample standard deviation (ddof = 1) of the last 20 daily log returns of adjusted close |
| Sizing | 1/σ over the longs, scaled to 100% gross, then each capped at 10%. The excess is cash, not redistributed. |
| Execution | Targets at close *t* trade at the **open of the next panel date** |
| Costs | 10 bps of traded notional, from `config/strategy.yaml` |

## Ambiguities and the reading chosen

- **Valid bars.** Rolling windows run over a stock's last N clean bars. Quarantined or
  missing days are skipped, never filled.
- **Panel dates** are the union of the universe's bar dates. If Yahoo has no clean bar for
  any constituent on a session (18 Mar 2025, for example), that session doesn't exist for
  the engine, and the next open is the next date that has data.
- **A stock with no bar on a panel date** keeps its last features (as-of) and its last
  price for valuation. It shows no move until its next bar.
- **Marking and costs.** The book is marked at each close, so each day has two legs:
  - overnight (close t−1 → open t) on yesterday's holdings
  - intraday (open t → close t) on the new targets

  The trade at the open goes from the *drifted* holdings to the targets, so turnover
  includes the daily drift back to inverse-vol weights. Cash earns nothing.
- **Benchmark:** NIFTYBEES buy-and-hold, aligned as-of. `^NSEI` has Yahoo gaps.
- **Metrics:** 252 sessions a year, risk-free rate 0, measured from the strategy's first
  position. Turnover is one-way and annualised.

## Batch and incremental: one code path

Every output for day *t* is a function of a **bounded trailing window**:

- signal and weight at *t*: each stock's last 200 valid bars
- P&L on *t*: the targets at *t−1* and *t−2*, and prices at *t−1* and *t*

`core.compute(panel)` evaluates every row of the panel it is given:

- **Batch** (`trendpipe backtest`) passes the whole history, one vectorised pass.
- **Incremental** (`trendpipe advance --run ID`) reads only the last 203 bars per
  instrument, calls the *same* `compute()`, and keeps the last row. NAV continues from
  the stored previous NAV. One transaction per session.

Rolling statistics are computed **window by window** (`sliding_window_view`), not as
running sums, so a window gives the same bits wherever it sits. Equality is therefore
exact, not approximate:

- `test_one_incremental_step_reproduces_the_batch_row_bit_for_bit` covers 40
  consecutive days, with gaps and a late listing.
- `test_batch_and_incremental_store_identical_rows` compares a full batch with a shorter
  batch plus 20 `advance` steps, through the database. Every stored row is compared
  with `==`.

## Point-in-time

- **The engine has no look-ahead.** Changing or removing any data after *t* leaves every
  output up to *t* bit-identical. This is tested on the pure engine and end to end
  through ingestion and the clean layer.
- **Back-adjustment is not look-ahead, but it is why decisions use ratios only.** A
  dividend after *t* rescales every adjusted price before it, so stored SMA *values*
  change on a re-run. Decisions (SMA vs SMA, σ of log returns) are scale-invariant;
  `test_back_adjustment_for_a_later_dividend_does_not_change_decisions` checks this.
- **Data cleaning is two-sided.** A bad tick on the latest bar can only be confirmed by
  the next bar. Until then it is a reported `extreme_return` and stays in use, so a live
  run uses it and a later re-run doesn't. The engine test of "data after t" found
  exactly this when *t* fell on an injected bad tick. Stored run outputs are never
  rewritten (`advance` only appends), so what was decided live stays on record. Replaying
  exactly what was known would need bitemporal bars (valid time and knowledge time).

## Lineage

Each `strategy_run` row records:

- `config` and `config_hash` (sha256 of the canonical strategy parameters)
- `code_version` (git commit, `-dirty` if modified)
- `universe_snapshot_id`
- `data_watermark`: the last bar date, the bar count, the latest ingestion and clean-build
  run IDs, and **`input_sha256`**, a hash of the exact price panel the run read

Same input hash and same config hash means the same outputs. The engine is deterministic,
and `test_every_run_records_its_config_code_and_input` checks this.

## Results (sanity check, not research)

NIFTY 50 constituents as of 15 Dec 2026, from 23 Oct 2015 (first position) to 14 Dec 2026:

|  | CAGR | Vol | Sharpe | Max DD | Turnover/yr |
|---|---|---|---|---|---|
| Strategy, gross | 18.25% | 15.55% | 1.18 | −37.2% | 7.4× |
| Strategy, net of 10 bps | 16.54% | 15.55% | 1.08 | −37.3% | 7.4× |
| Buy & hold NIFTYBEES | 12.05% | 14.56% | 0.87 | −36.3% | – |

Average exposure is 99% across 31.5 names: with ~30 longs the 10% cap rarely binds.

Consistency checks:
- NIFTYBEES at ~12% a year matches NIFTY's move from ~8,300 to ~26,000 plus dividends.
- The gross-to-net gap (1.7%) is about 2 × 7.4 × 10 bps.

**The strategy figure is flattered by survivorship bias** (today's constituents applied
to 2015) and distorted by the two unrecorded demergers (see `data_quality.md`).

## Scale

`trendpipe bench` runs each dataset twice: once timed, once under `tracemalloc` for peak
Python and NumPy memory. Persist means COPY of every output row into session-temporary
copies of the output tables. Measured in Docker Desktop on WSL2:

| Dataset | Bars | Load | Features | Signals + P&L | Persist | Peak memory |
|---|---|---|---|---|---|---|
| Real universe, 50 × 2,949 | 140k | 0.65 s | 0.06 s | 0.01 s | 2.1 s | 79 MB |
| Synthetic 500 × 2,520 (10 years) | 1.2M | – | 0.53 s | 0.15 s | 13.8 s | 178 MB |
| Synthetic 2,000 × 2,520 | 4.8M | – | 3.6 s | 1.0 s | 76 s | 2.5 GB before block writes |

The full real backtest, including the run row and the real tables, takes about **10 s**:
8.5 s of it is persistence.

### Where the time goes, and how to remove it

1. **Persistence dominates, by 15 to 20×.** The engine writes one signal row per
   (date, instrument) per run, O(T × N). Within that:
   - **Foreign-key checks are 88% of the insert cost into the real tables.** The same
     140k signal rows take 9.9 s with FKs and 1.2 s without. Each check takes a
     `FOR KEY SHARE` lock on the parent, and all 140k rows reference *the same*
     `strategy_run` row.
   - The fix is to enforce the relationship in the writer (it creates the run in the same
     transaction and only writes universe instruments) and drop the per-row FKs on the
     two bulk tables. Or partition outputs by run and attach each partition after one
     validation. Integrity is kept here at 50 names, where the cost is ~6 s.
   - Next: binary COPY (no float-to-text formatting), and storing signals only when they
     change (~1% of rows).
2. **Memory grew with the output size,** because the whole run's CSV was built in memory.
   Output is now streamed in blocks of 250k cells: 636 MB became 178 MB at 500 symbols.
3. **Features loop over instruments.** Each instrument costs O(T × W) because windows are
   summed independently, which is what makes batch and incremental bit-identical.
   Running sums (cumsum) would make it O(T) at the cost of exact equality. Instruments
   are independent, so the loop parallelises trivially across processes.
4. **1-minute bars.** At 2,000 symbols × 375 bars × 250 days, that is 190M bars a year.
   The panel no longer fits in memory, and persisting a signal per bar is pointless.
   Process per instrument or per day-chunk, keep the trailing window as state (which this
   design already isolates), and persist only target changes.
