# Design notes

How the pipeline is built, what it costs, where it stops scaling, and what going live
would take. The measured numbers are from this repository: Docker Desktop on WSL2, a
laptop, the real 50-name universe and synthetic universes of up to 2,000 names.

## 1. Trade-offs

| Decision | Why | Cost |
|---|---|---|
| **Raw prices stored as traded.** Yahoo's split adjustment is undone at ingest using the splits in the same response. | Yahoo adjusts history as of the request, so the same date fetched before and after a split differs. As-traded prices are fetch-time invariant, which makes incremental loading safe. | Raw isn't byte-identical to the vendor's. The vendor's values are kept beside it (`vendor_close`, `split_multiplier`), so the conversion stays auditable. |
| **Raw is insert-only; restatements are reported, not applied** | A vendor can never silently rewrite history | A genuine vendor correction needs a deliberate refresh path, which isn't built |
| **Quarantine only hard failures and confirmed spikes; report extreme moves** | A real −28% day (Adani 2023) must reach the strategy. Hiding it would be worse than a bad tick. | Spike confirmation needs bar t+1, so **cleaning is two-sided**. A re-run backtest can differ from what a live run saw. Stored live outputs are never rewritten. |
| **Rebuild each instrument's clean history on every load** | Simple and obviously correct: a new dividend changes every earlier factor anyway | O(history) per load. Fine at 3,000 bars per name; not at 1-minute bars (§2). |
| **Rolling statistics window by window (`sliding_window_view`), not as running sums** | Batch and incremental give **bit-identical** output: tested exactly, and 0 of 229,632 rows differ on real data | O(T × W) instead of O(T) per instrument. 3.6 s of features at 2,000 names × 10 years. |
| **One code path: incremental = the batch function on the trailing 203 bars** | There is no second implementation to drift out of sync | Each incremental step re-reads its window from the database: 82 ms for 50 names |
| **Persist every (date, instrument) signal per run, with foreign keys** | Any number traces to its run, config hash, code version and an input hash | Persisting is 8.5 s of the 9.7 s backtest. Per-row FK checks are 88% of insert time: 9.9 s with them, 1.2 s without, for 140k rows. Kept at 50 names. |
| **Offsets in PostgreSQL, committed with the session's outputs; transactional outbox** | Exactly-once *effects* with only one store to reason about. Killed at 1–99% of the stream, the consumer reproduces 7 tables row for row. | Output delivery is at-least-once. Downstream must dedupe on the key (`run:date:symbol`). |
| **The session is the unit of work, closed by explicit end-of-session markers** | Deterministic close; out-of-order and late handling are well defined | A producer that dies mid-session stalls the consumer. A real feed needs a time-based watermark. |
| **Risk breaches reject, never clip** | A clipped order hides that a limit was hit; a rejection is logged with the limit and the observed value | Interactions between checks: a stale name kept at its old weight can push gross exposure over 100% and get the day's buys rejected |
| **The API reads only PostgreSQL**; the consumer writes its lag and heartbeat there | Health doesn't depend on the broker; the API holds read-only connections | Lag is as fresh as the last heartbeat (≤ 5 s) |

## 2. What breaks first at 2,000 symbols on 1-minute bars

The scale: 2,000 symbols × 375 bars a session × 250 sessions is about **190M bars a year**,
against 150k bars in total today. In the order they would fail:

1. **The data source.** Yahoo serves 1-minute bars only for recent weeks. At the
   configured 2 requests a second, one pass over 2,000 symbols takes 17 minutes. This
   needs a vendor or broker feed (for example, a websocket of ticks aggregated into bars),
   and ingestion becomes streaming rather than polling.
2. **Every load rewrites everything.** Each load rebuilds an instrument's whole clean
   history, ~94k bars a year per name. The incremental planner also finds each
   instrument's last date with `max(trade_date) … GROUP BY instrument_id`, which scans the
   whole table. Fixes:
   - append clean bars and apply adjustment factors at read time (a join to
     `adjustment_factor`, or a continuous aggregate)
   - keep a per-instrument watermark row
   - TimescaleDB chunks of 1 day, compressed after a week
3. **The engine's memory and output volume.** One float64 [T × N] array for a year is
   1.5 GB, and the engine holds more than ten of them.
   - At daily bars, 2,000 names × 10 years already peaked at 2.5 GB before streaming
     the writes.
   - Persisting a signal row per bar and instrument is 190M rows per run-year. At the
     measured 135k rows/s (no constraints) that's about 23 minutes, and hours with
     per-row FKs.
   - Fixes: process in time chunks while carrying the 203-bar window (the design already
     isolates it); persist only decisions and changes; drop per-row FKs on bulk tables,
     or partition them by run; keep research outputs in a columnar file format.
4. **The live consumer.** Today one consumer re-reads the trailing window from the
   database every session: 0.2 s at 50 names, so several seconds per minute at 2,000.
   That leaves no headroom to catch up after a restart. Fixes:
   - keep windows in memory and snapshot them every N sessions; recovery = snapshot +
     replay from the stored offsets
   - split into feature workers per partition (a consumer group, each instance owning
     its partitions' offsets) and one portfolio aggregator, because 1/σ normalisation
     needs the whole cross-section
5. **The strategy itself.** A 50/200 SMA on 1-minute bars is a 50-minute strategy, and
   daily drift rebalancing becomes 375 rebalances a day. In practice 1-minute bars would
   be used to *execute* daily decisions, not to change their horizon.

## 3. Taking it to live trading with a broker

The consumer already produces what a trading system needs: risk-checked order intents
with idempotency keys, written atomically with the state behind them. Going live means
adding what sits on either side of it.

**Market data.**
- Replace the replay with the broker's live feed (Kite Connect's websocket, for example).
  A bar builder publishes as-traded bars and session markers at the close.
- Corporate actions must then be applied live: refresh actions before the open, and
  rescale the in-memory windows on ex-dates.
- Load point-in-time index membership and the broker's instrument tokens, through the
  existing `vendor_symbol` table.
- Before trading, confirm each close against a second source, such as the NSE bhavcopy.
  That closes the "spike only caught the next day" gap.

**From weights to orders.**
- Convert target weight × NAV / price to whole shares, respecting tick size, price bands
  and a minimum order size.
- Add a no-trade band. The spec's daily drift rebalancing produces many tiny orders
  (7.4× turnover a year), and real Indian delivery costs exceed the assumed 10 bps:
  STT alone is 0.1% a side.
- "Trade at the open" maps naturally to NSE's pre-open call auction (orders entered
  9:00–9:08), whose clearing price *is* the open.

**Order router** (a new service consuming `orders.intents`):
- A per-order state machine: new → placed → partially filled → filled, rejected or
  cancelled.
- Broker order IDs, fills and fees stored as `NUMERIC`.
- The intent key (shortened) becomes the broker order tag, so a restarted router never
  places an order twice.
- Respect the broker's order-rate limits.
- Daily access-token renewal is an operational job, with credentials held in a secrets
  store, not in `.env`.

**Reconciliation and P&L.**
- Every morning and after the open: broker holdings and cash vs `position`. Any break
  halts new orders until it's explained.
- P&L from fills and real charges, with slippage measured against the auction price,
  next to the model P&L that `/pnl` already serves.

**Risk and operations.**
- The pre-trade checks gain:
  - order notional and quantity limits (as a fraction of ADV)
  - limit-price-within-band
  - maximum orders per day
  - a daily loss limit
  - a manual **kill switch** that the router checks before every order
- `/health` feeds alerting on lag, heartbeat, rejected orders and reconciliation breaks.
- Rollout runs in shadow mode first (orders generated and compared with simulated
  fills), then live with small capital.
- Bitemporal bars (valid time plus knowledge time) make every live decision replayable
  exactly as it was made.
