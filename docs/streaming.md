# Live simulation (streaming)

```
 bar_daily ──replay──▶ bars.daily (3 partitions, keyed by symbol)
                         │  bars + a session_end marker on every partition
                         ▼
                  strategy consumer ──one transaction per session──▶ PostgreSQL
                         │                                             stream_bar, signal, target_weight,
                         │                                             portfolio_daily, order_intent,
                         │                                             risk_breach, position, outbox,
                         │                                             stream_session, consumer_offset
                         └──after commit: publish outbox──▶ orders.intents
```

## Producer: `trendpipe replay`

Publishes clean bars session by session, at `--speed` sessions per second. Each session's
bars go out keyed by symbol, so a symbol always lands on the same partition, in order.
They are followed by a `session_end` marker on **every** partition.

`--chaos` adds faults that must not change any result:
- 5% duplicate bars, sent either while the session is open or after it closed
- shuffled order within each session
- 3% of the next session's bars mixed into the current one (out of order)
- two garbage messages

`--late N` holds N bars back until after the next session's markers. Those **do**
change the result, by design.

Replay publishes **adjusted** prices from the clean layer. A real feed would send
as-traded prices, and the consumer would need Part A's corporate-action handling. A
corporate action during the live period would rescale history.

## Consumer: `trendpipe consume`

| Step | What happens |
|---|---|
| Start | Finds its live run by consumer group. Assigns partitions at the offsets **stored in PostgreSQL with that run**. Publishes any outbox rows left unpublished. |
| First session | No run yet: the first session to close becomes `live_start`. History before it is **batch-seeded** by the Part B backtest, and the run stays `running`. The run row is created in the same transaction as the seeded history, so nothing sees a half-seeded run, and a consumer killed mid-seed leaves nothing behind and seeds again on restart. |
| Each message | Validated (`messages.decode`), then classified by the assembler |
| Session closes | Once every partition has passed its marker, the session is applied in **one transaction** (below). |
| After commit | Publish the outbox, commit offsets to Kafka for monitoring only, write a heartbeat (lag, last session) |

### One transaction per session (`live.apply_session`)

1. Store the session's bars in `stream_bar`.
2. Run the **Part B incremental step** (`engine.runner.step`). The trailing window is read
   from the clean layer before `live_start` and from `stream_bar` after it. Signals,
   targets and P&L are written. P&L uses the **positions actually held**, after risk checks.
3. Run the pre-trade risk checks. Order intents (accepted and rejected), breaches and
   positions are written.
4. Queue the output messages in `outbox`.
5. Write `stream_session` (primary key run + date: a session can never apply twice) and
   the offsets to resume from.

### Message classification

| Case | Handling | Logged as |
|---|---|---|
| Same bar again, session open | First kept | `duplicate` |
| Same bar again, session closed (re-delivery, e.g. after a restart) | Compared with `stream_bar`: identical | `duplicate` |
| Bar arriving after its session closed, absent or different | Not applied; history is never rewritten | `late` |
| Bar older than one already seen on its partition | Buffered and applied in date order | `out_of_order` |
| Unparseable, non-positive price, OHLC not bracketing, unknown symbol | Skipped | `malformed` |

`stream_event` is keyed by (partition, offset, type), so re-reading after a restart
never logs an event twice.

### Why a restart changes nothing

- **Offsets live with the data.** The offsets are committed in the same transaction as the
  session they complete. After a crash the consumer resumes exactly where the database
  says it stopped.
- **Low-watermark offsets.** Tomorrow's bars may already be buffered when today closes.
  The stored offset per partition is the oldest message *not yet applied*. Everything
  from there is re-read, and what was already applied is recognised as a `duplicate`.
- **No in-memory state.** The engine's window comes from the database, so a fresh
  process computes exactly what the old one would have.
- **Transactional outbox.** Output messages are committed with the state they describe
  and published afterwards. A crash between commit and publish re-sends them on restart.
  Delivery is at-least-once, and every message has a stable key
  (`run:date:symbol`) for downstream deduplication.

Tests:
- `test_killed_and_restarted_consumer_stores_exactly_what_an_uninterrupted_one_does`
  crashes at 1%, 20%, 45%, 70% and 99% of the stream, restarts with a different
  partition interleaving, and compares 7 tables row by row.
- On real data in Docker: the consumer was killed after 3 of 10 sessions and restarted,
  and **0 of 229,632 rows** differ from the batch backtest (`trendpipe compare`).

## Pre-trade risk (`stream/risk.py`)

| Check | Rule | On breach |
|---|---|---|
| `stale_data` | The name needs a bar within `max_bar_age_sessions` (0: on the decision day itself) | Reject, in either direction |
| `per_name_cap` | Target ≤ 10% | Reject |
| `gross_cap` | Book after accepted trades ≤ 100% | Reject every buy for the session |

A rejected name keeps its current weight. Each breach goes to `risk_breach` with the
limit and the observed value, and each rejected intent to `order_intent` with its
reasons. The checks interact: a stale name kept at its old weight can push the book over
100%, and then the gross cap rejects that session's buys.

**On real data:** Yahoo has no 14 Dec 2026 bar for 8 stocks, so 5 orders were rejected
with `stale_data`.

## Performance

About **0.2 s per session** for 50 names, measured in Docker:
- apply: 150–250 ms, mostly database round trips
- publish: about 10 ms
- heartbeat: 2–4 ms

The heartbeat first took 1.7 s, because it asked the broker for high watermarks on every
call. It now reads the values librdkafka caches from fetch responses.

## Where it would break, or let bad data through

- **No spike detection on the stream.** A bad tick has to be confirmed by the next bar.
  The consumer only validates each message on its own, so a plausible bad print is
  traded on the day it arrives.
- **Session completeness depends on the producer's markers.** A producer that dies
  mid-session leaves the session open: the consumer waits, and lag grows, which
  `/health` shows. A real feed would need a time-based watermark ("close the session at
  16:00 with whatever arrived").
- **The session is the unit of work.** At 2,000 symbols on 1-minute bars, the per-bar
  engine step and the per-session transaction would have to move to micro-batches, with
  partitions consumed in parallel by a consumer group. Each instance would own its
  partitions and offsets, and a coordinator would close sessions.
