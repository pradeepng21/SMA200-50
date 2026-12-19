# Ingestion and data quality

## How a load works

`trendpipe ingest` (or `make backfill`) runs these steps:

1. Take the source's advisory lock, so a second concurrent run is refused. Mark any
   `running` row left behind by a crashed process as failed.
2. Refresh the NSE calendar and work out the **last final session**. Before 20:00 IST,
   today's bar is still live and is not stored.
3. For each instrument, the window runs from the day after its last stored bar to the last
   final session. An instrument that is already current makes **no request at all**.
4. Fetch concurrently: 4 threads share a 2 requests/second limiter, with up to 5 attempts
   per symbol using full-jitter exponential back-off. An empty response for a window that
   contains completed sessions counts as a failure, not as "no data".
5. For each instrument, in **one transaction**:
   - convert to as-traded prices
   - set aside empty rows and duplicates
   - `INSERT … ON CONFLICT DO NOTHING`
   - store corporate actions
   - recompute adjustment factors
   - run the series checks
   - upsert issues and auto-resolve cleared ones
   - rebuild the instrument's clean bars
   - record the outcome

   A crash loses at most the instrument in flight, and the next run resumes exactly there.

### As-traded prices

Yahoo's `Close` is divided by every split that happened after it, **as of the moment of
the request**. Stored as-is, the same date downloaded before and after a split would
differ, and an incremental history would mix both conventions. Each response lists the
splits it applied, so the loader multiplies them back out:

```
as_traded(t) = vendor(t) × Π split ratios with ex_date > t
```

The result is the price that actually traded, and it is identical whenever it is fetched.
That is what makes the raw layer safe to load incrementally. `vendor_close` and
`split_multiplier` stay in the row, so the conversion can be audited. Requests always run
through today, so the response includes every split the vendor has applied. RELIANCE on
2017-09-06 comes back as ₹375 and is stored as ₹1,504.

Adjustment is then done in the clean layer from our own factors: `1/ratio` for a split,
`1 − dividend/previous close` for a dividend.

## Checks

| Check | Kind | Severity | Catches |
|---|---|---|---|
| `empty_bar` | batch | warn | A vendor row with no prices. Not stored, so it is requested again while it is the latest date. |
| `duplicate` | batch | warn if identical, error if conflicting | The same date twice in one response. The first version is stored; every version is kept in the issue. |
| `vendor_restatement` | batch | warn | Different values offered for a stored date. Stored values are kept. |
| `missing_value` | row | error | Some, but not all, of the OHLC fields are missing |
| `non_positive_price` | row | error | Any price ≤ 0 |
| `ohlc_consistency` | row | error | `low ≤ open, close ≤ high` violated |
| `off_calendar` | row | error | A bar on a weekend or holiday |
| `stale_bar` | row | error | O = H = L = C = previous close with zero volume: a vendor-filled bar, not a trade |
| `price_spike` | return | error | A move above 25% that reverts within 3 sessions: bad ticks |
| `extreme_return` | return | warn | A daily move above 20% after adjustment, without a reversal |
| `stale_run` | return | warn | The same close 5 sessions in a row |
| `vendor_mismatch` | return | warn | Our adjusted return differs from the vendor's by more than 0.5%. Hints at a corporate action we missed. |
| `calendar_gap` | coverage | warn | A regular session with no bar |
| `corporate_action` | factors | warn | A dividend too large to be real (≥ 50% of the previous close). Its factor is not applied. |

- **error = quarantined.** The row stays in raw, is excluded from `bar_daily`, and is
  listed until a human accepts it (`trendpipe dq accept ID --note …`) or it is resolved.
  Rows that would break the clean layer's CHECK constraints cannot be accepted.
- **warn = reported, not blocking.** A real crash (the COVID low, 23 Mar 2020) must not be
  hidden from the strategy.
- **Return checks run on adjusted prices and on rows that passed the row checks.** A 1:2
  split is not a −50% "return", and one zero price does not blame its neighbours.
- **Every check writes a `dq_check_run` row on every load**, including when nothing failed.
- **Thresholds live in `config/strategy.yaml`.** `trendpipe dq recheck` re-runs every check
  over stored history without fetching.

## What the first real backfill found

52 instruments from 2015-01-01 to 2026-12-14: 146,131 bars stored in 29 seconds, 122
quarantined.

| Finding | Check |
|---|---|
| **15 Jan 2026 was an NSE holiday.** Yahoo served a bar for every stock anyway, with O=H=L=C=previous close and volume 0. | `off_calendar` (51 instruments) |
| **18 Mar 2025:** the same kind of vendor-filled bar for 50 stocks, on a day `^NSEI` traded normally | `stale_bar` |
| **NIFTYBEES 19–20 Dec 2019:** two sessions at a tenth of the real price, right after a 1:10 split | `price_spike` (2 bars) |
| **13 Feb and 29 Mar 2019** are missing from Yahoo for 49 instruments | `calendar_gap` |
| **14 Dec 2026** had no prices yet for 8 instruments. They were not stored and get re-requested; the second run fetched only those 8. | `empty_bar` |
| **INFY 15 Jun 2015:** a 1:1 bonus and a dividend on the same day. The first version of the factor code divided the post-bonus dividend by the pre-bonus close. | `vendor_mismatch`, now fixed |
| COVID crash, SBI recapitalisation (2017), Adani/Hindenburg (2023), election day (2024) | `extreme_return`: real moves, correctly *not* quarantined |

## Where bad data still gets through

- **Corporate actions the vendor never recorded.** The TMPV demerger (14 Oct 2025, −40%)
  and Adani Enterprises' 2015 demerger (−39%) have no Yahoo action, and Yahoo's adjusted
  close doesn't account for them either, so `vendor_mismatch` stays quiet. They are
  reported as `extreme_return` but stay in the series, and they will distort those two
  names' moving averages. The fix is a manually curated corporate-action file using the
  exchange's published cost-split ratios. The schema already supports
  `action_type = 'demerger'`.
- **TRENT on 1 Jan 2026 (−33%)** is reported but not explained by any recorded action.
  It needs checking against the exchange.
- **A wrong-but-plausible print** (for example, a close off by 3%) passes every check.
  Only a second source would catch it: NSE bhavcopy through jugaad-data, reconciled
  per bar.
- **Yahoo applying a split a day late**, after the bar was stored, would store that bar
  split-adjusted. The next day's return check would flag the jump, but nothing corrects
  it automatically.
- **Holidays beyond the calendar library's coverage** (2026 at the moment) would look
  like sessions, and their absence would be reported as gaps. The loader logs a warning
  when asked to go past the covered years.
