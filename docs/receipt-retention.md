# Receipt retention and rollout

The Events database has two kinds of idempotency receipt: publish acceptance
(`events:publish`) and consumer-side processing (all other consumer names).
They age separately, using a single cutoff per kind and per pass.

- **Publish:** retain the existing setting `EVENTS_RECEIPT_RETENTION_DAYS`
  (default 90 days), at least 14 days and at least the configured hot-event
  retention. The pinned SDK v0.256.0 `src/outbox.js` (backoff and
  `markFailure`) waits at most ten minutes between ordinary retries or one
  hour for a 429, but **does not have a maximum retry age** for transient
  failures. `src/service-outbox.js` clears *sent* rows after seven days;
  it does not clear pending rows, including a service catching up after a
  week offline. The original assumption of a finite retry deadline therefore
  is not established: reducing the default to 14 days could let a late
  repeat of a deleted bulk or sandbox event add a second event. Keep the
  established horizon instead. A shorter unconditional guarantee needs a
  producer contract with a bounded retry age or another durable ID guard.
  The existing hot and archive ID checks remain independent guards: even
  when a receipt is gone, an event still stored in either tier answers
  duplicate with its original cursor. When neither a receipt nor a stored
  ID survives, the historical finite retention guarantee does not cover
  indefinite pending retries.
- **Consumer:** the default replay window is 365 days after receipt; a
  subscription can request 20 attempts with up to 24-hour backoffs
  (Events `server/config.js`, `server/api/subscriptions.js`,
  `server/worker.js`). That is 365 + 19 + 16 days' margin = 400 days.
  `EVENTS_CONSUMER_RECEIPT_RETENTION_DAYS` may name a longer time; the
  effective window is at least 400, replay retention + 35 days, hot
  retention, and the existing receipt setting. A deliberately extended or
  held/restored replay archive must use an appropriately longer configured
  window; ordinary retry timing does not bound arbitrary downtime or holds.
  Existing environment names still work.

Migrations 0025 and 0026 build the two partial `processed_at` indexes
concurrently on PostgreSQL instead of holding a write lock for their build.
If either index is missing or invalid, receipt cleanup waits (the existing
retention error log names the problem) rather than scanning the table.
Repair an interrupted concurrent build before retrying the sweep.

The existing hourly timer and first after-listen tick alternate the two
kinds, selecting at most 2,000 expired rows per statement with a row-lock
skip. The deletion commits separately, uses a strict cutoff, and pauses
100 ms after a full batch before the next step; no row lock spans the
pause. A sweep runs at most 100 statements (200,000 deleted rows). A shorter
batch leaves rows locked by a competing cleaner to a future pass; the other
kind still gets its turn. The same process cannot overlap its own sweep and
stop cancels the next step. Separate processes may share work without
blocking on each other's selected rows.

At the default one-hour interval, one instance can remove **at most 4.8
million eligible rows in the first 24 hours** (24 passes × 200,000); eleven
million all-eligible rows would take at least 55 full passes. The live
table's age distribution and other workload determine the real count;
neither was inspected. The default publish window has not been shortened,
so receipts that remain within it will not be removed merely because the
table is large.

## Synthetic measurement

The fixture can run by `node test/receipt-retention.test.js` with PGlite,
or with the repository's native PostgreSQL test environment and
`EVENTS_TEST_STORE=pg`. For the latter the fixture seeds 200,000 expired
receipts, two boundary receipts, observes real autocommit statements, then
opens two independent child processes against a separate fixture for the
concurrent case. Both age-index plans are measured using EXPLAIN ANALYZE
BUFFERS in a rolled-back test transaction before actual cleanup.

Isolated PostgreSQL 18.7 (loopback only, local synthetic rows,
fsync/synchronous_commit off): exactly 100 full deletes of 2,000 rows,
client median 8.96 ms, p95 48.72 ms, max 228.22 ms and shortest pause 99.47
ms. The first publish and consumer EXPLAIN plans used their respective
partial age indexes under Limit/LockRows followed by nested-loop/Tid Scan;
execution was 6.001 ms (6,018 shared hits) and 6.122 ms (6,021 shared hits).
The two independent cleaners removed 92,000 + 108,000 old rows, all and
only the eligible rows. These are test-system measurements, not live
database latency promises or observations of production eligibility.
