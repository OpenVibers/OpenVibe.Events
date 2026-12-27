'use strict';

// SDK outbox retryable failures have no age cap (v0.256.0 src/outbox.js:
// markFailure and claim). Backoff tops out at 10 min, and a 429 pause at 1 h;
// a sender that was down for a week still catches up. Sent-only cleanup after
// 7 days does NOT cap pending sends. Keep the existing configured publish
// horizon (default 90 days, never shorter than 14 or hot retention), rather
// than asserting that all retries end within 14 days. Stored IDs are also
// checked in both event tiers, independently of the receipt.
const DEFAULT_PUBLISH_DAYS = 90;
const MIN_PUBLISH_DAYS = 14;
// Consumer delivery can replay through 365 days, then retry 20 times with
// 19 one-day gaps; 16 days of margin => 400. Extend if replay lasts longer.
const MIN_CONSUMER_DAYS = 400;
const REPLAY_MARGIN_DAYS = 35;
const DAY = 86400000;
const BATCH_SIZE = 2000;
const MAX_BATCHES = 100; // at most 200k per hourly pass; <= 4.8M/day/instance
const PAUSE_MS = 100;

function receiptDays({ retentionDays = 30, replayRetentionDays = 0,
    receiptRetentionDays = DEFAULT_PUBLISH_DAYS, consumerReceiptRetentionDays = MIN_CONSUMER_DAYS } = {}) {
    return {
        publish: Math.max(MIN_PUBLISH_DAYS, retentionDays, receiptRetentionDays),
        consumer: Math.max(MIN_CONSUMER_DAYS, replayRetentionDays + REPLAY_MARGIN_DAYS,
            retentionDays, receiptRetentionDays, consumerReceiptRetentionDays),
    };
}

async function pause(signal) {
    if (signal?.aborted) return;
    await new Promise(resolve => {
        const done = () => { clearTimeout(timer); signal?.removeEventListener('abort',done); resolve(); };
        const timer = setTimeout(done, PAUSE_MS);
        signal?.addEventListener('abort',done,{once:true});
    });
}

// Both predicates are literal so PostgreSQL can prove the matching partial
// index applies even when the cutoff is passed as a query parameter.
const DELETE_SQL = [
    "consumer = 'events:publish'", "consumer <> 'events:publish'",
].map(kind => `DELETE FROM idempotency_receipts WHERE ctid IN (
    SELECT ctid FROM idempotency_receipts WHERE ${kind} AND processed_at < $1
    ORDER BY processed_at LIMIT $2 FOR UPDATE SKIP LOCKED
) AND ${kind} AND processed_at < $1`);

async function pruneReceipts(db, { now, signal, ...config } = {}) {
    const days = receiptDays(config);
    const cutoffs = [now-days.publish*DAY, now-days.consumer*DAY];
    // A stable, valid cutoff per pass; neither an invalid clock nor an unsafe
    // age can turn an unknown limit into permission to erase receipts.
    if (!Number.isSafeInteger(now) || cutoffs.some(x=>!Number.isSafeInteger(x))) throw new Error('invalid receipt cutoff');
    // The bounded delete is autocommit even if an external caller has an
    // ambient transaction. Alternate kinds so a big publish backlog neither
    // uses all the work nor causes the much smaller consumer set to starve.
    return await db.detached(async () => {
        if (signal?.aborted) return 0;
        // An interrupted concurrent index build can leave an invalid index
        // behind. Do not fall back to hourly scans of the multi-million-row
        // table; the existing retention error log reports the missing index.
        const indexed = await db.many(`SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            WHERE i.indrelid=to_regclass('idempotency_receipts') AND i.indisvalid AND i.indisready
              AND c.relname IN ('idx_receipts_publish_age','idx_receipts_consumer_age')`);
        if (indexed.length!==2) throw new Error('receipt retention requires both valid age indexes');
        let total=0, kind=0;
        const done=[false,false];
        for(let batch=0;batch<MAX_BATCHES && !done.every(Boolean) && !signal?.aborted;batch++){
            if(done[kind]) kind=1-kind;
            const n=await db.exec(DELETE_SQL[kind],[cutoffs[kind],BATCH_SIZE]);
            total+=n;
            if(n<BATCH_SIZE) done[kind]=true;
            kind=1-kind;
            if(n===BATCH_SIZE && batch+1<MAX_BATCHES && !done.every(Boolean)) await pause(signal);
        }
        return total;
    });
}

module.exports={DEFAULT_PUBLISH_DAYS,MIN_CONSUMER_DAYS,receiptDays,pruneReceipts};
