-- phase: expand
-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_receipts_consumer_age ON idempotency_receipts (processed_at) WHERE consumer <> 'events:publish';
