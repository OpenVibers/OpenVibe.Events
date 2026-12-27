-- phase: expand
-- no-transaction
-- Most receipts are publishes. An age-ordered partial index lets each short
-- sweep visit only its own kind, even if the other kind has a longer lifetime.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_receipts_publish_age ON idempotency_receipts (processed_at) WHERE consumer = 'events:publish';
