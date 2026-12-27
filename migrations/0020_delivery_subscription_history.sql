-- phase: expand
-- no-transaction
-- Each subscription's recent window, latest row, and older failure check use bounded index probes.
-- created_at precedes seq because replayed older event sequences can have newer delivery creation times.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deliveries_subscription_history ON deliveries (subscription_id, created_at DESC, seq DESC, event_id DESC) INCLUDE (last_status);
