-- phase: expand
-- no-transaction
-- The status aggregate only counts rows that are not delivered. Build online; the owner migration runner
-- has no transaction for this statement, and IF NOT EXISTS allows a separately prebuilt index.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deliveries_outstanding_counts ON deliveries (status) WHERE status <> 'delivered';
