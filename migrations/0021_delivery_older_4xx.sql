-- phase: expand
-- no-transaction
-- An older 4xx is an existence check, not a scan of a subscription's successful delivery history.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deliveries_older_4xx ON deliveries (subscription_id, created_at DESC) WHERE last_status BETWEEN 400 AND 499;
