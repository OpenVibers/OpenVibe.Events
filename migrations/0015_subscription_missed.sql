-- phase: expand
-- A paused (disabled) subscription gets no fan-out, so the events published meanwhile had no delivery for it and its
-- resume dropped them without a word. The gap is the positions after missed_after_seq (the last one before the pause; the
-- earliest while a gap is still open) up to missed_until_seq (the last one before the resume; NULL while paused). Both
-- are taken under the sequence row's lock, as every publish takes it before reading the enabled subscriptions, so they
-- are exact in either commit order (store.setEnabled). POST /api/v1/subscriptions/:id/enable reports the gap and delivers
-- or discards it only when the owner says so (store.resumeSubscription). NULL = no known gap (never paused, or paused
-- before these columns existed); an app's revocation clears it.
ALTER TABLE subscriptions ADD COLUMN missed_after_seq bigint;
ALTER TABLE subscriptions ADD COLUMN missed_until_seq bigint;
