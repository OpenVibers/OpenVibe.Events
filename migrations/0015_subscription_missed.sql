-- phase: expand
-- A paused (disabled) subscription gets no fan-out, so the events published meanwhile had no delivery for it and its
-- resume dropped them without a word. missed_after_seq is the last position before the pause (the earliest, while a
-- gap is still open): POST /api/v1/subscriptions/:id/enable reports the gap and delivers or discards it only when the
-- owner says so (store.resolveMissed). NULL = no known gap (never paused, or paused before this column existed).
ALTER TABLE subscriptions ADD COLUMN missed_after_seq bigint;
