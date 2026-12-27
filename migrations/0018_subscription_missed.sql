-- phase: expand
-- A paused (disabled) subscription gets no fan-out, so the events published meanwhile had no delivery for it and its
-- resume dropped them without a word. Each pause is one row here: the positions after after_seq (the last one before
-- the pause) up to until_seq (the last one before the resume; NULL while paused). Only the paused intervals are a gap:
-- what was published while the subscription was on between two pauses was fanned out, and is never in one. Both ends are
-- taken under the sequence row's lock, as every publish takes it before reading the enabled subscriptions, so they are
-- exact in either commit order (store.setEnabled). POST /api/v1/subscriptions/:id/enable reports the gap and delivers or
-- discards it only when the owner says so (store.resumeSubscription). A deliver moves after_seq past what it resolved and
-- adds what it found lost there to expired (matching events moved to the replay tier) and pruned (positions gone from
-- both tiers), so an event it sent and retention later moved is never counted lost. No row = no known gap (never paused,
-- or paused before this table existed); an app's revocation deletes its rows.
CREATE TABLE subscription_gaps (
    subscription_id text COLLATE "C" NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
    after_seq bigint NOT NULL,
    until_seq bigint,
    expired bigint NOT NULL DEFAULT 0,
    pruned bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (subscription_id, after_seq),
    CHECK (until_seq IS NULL OR until_seq >= after_seq)
);
