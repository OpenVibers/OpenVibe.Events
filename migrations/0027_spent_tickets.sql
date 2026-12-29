-- phase: expand
-- Realtime tickets are single use (server/auth.js realtimeViewer). The jti of each accepted ticket is kept here until
-- the ticket expires, so a restart, or a second Events process on the same database, cannot accept it again: the
-- in-process set it replaces was forgotten on every restart, and an unexpired ticket then reopened its person's stream.
-- Only the jti and its expiry (epoch ms) are kept: no subject, no token. Expired rows are deleted as tickets are spent.
CREATE TABLE spent_tickets (
    jti text COLLATE "C" PRIMARY KEY,
    expires_at bigint NOT NULL
);
CREATE INDEX idx_spent_tickets_expiry ON spent_tickets (expires_at);
