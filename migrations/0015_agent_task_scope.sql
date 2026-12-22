-- phase: expand
-- One owner per piece of work (plan card 28, AGENTS-UX-04): a task may name the work it touches
-- (`scope_key`, e.g. `OpenVibe.Codes:feat/x`). Two tasks with the same key are never claimed at the
-- same time: a claim skips a queued task whose key another live claim holds, and this partial unique
-- index refuses a second claimed row for one key even when two claims race. A finished or expired claim
-- frees the key. Tasks without a key behave as before.
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS scope_key text COLLATE "C";
CREATE UNIQUE INDEX IF NOT EXISTS agent_tasks_one_owner_per_scope ON agent_tasks (scope_key)
    WHERE status = 'claimed' AND scope_key IS NOT NULL;
