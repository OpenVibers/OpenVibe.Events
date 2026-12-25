-- phase: expand
-- When the live claim on a task began. A replayed claim (its batch_id or request_id sent again) hands back
-- only the tasks that this same claim leased: a task whose lease expired and that was claimed again later
-- has another claimed_at, so a late replay of the older claim no longer rotates the newer claim's token.
-- Rows claimed before this column existed keep NULL and replay as before.
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS claimed_at bigint;
