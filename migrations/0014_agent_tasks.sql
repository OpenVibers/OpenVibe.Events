-- phase: expand
-- The agent task bridge (agent plan section 19, 12-17): tasks a worker claims over MCP at
-- POST /mcp/agents (server/agents-bridge.js). A task body lives here and comes back only to a
-- live claim; claim answers carry ids and kinds only. Leases are epoch milliseconds from the
-- service clock: an expired lease requeues its task at the next claim. Claims are idempotent
-- by batch_id (per worker), submissions and progress by request_id (per worker). The enqueue
-- side is idempotent on its request_id. A submitted task is terminal (completed/unverified/
-- blocked) and keeps who claimed it for the record; account-data erasure clears that linkage.
CREATE TABLE agent_tasks (
    id text COLLATE "C" PRIMARY KEY,
    kind text COLLATE "C" NOT NULL,
    payload text NOT NULL,
    status text COLLATE "C" NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'claimed', 'completed', 'unverified', 'blocked')),
    revision bigint NOT NULL DEFAULT 1,
    claimed_by text COLLATE "C",
    claim_token_hash text COLLATE "C",
    lease_expires_at bigint,
    outcome text COLLATE "C",
    result_body text,
    evidence text,
    enqueue_request_id text COLLATE "C",
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    completed_at bigint
);
CREATE INDEX agent_tasks_claimable ON agent_tasks (created_at) WHERE status = 'queued';
CREATE INDEX agent_tasks_worker_lease ON agent_tasks (claimed_by, lease_expires_at) WHERE status = 'claimed';
CREATE INDEX agent_tasks_token ON agent_tasks (claim_token_hash) WHERE claim_token_hash IS NOT NULL;
CREATE UNIQUE INDEX agent_tasks_enqueue_once ON agent_tasks (enqueue_request_id) WHERE enqueue_request_id IS NOT NULL;

CREATE TABLE agent_batches (
    worker text COLLATE "C" NOT NULL,
    batch_id text COLLATE "C" NOT NULL,
    task_ids text NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (worker, batch_id)
);

CREATE TABLE agent_requests (
    worker text COLLATE "C" NOT NULL,
    request_id text COLLATE "C" NOT NULL,
    response text NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (worker, request_id)
);
