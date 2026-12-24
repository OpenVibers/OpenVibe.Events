'use strict';
/**
 * The agent task bridge (agent plan section 19, 12-17): an MCP server at POST /mcp/agents
 * (Streamable HTTP, stateless — no server-initiated stream) where a worker pulls claimed work,
 * designed so the owner's ChatGPT dot can pull tasks itself instead of being typed into a chat.
 *
 * Tools (the whole surface):
 *
 *   claim_tasks { batch_id?, limit?, request_id? }   at most 6 active leases per worker; answers
 *                                                    ids and kinds only, never a payload (a notice).
 *                                                    A repeated request_id (no batch_id) replays like
 *                                                    a batch: same tasks, rotated tokens, none added.
 *   get_task { claim_token }                         the payload, only to the live claim's worker.
 *   report_progress { claim_token, request_id? }     renews the lease.
 *   submit_result { claim_token, revision, outcome, body, evidence, request_id? }
 *                                                    terminal (completed|unverified|blocked), exact
 *                                                    revision only; publishes agents.task.completed@1.
 *
 * Rules: a lease that expires requeues its task at the next claim; a claim belongs to one worker
 * (another worker presenting the token is refused); claims are idempotent by batch_id (a replay
 * rotates the batch's tokens and returns the same tasks still leased by that claim — the old tokens die);
 * submit/progress are idempotent by request_id (per worker, the stored answer replays and nothing
 * is published twice); enqueues are idempotent on their request_id. A submit retry must carry the
 * identical terminal receipt (task, revision, outcome, body and evidence), or a reused request_id
 * is refused as request_conflict. A finished task refuses a different request_id as
 * already_submitted with its stored outcome, never counting the verdict twice (its finished claim
 * token hash is kept only to answer that refusal). Claim tokens are stored hashed.
 * One owner per piece of work (plan card 28): a task may carry a scope_key, `<repo>:<branch>`;
 * while one live claim holds a key, no other task with that key is handed out — not to another
 * worker, not twice in one batch. Finishing or an expired lease frees the key; a unique index on
 * claimed rows refuses a racing second owner (the loser gets scope_contended and claims again).
 * A task's queued, built, imported, merged and deployed states live in an append-only per-task log
 * (`agent_task_states`): queued is recorded at enqueue, other states by the real source with its
 * exact head SHA through POST /internal/agent-tasks/:id/states; GET includes the whole state_log.
 *
 * Auth, two modes for the worker tools:
 *   - a first-party service token holding events.agents.work (the tests' and internal pullers' mode;
 *     developer-app tokens are never a worker);
 *   - the dot's scoped OAuth token: Network's public-client kind (private issuer, scope claim),
 *     accepted only for client_id 'dot' with the agents.tasks scope (Network PR, M15).
 * The enqueue side (/internal/agent-tasks) is service tokens with events.agents.enqueue only.
 *
 * Doorbell: none yet. The dot has no MCP subscription to ring, so it pulls on its schedule (the
 * plan's other branch); enqueueing logs one line so the pull's cause is visible in Events' log.
 */
const crypto = require('crypto');
const express = require('express');
const { ids, validate, capabilities, http } = require('openvibe-contracts');
const { CAPS, allows } = require('./auth');

const MAX_LEASES = 6;
const MAX_BODY_BYTES = 64 * 1024;
const KIND_RE = /^[a-z][a-z0-9_.-]{0,63}$/;
const SCOPE_REPO_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/;
const SCOPE_BRANCH_PART_RE = /^[A-Za-z0-9_+@-][A-Za-z0-9._+@-]*$/;
const SCOPE_KEY_MAX = 200;
const SUBJECT_RE = /^usr_[0-9A-HJKMNP-TV-Z]{26}$/;
const OUTCOMES = ['completed', 'unverified', 'blocked'];
const TASK_STATES = ['queued', 'built', 'imported', 'merged', 'deployed'];
const SOURCE_RE = /^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,99}$/;
const HEAD_SHA_RE = /^[0-9a-f]{40}([0-9a-f]{24})?$/i;
const PROTOCOL_VERSION = '2024-11-05';
const BATCH_LOCK_CLASS = 4554; // the advisory lock class for claim batches (two-key form: apart from bigint locks)

class ToolError extends Error {
    constructor(code, message, details = null) {
        super(message);
        this.code = code;
        this.details = details;
    }
}

const hashToken = (token) => crypto.createHash('sha256').update(String(token)).digest('hex');
const parseSource = (value) => (typeof value === 'string' && SOURCE_RE.test(value) ? value : null);
const parseHeadSha = (value) => (typeof value === 'string' && HEAD_SHA_RE.test(value) ? value.toLowerCase() : null);
const newClaimToken = () => crypto.randomBytes(32).toString('hex');
const iso = (ms) => new Date(ms).toISOString();

/**
 * The canonical scope_key, or null when the value is not one. Grammar: `<repo>:<branch>`, exactly one
 * colon, at most 200 characters. The repo is a GitHub repository name (a letter or digit, then letters,
 * digits, `.`, `_`, `-`; not `.git`-suffixed) and is folded to lower case, because GitHub names are
 * case-blind and one repo must not get two owners by spelling. The branch is a git ref name kept as is:
 * `/`-separated parts of letters, digits and `. _ + @ -`, no part empty or starting with `.` or ending in
 * `.lock`, no `..`, not starting with `-`. Anything that is not a string (a number, an array, an object)
 * is refused rather than coerced.
 */
function parseScopeKey(value) {
    if (typeof value !== 'string' || value.length > SCOPE_KEY_MAX) return null;
    const colon = value.indexOf(':');
    if (colon < 0 || value.indexOf(':', colon + 1) >= 0) return null;
    const repo = value.slice(0, colon);
    const branch = value.slice(colon + 1);
    if (!SCOPE_REPO_RE.test(repo) || /\.git$/i.test(repo) || /^\.+$/.test(repo)) return null;
    if (!branch || branch.startsWith('-') || branch.includes('..') || branch === '@') return null;
    for (const part of branch.split('/')) {
        if (!SCOPE_BRANCH_PART_RE.test(part) || part.endsWith('.lock') || part.endsWith('.')) return null;
    }
    return `${repo.toLowerCase()}:${branch}`;
}

const TOOLS = [
    {
        name: 'claim_tasks',
        description: 'Claim up to 6 queued tasks (at most 6 active leases per worker). A task whose scope_key another live claim holds is skipped (one owner per piece of work). Returns task ids, kinds, scope keys, revisions, claim tokens and lease deadlines only — never payloads; call get_task for a body. Replaying a batch_id, or a request_id sent without a batch_id, returns the same still-leased tasks with rotated tokens and claims nothing more.',
        inputSchema: {
            type: 'object', additionalProperties: false,
            properties: {
                batch_id: { type: 'string', minLength: 1, maxLength: 128 },
                limit: { type: 'integer', minimum: 1, maximum: 6 },
                request_id: { type: 'string', minLength: 1, maxLength: 128 },
            },
        },
    },
    {
        name: 'get_task',
        description: 'Read the claimed task body. Only the worker holding the live claim, and only while its lease runs.',
        inputSchema: {
            type: 'object', additionalProperties: false, required: ['claim_token'],
            properties: { claim_token: { type: 'string', minLength: 1, maxLength: 256 } },
        },
    },
    {
        name: 'report_progress',
        description: 'Renew the claim lease. Optional request_id makes the call idempotent.',
        inputSchema: {
            type: 'object', additionalProperties: false, required: ['claim_token'],
            properties: {
                claim_token: { type: 'string', minLength: 1, maxLength: 256 },
                request_id: { type: 'string', minLength: 1, maxLength: 128 },
            },
        },
    },
    {
        name: 'submit_result',
        description: 'Submit the terminal result for a claimed task: exact revision, outcome completed|unverified|blocked, a body, and evidence {model, effort, run_ref} from the run. Optional request_id makes the call idempotent only for an identical terminal receipt; reusing it for a different request is refused as request_conflict, and a finished task refuses a different request_id as already_submitted with its stored outcome.',
        inputSchema: {
            type: 'object', additionalProperties: false, required: ['claim_token', 'revision', 'outcome', 'body', 'evidence'],
            properties: {
                claim_token: { type: 'string', minLength: 1, maxLength: 256 },
                revision: { type: 'integer', minimum: 1 },
                outcome: { enum: OUTCOMES },
                body: { type: 'string', maxLength: MAX_BODY_BYTES },
                evidence: {
                    type: 'object', additionalProperties: false, required: ['model', 'effort', 'run_ref'],
                    properties: {
                        model: { type: 'string', minLength: 1, maxLength: 200 },
                        effort: { type: 'string', minLength: 1, maxLength: 200 },
                        run_ref: { type: 'string', minLength: 1, maxLength: 200 },
                    },
                },
                request_id: { type: 'string', minLength: 1, maxLength: 128 },
            },
        },
    },
];

function createAgentsBridge({ config, store, auth, clock = { now: () => Date.now() }, log = console }) {
    const db = store.db;
    const leaseMs = (config.agents && config.agents.leaseMs) || 600000;
    const now = () => clock.now();
    const resource = `${String(config.baseUrl || 'https://openvibe.events').replace(/\/$/, '')}/mcp/agents`;

    const q = {
        expire: db.prepare(`UPDATE agent_tasks SET status = 'queued', claimed_by = NULL, claim_token_hash = NULL,
            lease_expires_at = NULL, updated_at = ? WHERE status = 'claimed' AND lease_expires_at <= ?`),
        activeCount: db.prepare(`SELECT COUNT(*)::int AS n FROM agent_tasks WHERE status = 'claimed' AND claimed_by = ?`),
        // Claimable tasks: no key, or the oldest queued task of a key no live claim holds (expired leases
        // were requeued just before). Only the head of each key is a candidate, so LIMIT counts work that
        // can really be handed out: a second task on a key never takes the slot of another key's task.
        // A head another claim has locked is skipped, and its followers stay out because the head is
        // still queued in this statement's view, so a racing claim cannot take the key's second task.
        queued: db.prepare(`SELECT * FROM agent_tasks t WHERE t.status = 'queued' AND (t.scope_key IS NULL OR (
            NOT EXISTS (SELECT 1 FROM agent_tasks c WHERE c.status = 'claimed' AND c.scope_key = t.scope_key)
            AND NOT EXISTS (SELECT 1 FROM agent_tasks e WHERE e.status = 'queued' AND e.scope_key = t.scope_key
                AND (e.created_at < t.created_at OR (e.created_at = t.created_at AND e.id < t.id)))))
            ORDER BY t.created_at, t.id LIMIT ? FOR UPDATE OF t SKIP LOCKED`),
        byToken: db.prepare(`SELECT * FROM agent_tasks WHERE claim_token_hash = ? FOR UPDATE`),
        byId: db.prepare(`SELECT * FROM agent_tasks WHERE id = ?`),
        byIdForUpdate: db.prepare(`SELECT * FROM agent_tasks WHERE id = ? FOR UPDATE`),
        claim: db.prepare(`UPDATE agent_tasks SET status = 'claimed', claimed_by = ?, claim_token_hash = ?,
            lease_expires_at = ?, updated_at = ?, claimed_at = ? WHERE id = ?`),
        rotate: db.prepare(`UPDATE agent_tasks SET claim_token_hash = ?, updated_at = ? WHERE id = ?`),
        renew: db.prepare(`UPDATE agent_tasks SET lease_expires_at = ?, updated_at = ? WHERE id = ?`),
        expireOne: db.prepare(`UPDATE agent_tasks SET status = 'queued', claimed_by = NULL, claim_token_hash = NULL,
            lease_expires_at = NULL, updated_at = ? WHERE id = ? AND status = 'claimed'`),
        finish: db.prepare(`UPDATE agent_tasks SET status = ?, outcome = ?, result_body = ?, evidence = ?,
            lease_expires_at = NULL, updated_at = ?, completed_at = ? WHERE id = ?`),
        batchById: db.prepare(`SELECT * FROM agent_batches WHERE batch_id = ?`),
        batchMine: db.prepare(`SELECT * FROM agent_batches WHERE worker = ? AND batch_id = ?`),
        batchLock: db.prepare(`SELECT pg_advisory_xact_lock(${BATCH_LOCK_CLASS}, hashtext(?)) AS locked`),
        batchAdd: db.prepare(`INSERT INTO agent_batches (worker, batch_id, task_ids, created_at) VALUES (?, ?, ?, ?)`),
        requestGet: db.prepare(`SELECT response FROM agent_requests WHERE worker = ? AND request_id = ?`),
        requestAdd: db.prepare(`INSERT INTO agent_requests (worker, request_id, response, created_at) VALUES (?, ?, ?, ?)`),
        // One claim per (worker, request_id) at a time, held to the end of the transaction (PgBouncer-safe).
        requestLock: db.prepare(`SELECT pg_advisory_xact_lock(hashtextextended(?::text, 0))`),
        enqueueReplay: db.prepare(`SELECT * FROM agent_tasks WHERE enqueue_request_id = ?`),
        enqueueAdd: db.prepare(`INSERT INTO agent_tasks (id, kind, payload, status, revision, enqueue_request_id, scope_key, created_at, updated_at)
            VALUES (?, ?, ?, 'queued', 1, ?, ?, ?, ?)`),
        stateAdd: db.prepare(`INSERT INTO agent_task_states (task_id, state, source, head_sha, recorded_at)
            VALUES (?, ?, ?, ?, ?) RETURNING seq, state, source, head_sha, recorded_at`),
        stateGet: db.prepare(`SELECT seq, state, source, head_sha, recorded_at FROM agent_task_states
            WHERE task_id = ? AND state = ? AND source = ? AND head_sha = ?`),
        stateLog: db.prepare(`SELECT seq, state, source, head_sha, recorded_at FROM agent_task_states
            WHERE task_id = ? ORDER BY seq`),
    };

    const stateView = (row) => ({
        seq: Number(row.seq),
        state: row.state,
        source: row.source,
        head_sha: row.head_sha || null,
        recorded_at: iso(row.recorded_at),
    });

    const descriptor = (row, token) => ({
        task_id: row.id,
        kind: row.kind,
        scope_key: row.scope_key || null,
        revision: Number(row.revision),
        claim_token: token,
        lease_expires_at: iso(row.lease_expires_at),
    });

    /** The worker a request acts as, or null. Service-token mode first, then the dot's scoped OAuth token. */
    async function workerOf(req) {
        const header = String(req.headers.authorization || '');
        if (!header.startsWith('Bearer ')) return null;
        const token = header.slice(7).trim();
        if (!token) return null;
        try {
            const svc = await auth.verifyService(token);
            if (svc.ok) {
                if (/^app:/.test(String(svc.claims.sub))) return null;
                if (allows(svc.claims, CAPS.agentsWork).allowed) return String(svc.claims.sub);
                return null;
            }
        } catch { /* fall through to the scoped token */ }
        try {
            const user = await auth.verifyScopedUser(token);
            if (!user) return null;
            if (user.client_id !== 'dot') return null;
            if (!String(user.scope || '').split(/\s+/).includes('agents.tasks')) return null;
            if (!SUBJECT_RE.test(String(user.subject_id || ''))) return null;
            return String(user.subject_id);
        } catch {
            return null;
        }
    }

    /** A stored idempotent answer for (worker, request_id), or null. */
    async function replayOf(worker, requestId) {
        if (!requestId) return null;
        const row = await q.requestGet.get(worker, requestId);
        return row ? JSON.parse(row.response) : null;
    }

    async function remember(worker, requestId, response, taskId = null) {
        if (!requestId) return;
        try {
            await q.requestAdd.run(worker, requestId, JSON.stringify(response), now());
        } catch (err) {
            if (err && err.code === '23505') {
                throw new ToolError('request_conflict', 'this request_id was already used for a different request', taskId ? { task_id: taskId } : null);
            }
            throw err;
        }
    }

    /** The row behind a claim token, with the holder and lease rules applied. `t` is a transaction handle's db. */
    async function claimedRow(worker, token) {
        const row = await q.byToken.get(hashToken(token || ''));
        if (!row) throw new ToolError('claim_not_found', 'no live claim holds that token');
        if (row.claimed_by !== worker) throw new ToolError('wrong_worker', 'that claim belongs to another worker');
        if (row.status !== 'claimed') throw new ToolError('not_claimed', `the task is ${row.status}, not claimed`);
        if (row.lease_expires_at == null || Number(row.lease_expires_at) <= now()) {
            await q.expireOne.run(now(), row.id);
            throw new ToolError('lease_expired', 'the lease expired and the task was requeued; claim it again');
        }
        return row;
    }

    async function claimTasks(worker, args) {
        // batch_id keys a replay too, so it is a string as the schema says: coerced, {} and {"n":2} were one batch.
        const batchId = args.batch_id == null ? null : args.batch_id;
        if (batchId !== null && (typeof batchId !== 'string' || batchId.length < 1 || batchId.length > 128)) {
            throw new ToolError('invalid_params', 'batch_id must be a string of 1..128 characters');
        }
        let limit = MAX_LEASES;
        if (args.limit !== undefined) {
            if (!Number.isInteger(args.limit) || args.limit < 1) throw new ToolError('invalid_params', 'limit must be a positive whole number');
            limit = Math.min(args.limit, MAX_LEASES);
        }
        // A claim's request_id keys a replay, so it is taken as the schema says, a string: coerced, {} and {"n":2}
        // were one key ('[object Object]') and a new pull replayed the last one, rotating its tokens.
        const requestId = args.request_id == null ? null : args.request_id;
        if (requestId !== null && (typeof requestId !== 'string' || requestId.length < 1 || requestId.length > 128)) {
            throw new ToolError('invalid_params', 'request_id must be a string of 1..128 characters');
        }
        try {
            return await claimInTx(worker, batchId, limit, batchId ? null : requestId);
        } catch (err) {
            if (err && err.code === '23505' && /one_owner_per_scope/.test(String(err.constraint || err.message))) {
                throw new ToolError('scope_contended', 'another worker claimed the same scope_key at the same moment; claim again');
            }
            throw err;
        }
    }

    /**
     * The given tasks still leased to this worker by the claim being replayed (made at `claimedAt`), each with a new
     * token (the old ones die). A task whose lease expired and that was claimed again since belongs to that later
     * claim: replaying the older one must not rotate its token. A row claimed before claimed_at existed has none.
     */
    async function leasedAgain(worker, taskIds, claimedAt, t) {
        const out = [];
        for (const id of taskIds) {
            const row = await q.byIdForUpdate.get(id);
            if (row && row.status === 'claimed' && row.claimed_by === worker
                && (row.claimed_at == null || Number(row.claimed_at) === Number(claimedAt))) {
                const token = newClaimToken();
                await q.rotate.run(hashToken(token), t, id);
                out.push(descriptor(row, token));
            }
        }
        return out;
    }

    // A claim's request_id (sent without a batch_id) keys a replay the way a batch_id does: a retry after a lost
    // answer gets the same leased tasks back instead of a second set, which would sit leased to nobody who
    // knows of them and hold their scope_key until the lease ran out. Only task ids are stored, never tokens.
    // A retry that arrives while the first claim is still open (its client timed out) waits for it on a lock of
    // the pair, then reads what it stored: without the lock it saw no record yet, skipped the first claim's locked
    // tasks and answered an empty list, or claimed others and was refused as request_conflict at the insert.
    async function claimInTx(worker, batchId, limit, requestId) {
        return await db.tx(async () => {
            if (requestId) await q.requestLock.get(`agents.claim\n${worker}\n${requestId}`);
            // One claim per batch_id at a time: a retry sent while its first try is still claiming waits for it and
            // then replays that batch, instead of claiming beside it (an empty answer, or a 500 on the batch key).
            // The key is the batch_id alone, since a batch_id held by another worker is refused as batch_conflict.
            if (batchId) await q.batchLock.get(batchId);
            const t = now();
            await q.expire.run(t, t);
            if (requestId) {
                const stored = await q.requestGet.get(worker, requestId);
                if (stored) {
                    const prior = JSON.parse(stored.response);
                    if (!prior || !Array.isArray(prior.claimed_task_ids)) throw new ToolError('request_conflict', 'this request_id was already used for a different request');
                    return { tasks: await leasedAgain(worker, prior.claimed_task_ids, prior.claimed_at, t) };
                }
            }
            if (batchId) {
                const any = await q.batchMine.get(worker, batchId);
                if (!any) {
                    const other = await q.batchById.get(batchId);
                    if (other) throw new ToolError('batch_conflict', 'that batch_id belongs to another worker');
                } else {
                    // Idempotent replay: the same tasks still leased to this worker, tokens rotated.
                    return { tasks: await leasedAgain(worker, JSON.parse(any.task_ids), any.created_at, t) };
                }
            }
            const active = (await q.activeCount.get(worker)).n;
            const want = Math.min(limit, MAX_LEASES - active);
            if (want <= 0) return { tasks: [] };
            const rows = await q.queued.all(want);
            const out = [];
            const ids = [];
            for (const row of rows) {
                const token = newClaimToken();
                const lease = t + leaseMs;
                await q.claim.run(worker, hashToken(token), lease, t, t, row.id);
                ids.push(row.id);
                out.push(descriptor({ ...row, lease_expires_at: lease }, token));
            }
            if (batchId && ids.length) await q.batchAdd.run(worker, batchId, JSON.stringify(ids), t);
            if (requestId && ids.length) await remember(worker, requestId, { claimed_task_ids: ids, claimed_at: t });
            return { tasks: out };
        });
    }

    async function getTask(worker, args) {
        if (typeof args.claim_token !== 'string' || !args.claim_token) throw new ToolError('invalid_params', 'claim_token is required');
        return await db.tx(async () => {
            const row = await claimedRow(worker, args.claim_token);
            return {
                task_id: row.id,
                kind: row.kind,
                revision: Number(row.revision),
                payload: JSON.parse(row.payload),
                lease_expires_at: iso(row.lease_expires_at),
            };
        });
    }

    async function reportProgress(worker, args) {
        if (typeof args.claim_token !== 'string' || !args.claim_token) throw new ToolError('invalid_params', 'claim_token is required');
        const requestId = args.request_id == null ? null : String(args.request_id);
        const replay = await replayOf(worker, requestId);
        if (replay && Array.isArray(replay.claimed_task_ids)) throw new ToolError('request_conflict', 'this request_id was already used for a different request');
        if (replay) return replay;
        try {
            return await db.tx(async () => {
                const row = await claimedRow(worker, args.claim_token);
                const t = now();
                const lease = t + leaseMs;
                await q.renew.run(lease, t, row.id);
                const out = { task_id: row.id, lease_expires_at: iso(lease) };
                await remember(worker, requestId, out);
                return out;
            });
        } catch (err) {
            // A retry racing its first try: both missed the stored answer, the first committed, and the unique
            // (worker, request_id) key refused this one (its renewal rolled back). Answer as a later retry would.
            // A claim that took the same request_id meanwhile stays a conflict: its record is not a renewal.
            if (!requestId || !(err instanceof ToolError) || err.code !== 'request_conflict') throw err;
            const stored = await replayOf(worker, requestId);
            if (!stored) throw err;
            if (Array.isArray(stored.claimed_task_ids)) throw err;
            return stored;
        }
    }

    /** Publish agents.task.completed@1 internally (the usage rollup's shape). Kept outside the submit transaction:
     * the result stands either way, and an idempotent replay never publishes twice. */
    async function publishCompleted(row, evidence) {
        try {
            const payload = {
                task_id: row.id,
                kind: row.kind,
                revision: Number(row.revision),
                outcome: row.outcome,
                worker: row.claimed_by,
                evidence,
                completed_at: iso(row.completed_at),
            };
            const envelope = {
                event_id: ids.newId('event'), event_type: 'agents.task.completed', version: 1, source: 'events',
                actor: { type: 'service', id: 'events' }, timestamp: iso(now()),
                subject: { type: 'task', id: row.id }, visibility: 'internal', priority: 'important',
                trace_id: crypto.randomBytes(16).toString('hex'), payload,
            };
            const v = validate('events.event-envelope@1', envelope);
            if (!v.valid) { log.error(`[agents] completed envelope invalid: ${JSON.stringify(v.errors)}`); return; }
            if (capabilities.get('agents.task.completed')) {
                const p = validate('agents.task.completed@1', payload);
                if (!p.valid) { log.error(`[agents] completed payload invalid: ${JSON.stringify(p.errors)}`); return; }
            }
            await store.insertBatch([envelope], { publisher: 'svc:events', requestId: null });
        } catch (err) {
            log.error(`[agents] publishing agents.task.completed for ${row.id} failed: ${err.message}`);
        }
    }

    async function submitResult(worker, args) {
        if (typeof args.claim_token !== 'string' || !args.claim_token) throw new ToolError('invalid_params', 'claim_token is required');
        if (!Number.isInteger(args.revision) || args.revision < 1) throw new ToolError('invalid_params', 'revision must be a positive whole number');
        if (!OUTCOMES.includes(args.outcome)) throw new ToolError('invalid_params', `outcome must be one of ${OUTCOMES.join('|')}`);
        if (typeof args.body !== 'string' || Buffer.byteLength(args.body) > MAX_BODY_BYTES) throw new ToolError('invalid_params', `body must be text of at most ${MAX_BODY_BYTES} bytes`);
        const ev = args.evidence || {};
        for (const k of ['model', 'effort', 'run_ref']) {
            if (typeof ev[k] !== 'string' || !ev[k] || ev[k].length > 200) throw new ToolError('invalid_params', `evidence.${k} is required (at most 200 characters)`);
        }
        const evidence = { model: ev.model, effort: ev.effort, run_ref: ev.run_ref };
        const evidenceText = JSON.stringify(evidence);
        const requestId = args.request_id == null ? null : String(args.request_id);
        const result = await db.tx(async () => {
            const row = await q.byToken.get(hashToken(args.claim_token));
            if (!row) throw new ToolError('claim_not_found', 'no live claim holds that token');
            if (row.claimed_by !== worker) throw new ToolError('wrong_worker', 'that claim belongs to another worker');
            const stored = requestId ? await q.requestGet.get(worker, requestId) : null;
            if (stored) {
                const replay = JSON.parse(stored.response);
                const sameReceipt = OUTCOMES.includes(row.status) && replay && typeof replay === 'object'
                    && replay.task_id === row.id
                    && replay.status === args.outcome
                    && replay.revision === Number(row.revision)
                    && Number(row.revision) === args.revision
                    && row.outcome === args.outcome
                    && row.result_body === args.body
                    && row.evidence === evidenceText;
                if (sameReceipt) return { replay };
                throw new ToolError('request_conflict', 'this request_id was already used for a different request', { task_id: row.id });
            }
            if (OUTCOMES.includes(row.status)) {
                const outcome = row.outcome || row.status;
                throw new ToolError('already_submitted', `the task already finished with outcome ${outcome}`, {
                    task_id: row.id,
                    status: outcome,
                    outcome,
                    revision: Number(row.revision),
                });
            }
            if (row.status !== 'claimed') throw new ToolError('not_claimed', `the task is ${row.status}, not claimed`);
            if (row.lease_expires_at == null || Number(row.lease_expires_at) <= now()) {
                await q.expireOne.run(now(), row.id);
                throw new ToolError('lease_expired', 'the lease expired and the task was requeued; claim it again');
            }
            if (Number(row.revision) !== args.revision) {
                throw new ToolError('revision_mismatch', `the task is at revision ${Number(row.revision)}, not ${args.revision}`);
            }
            const t = now();
            await q.finish.run(args.outcome, args.outcome, args.body, evidenceText, t, t, row.id);
            const out = { task_id: row.id, status: args.outcome, revision: Number(row.revision) };
            await remember(worker, requestId, out, row.id);
            return { finished: { ...row, outcome: args.outcome, completed_at: t }, out };
        });
        if (result.replay) return result.replay;
        await publishCompleted(result.finished, evidence);
        return result.out;
    }

    const toolHandlers = {
        claim_tasks: claimTasks,
        get_task: getTask,
        report_progress: reportProgress,
        submit_result: submitResult,
    };

    const rpcError = (id, code, message) => ({ jsonrpc: '2.0', id: id === undefined ? null : id, error: { code, message } });
    const rpcResult = (id, result) => ({ jsonrpc: '2.0', id, result });

    async function handleMessage(worker, msg) {
        if (!msg || typeof msg !== 'object' || msg.jsonrpc !== '2.0' || typeof msg.method !== 'string') {
            return rpcError(msg && msg.id, -32600, 'invalid request: expected a JSON-RPC 2.0 message');
        }
        const isNotification = msg.id === undefined;
        const id = isNotification ? null : msg.id;
        try {
            switch (msg.method) {
                case 'initialize':
                    return isNotification ? null : rpcResult(id, {
                        protocolVersion: PROTOCOL_VERSION,
                        capabilities: { tools: {} },
                        serverInfo: { name: 'openvibe-agents', version: '1' },
                    });
                case 'notifications/initialized':
                case 'notifications/cancelled':
                    return null;
                case 'ping':
                    return isNotification ? null : rpcResult(id, {});
                case 'tools/list':
                    return isNotification ? null : rpcResult(id, { tools: TOOLS });
                case 'tools/call': {
                    const params = msg.params || {};
                    const fn = toolHandlers[params.name];
                    if (!fn) return isNotification ? null : rpcError(id, -32602, `unknown tool ${params.name}`);
                    const args = params.arguments && typeof params.arguments === 'object' ? params.arguments : {};
                    const out = await fn(worker, args);
                    if (isNotification) return null;
                    return rpcResult(id, {
                        content: [{ type: 'text', text: JSON.stringify(out) }],
                        structuredContent: out,
                    });
                }
                default:
                    return isNotification ? null : rpcError(id, -32601, `method not found: ${msg.method}`);
            }
        } catch (err) {
            if (err instanceof ToolError) {
                if (isNotification) return null;
                return rpcResult(id, {
                    content: [{ type: 'text', text: `${err.code}: ${err.message}` }],
                    structuredContent: { ok: false, error: err.code, message: err.message, ...(err.details || {}) },
                    isError: true,
                });
            }
            throw err;
        }
    }

    // POST /mcp/agents (Streamable HTTP, JSON in and out; GET/DELETE are 405: no server stream, no sessions).
    const mcpRouter = express.Router();
    mcpRouter.use(express.json({ limit: '128kb' }));
    mcpRouter.post('/', async (req, res, next) => {
        try {
            const worker = await workerOf(req);
            if (!worker) {
                res.set('WWW-Authenticate', `Bearer resource_metadata="${config.baseUrl}/.well-known/oauth-protected-resource", scope="agents.tasks"`);
                return res.status(401).json(rpcError(null, -32001, 'unauthorized: a service token with events.agents.work, or the dot OAuth token with scope agents.tasks'));
            }
            const body = req.body;
            const messages = Array.isArray(body) ? body : [body];
            const answers = [];
            for (const msg of messages) {
                const answer = await handleMessage(worker, msg);
                if (answer) answers.push(answer);
            }
            if (!answers.length) return res.status(202).end();
            return res.json(Array.isArray(body) ? answers : answers[0]);
        } catch (err) {
            return next(err);
        }
    });
    const methodNotAllowed = (_req, res) => res.status(405).set('Allow', 'POST').json(rpcError(null, -32000, 'this bridge is stateless: POST JSON-RPC only (the dot pulls on its schedule)'));
    mcpRouter.get('/', methodNotAllowed);
    mcpRouter.delete('/', methodNotAllowed);

    // The orchestrator side: enqueue (idempotent on request_id) and read a task's result.
    const enqueueRouter = express.Router();
    enqueueRouter.use(express.json({ limit: '128kb' }));
    enqueueRouter.use(auth.requireCap(CAPS.agentsEnqueue, { requireService: true }));
    enqueueRouter.post('/', async (req, res, next) => {
        try {
            const body = req.body && typeof req.body === 'object' ? req.body : {};
            const kind = typeof body.kind === 'string' ? body.kind : '';
            if (!KIND_RE.test(kind)) return http.sendProblem(res, 400, 'agents.invalid_kind', { detail: 'kind must be a lowercase slug (a-z, then letters, digits, _ . -)' });
            const payloadText = JSON.stringify(body.payload === undefined ? null : body.payload);
            if (Buffer.byteLength(payloadText) > MAX_BODY_BYTES) return http.sendProblem(res, 400, 'agents.payload_too_large', { detail: `payload must serialize to at most ${MAX_BODY_BYTES} bytes` });
            const requestId = body.request_id == null ? null : String(body.request_id);
            if (requestId !== null && (requestId.length < 1 || requestId.length > 128)) return http.sendProblem(res, 400, 'agents.invalid_request_id', { detail: 'request_id must be 1..128 characters' });
            const scopeKey = body.scope_key == null ? null : parseScopeKey(body.scope_key);
            if (body.scope_key != null && scopeKey === null) return http.sendProblem(res, 400, 'agents.invalid_scope_key', { detail: 'scope_key must be a string <repo>:<branch> of at most 200 characters: a GitHub repository name, one colon, then a git branch name (letters, digits and . _ + @ - in /-separated parts)' });
            const source = body.source == null ? 'enqueue' : parseSource(body.source);
            if (source === null) return http.sendProblem(res, 400, 'agents.invalid_source', { detail: 'source must be 1..100 characters naming the real source: letters, digits and . _ : @ / -' });
            const headSha = body.head_sha == null ? null : parseHeadSha(body.head_sha);
            if (body.head_sha != null && headSha === null) return http.sendProblem(res, 400, 'agents.invalid_head_sha', { detail: 'head_sha must be the exact 40- or 64-character hexadecimal commit SHA' });
            const replay = (existing) => res.status(200).json({ task_id: existing.id, kind: existing.kind, scope_key: existing.scope_key || null, revision: Number(existing.revision), status: existing.status });
            if (requestId) {
                const existing = await q.enqueueReplay.get(requestId);
                if (existing) return replay(existing);
            }
            const id = ids.newId('task');
            const enqueuedAt = now();
            try {
                await db.tx(async () => {
                    await q.enqueueAdd.run(id, kind, payloadText, requestId, scopeKey, enqueuedAt, enqueuedAt);
                    await q.stateAdd.get(id, 'queued', source, headSha, enqueuedAt);
                });
            } catch (err) {
                // A retry racing its first try: both missed the lookup, the first committed, and the unique
                // request_id index refused this insert. Answer the first try's task, as a later retry would.
                if (!requestId || !err || err.code !== '23505') throw err;
                const existing = await q.enqueueReplay.get(requestId);
                if (!existing) throw err;
                return replay(existing);
            }
            log.log(`[agents] task ${id} queued (kind ${kind}); no doorbell subscriber — the dot pulls on schedule`);
            return res.status(201).json({ task_id: id, kind, scope_key: scopeKey, revision: 1, status: 'queued' });
        } catch (err) {
            return next(err);
        }
    });
    enqueueRouter.post('/:id/states', async (req, res, next) => {
        try {
            const body = req.body && typeof req.body === 'object' ? req.body : {};
            if (!TASK_STATES.includes(body.state)) return http.sendProblem(res, 400, 'agents.invalid_state', { detail: `state must be one of ${TASK_STATES.join('|')}` });
            const source = parseSource(body.source);
            if (source === null) return http.sendProblem(res, 400, 'agents.invalid_source', { detail: 'source must be 1..100 characters naming the real source: letters, digits and . _ : @ / -' });
            const headSha = parseHeadSha(body.head_sha);
            if (headSha === null) return http.sendProblem(res, 400, 'agents.invalid_head_sha', { detail: 'head_sha must be the exact 40- or 64-character hexadecimal commit SHA' });
            const task = await q.byId.get(String(req.params.id));
            if (!task) return http.sendProblem(res, 404, 'agents.not_found', { detail: 'no such task' });
            let row = await q.stateGet.get(task.id, body.state, source, headSha);
            let status = 200;
            if (!row) {
                try {
                    row = await q.stateAdd.get(task.id, body.state, source, headSha, now());
                    status = 201;
                } catch (err) {
                    if (!err || err.code !== '23505') throw err;
                    row = await q.stateGet.get(task.id, body.state, source, headSha);
                }
            }
            if (!row) throw new Error('agent task state receipt disappeared after insert');
            return res.status(status).json({ task_id: task.id, ...stateView(row) });
        } catch (err) {
            return next(err);
        }
    });
    enqueueRouter.get('/:id', async (req, res, next) => {
        try {
            const row = await q.byId.get(String(req.params.id));
            if (!row) return http.sendProblem(res, 404, 'agents.not_found', { detail: 'no such task' });
            const stateLog = (await q.stateLog.all(row.id)).map(stateView);
            return res.json({
                task_id: row.id,
                kind: row.kind,
                scope_key: row.scope_key || null,
                status: row.status,
                revision: Number(row.revision),
                claimed_by: row.claimed_by,
                lease_expires_at: row.lease_expires_at == null ? null : iso(row.lease_expires_at),
                outcome: row.outcome,
                result_body: row.result_body,
                evidence: row.evidence ? JSON.parse(row.evidence) : null,
                created_at: iso(row.created_at),
                completed_at: row.completed_at == null ? null : iso(row.completed_at),
                state_log: stateLog,
            });
        } catch (err) {
            return next(err);
        }
    });

    // RFC 9728 protected-resource metadata: how a client finds Network (the authorization server) to get a token.
    function resourceMetadata(_req, res) {
        res.json({
            resource,
            authorization_servers: [config.issuer],
            scopes_supported: ['agents.tasks'],
            bearer_methods_supported: ['header'],
        });
    }

    return { mcpRouter, enqueueRouter, resourceMetadata };
}

module.exports = { createAgentsBridge, MAX_LEASES };
