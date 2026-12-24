'use strict';
// The agent task bridge (12-17, M15, agent plan section 19): MCP worker tools at POST /mcp/agents
// and the orchestrator's /internal/agent-tasks. Lease cap 6, payloads only to a live claim (a claim
// answer is a notice: ids and kinds), wrong worker refused, expired leases requeue, revision must
// match exactly, batches/requests idempotent, and a submit publishes agents.task.completed@1 once.
const assert = require('assert');
const crypto = require('crypto');
const { serviceAuth } = require('openvibe-contracts');
const { ISSUER, privateKey, boot, request, serviceToken, appToken, userToken, suite } = require('./helpers');

const t = suite('agents-bridge');
const worker = serviceToken('dot', ['events.agents.work']);
const other = serviceToken('other', ['events.agents.work']);
const enqueueTok = serviceToken('ops', ['events.agents.enqueue']);
const DOT_SUBJECT = 'usr_01JAB2C3D4E5F6G7H8J9K0MNPQ';

/** The dot's scoped OAuth token: Network's private-issuer public-client kind (dock-tokens.js). */
function dotToken(scope = 'agents.tasks') {
    const now = Math.floor(Date.now() / 1000);
    return serviceAuth.signServiceToken({
        iss: `${ISSUER}/dock`, sub: 57, id: 57, subject_id: DOT_SUBJECT, client_id: 'dot', scope,
        aud: ['openvibe.network', 'openvibe.events'], iat: now, exp: now + 3600,
        jti: `tok_${crypto.randomBytes(8).toString('hex')}`,
    }, privateKey);
}

let h;
const rpc = async (token, method, params) => await request(h.base, 'POST', '/mcp/agents', {
    token, body: { jsonrpc: '2.0', id: 1, method, params },
});
const call = async (token, name, args) => {
    const r = await rpc(token, 'tools/call', { name, arguments: args });
    assert.strictEqual(r.status, 200, r.text);
    return r.body.result;
};
const toolErr = (result) => {
    assert.strictEqual(result.isError, true, JSON.stringify(result));
    return result.structuredContent.error;
};
const enqueue = async (kind, payload, requestId) => {
    const r = await request(h.base, 'POST', '/internal/agent-tasks', { token: enqueueTok, body: { kind, payload, request_id: requestId } });
    assert.ok(r.status === 201 || r.status === 200, r.text);
    return r;
};

t('boot', async () => { h = await boot(); });

t('enqueue needs events.agents.enqueue; a worker token is refused, and request_id replays one task', async () => {
    const denied = await request(h.base, 'POST', '/internal/agent-tasks', { token: worker, body: { kind: 'probe', payload: {} } });
    assert.strictEqual(denied.status, 403, denied.text);
    const a = await enqueue('probe', { n: 1 }, 'enq-1');
    assert.strictEqual(a.status, 201);
    const b = await enqueue('probe', { n: 1 }, 'enq-1');
    assert.strictEqual(b.status, 200);
    assert.strictEqual(b.body.task_id, a.body.task_id, 'same request_id, same task');
});

t('MCP surface: initialize and tools/list; unauthenticated is 401 with resource metadata', async () => {
    const anon = await rpc(null, 'tools/list', {});
    assert.strictEqual(anon.status, 401, anon.text);
    assert.ok(String(anon.headers.get('www-authenticate')).includes('oauth-protected-resource'), '401 names the metadata endpoint');
    const init = await rpc(worker, 'initialize', { protocolVersion: '2024-11-05' });
    assert.strictEqual(init.body.result.serverInfo.name, 'openvibe-agents');
    const list = await rpc(worker, 'tools/list', {});
    assert.deepStrictEqual(list.body.result.tools.map((x) => x.name), ['claim_tasks', 'get_task', 'report_progress', 'submit_result']);
});

t('claim answers are notices (no payload); get_task returns the body only to the claim holder', async () => {
    await enqueue('fix', { secret: 'PAYLOAD-SECRET-XYZ' }, 'enq-2');
    await enqueue('fix', { secret: 'PAYLOAD-SECRET-XYZ' }, 'enq-3');
    const claimed = await call(worker, 'claim_tasks', {});
    const tasks = claimed.structuredContent.tasks;
    assert.strictEqual(tasks.length, 3, 'the probe task from before plus the two fix tasks');
    assert.ok(!JSON.stringify(claimed).includes('PAYLOAD-SECRET-XYZ'), 'a notice carries no payload');
    for (const task of tasks) assert.ok(/^[0-9a-f]{64}$/.test(task.claim_token), 'a claim token');
    const mine = tasks.find((x) => x.kind === 'fix');
    const got = await call(worker, 'get_task', { claim_token: mine.claim_token });
    assert.strictEqual(got.structuredContent.payload.secret, 'PAYLOAD-SECRET-XYZ');
    // Another worker presenting the token is refused, for reading and for submitting.
    assert.strictEqual(toolErr(await call(other, 'get_task', { claim_token: mine.claim_token })), 'wrong_worker');
    assert.strictEqual(toolErr(await call(other, 'submit_result', {
        claim_token: mine.claim_token, revision: 1, outcome: 'completed', body: 'x',
        evidence: { model: 'm', effort: 'high', run_ref: 'r' },
    })), 'wrong_worker');
    h._mine = mine;
});

t('progress renews the lease; submit needs the exact revision and publishes once, idempotently', async () => {
    const mine = h._mine;
    h.clock.advance(60_000);
    const renewed = await call(worker, 'report_progress', { claim_token: mine.claim_token, request_id: 'prog-1' });
    assert.ok(Date.parse(renewed.structuredContent.lease_expires_at) > Date.parse(mine.lease_expires_at), 'lease renewed');
    assert.strictEqual(toolErr(await call(worker, 'submit_result', {
        claim_token: mine.claim_token, revision: 99, outcome: 'completed', body: 'done',
        evidence: { model: 'm', effort: 'high', run_ref: 'r' },
    })), 'revision_mismatch');
    const submit = {
        claim_token: mine.claim_token, revision: 1, outcome: 'completed', body: 'PR #1',
        evidence: { model: 'gpt-6.3-astra', effort: 'high', run_ref: 'run_1' }, request_id: 'sub-1',
    };
    const done1 = await call(worker, 'submit_result', submit);
    assert.deepStrictEqual(done1.structuredContent, { task_id: mine.task_id, status: 'completed', revision: 1 });
    const done2 = await call(worker, 'submit_result', submit);
    assert.deepStrictEqual(done2.structuredContent, done1.structuredContent, 'replay answers the same');
    const events = await h.store.db.prepare(`SELECT payload FROM events WHERE event_type = 'agents.task.completed'`).all();
    assert.strictEqual(events.length, 1, 'published exactly once');
    const payload = JSON.parse(events[0].payload);
    assert.strictEqual(payload.task_id, mine.task_id);
    assert.strictEqual(payload.outcome, 'completed');
    assert.deepStrictEqual(payload.evidence, { model: 'gpt-6.3-astra', effort: 'high', run_ref: 'run_1' });
    assert.ok(!('body' in payload) && !JSON.stringify(payload).includes('PR #1'), 'the event carries no result body');
    const read = await request(h.base, 'GET', `/internal/agent-tasks/${mine.task_id}`, { token: enqueueTok });
    assert.strictEqual(read.body.status, 'completed');
    assert.strictEqual(read.body.result_body, 'PR #1');
});

t('a repeated verdict with a different request_id is refused as already_submitted with the stored outcome', async () => {
    const saved = h;
    h = await boot();
    try {
        const wA = serviceToken('verdict-a', ['events.agents.work']);
        const wB = serviceToken('verdict-b', ['events.agents.work']);
        const enq = await enqueue('verdict', { n: 1 }, 'verdict-enq');
        const claimed = (await call(wA, 'claim_tasks', { limit: 1 })).structuredContent.tasks[0];
        assert.strictEqual(claimed.task_id, enq.body.task_id);
        const submit = {
            claim_token: claimed.claim_token, revision: 1, outcome: 'completed', body: 'original result',
            evidence: { model: 'm', effort: 'high', run_ref: 'run-1' }, request_id: 'verdict-submit-1',
        };
        const first = await call(wA, 'submit_result', submit);
        assert.deepStrictEqual(first.structuredContent, { task_id: claimed.task_id, status: 'completed', revision: 1 });
        const completed = async () => await h.store.db.prepare(`SELECT payload FROM events WHERE event_type = 'agents.task.completed'`).all();
        assert.strictEqual((await completed()).length, 1, 'published once');
        // Replaying the same request_id answers the stored result and publishes nothing.
        const replay = await call(wA, 'submit_result', submit);
        assert.deepStrictEqual(replay.structuredContent, first.structuredContent, 'same request_id replays');
        assert.strictEqual((await completed()).length, 1, 'replay publishes nothing');
        // A different request_id on the finished task, even with another outcome and body, is refused
        // with the stored outcome and never counts or publishes the second verdict.
        const refused = await call(wA, 'submit_result', {
            ...submit, request_id: 'verdict-submit-2', outcome: 'unverified', body: 'changed result',
            evidence: { model: 'm2', effort: 'low', run_ref: 'run-2' },
        });
        assert.strictEqual(refused.isError, true, JSON.stringify(refused));
        assert.strictEqual(refused.structuredContent.error, 'already_submitted');
        assert.strictEqual(refused.structuredContent.task_id, claimed.task_id);
        assert.strictEqual(refused.structuredContent.status, 'completed', 'stored status is returned, not the new outcome');
        assert.strictEqual(refused.structuredContent.outcome, 'completed');
        assert.strictEqual(refused.structuredContent.revision, 1);
        assert.strictEqual((await completed()).length, 1, 'refused resubmit publishes nothing');
        const read = await request(h.base, 'GET', `/internal/agent-tasks/${claimed.task_id}`, { token: enqueueTok });
        assert.strictEqual(read.body.status, 'completed');
        assert.strictEqual(read.body.result_body, 'original result');
        // A finished token still belongs to its own worker only.
        assert.strictEqual(toolErr(await call(wB, 'submit_result', {
            ...submit, claim_token: claimed.claim_token, request_id: 'verdict-other',
        })), 'wrong_worker');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('overlapping and repeated submit receipts settle once with identical terminal receipts', async () => {
    const saved = h;
    h = await boot();
    try {
        const w = serviceToken('overlap-w', ['events.agents.work']);
        const events = async () => await h.store.db.prepare(`SELECT payload FROM events WHERE event_type = 'agents.task.completed'`).all();
        const claimNew = async (tag) => {
            const enq = await enqueue('overlap', { tag }, `overlap-enq-${tag}`);
            const claimed = (await call(w, 'claim_tasks', { limit: 1 })).structuredContent.tasks[0];
            assert.strictEqual(claimed.task_id, enq.body.task_id);
            return claimed;
        };
        const base = (claim, overrides = {}) => ({
            claim_token: claim.claim_token, revision: 1, outcome: 'completed', body: `result ${claim.task_id}`,
            evidence: { model: 'm', effort: 'high', run_ref: `run-${claim.task_id}` }, ...overrides,
        });
        // Overlapping identical retries answer the same stored response and settle once.
        const c1 = await claimNew('same');
        const s1 = base(c1, { request_id: 'overlap-same' });
        const [r1, r2] = await Promise.all([call(w, 'submit_result', s1), call(w, 'submit_result', s1)]);
        assert.ok(!r1.isError && !r2.isError, JSON.stringify([r1, r2]));
        assert.deepStrictEqual(r1.structuredContent, { task_id: c1.task_id, status: 'completed', revision: 1 });
        assert.deepStrictEqual(r2.structuredContent, r1.structuredContent);
        assert.strictEqual((await events()).length, 1, 'one settlement event');
        // The same request_id with a changed terminal receipt is refused, not replayed.
        const changed = await call(w, 'submit_result', { ...s1, body: 'changed result' });
        assert.strictEqual(changed.isError, true, JSON.stringify(changed));
        assert.strictEqual(changed.structuredContent.error, 'request_conflict');
        assert.strictEqual((await events()).length, 1);
        let read = await request(h.base, 'GET', `/internal/agent-tasks/${c1.task_id}`, { token: enqueueTok });
        assert.strictEqual(read.body.result_body, s1.body);
        // Reusing that request_id on another task is refused before settling it.
        const c2 = await claimNew('other');
        const reused = await call(w, 'submit_result', base(c2, { request_id: 'overlap-same' }));
        assert.strictEqual(reused.isError, true, JSON.stringify(reused));
        assert.strictEqual(reused.structuredContent.error, 'request_conflict');
        read = await request(h.base, 'GET', `/internal/agent-tasks/${c2.task_id}`, { token: enqueueTok });
        assert.strictEqual(read.body.status, 'claimed', 'the second task was not settled');
        assert.strictEqual((await events()).length, 1);
        // Overlapping distinct request_ids: one settles, the other is refused as already_submitted.
        const s2 = base(c2, { request_id: 'overlap-distinct-1' });
        const t2 = base(c2, { request_id: 'overlap-distinct-2' });
        const [d1, d2] = await Promise.all([call(w, 'submit_result', s2), call(w, 'submit_result', t2)]);
        const dErrs = [d1, d2].filter((r) => r.isError);
        const dOks = [d1, d2].filter((r) => !r.isError);
        assert.strictEqual(dOks.length, 1, 'exactly one distinct request settles');
        assert.strictEqual(dErrs.length, 1);
        assert.strictEqual(dErrs[0].structuredContent.error, 'already_submitted');
        assert.strictEqual(dErrs[0].structuredContent.task_id, c2.task_id);
        assert.strictEqual(dErrs[0].structuredContent.status, 'completed');
        assert.strictEqual(dErrs[0].structuredContent.outcome, 'completed');
        assert.strictEqual((await events()).length, 2);
        // Overlapping same request_id with different terminal receipts: one settles, the other conflicts.
        const c3 = await claimNew('diff');
        const x1 = base(c3, { request_id: 'overlap-same-id', body: 'first writing' });
        const x2 = base(c3, { request_id: 'overlap-same-id', body: 'second writing' });
        const [o1, o2] = await Promise.all([call(w, 'submit_result', x1), call(w, 'submit_result', x2)]);
        const winner = [o1, o2].find((r) => !r.isError);
        const loser = [o1, o2].find((r) => r.isError);
        assert.ok(winner && loser, JSON.stringify([o1, o2]));
        assert.strictEqual(loser.structuredContent.error, 'request_conflict');
        assert.strictEqual((await events()).length, 3, 'one settlement for the differing overlap');
        read = await request(h.base, 'GET', `/internal/agent-tasks/${c3.task_id}`, { token: enqueueTok });
        assert.ok(read.body.result_body === x1.body || read.body.result_body === x2.body, 'stored body is the winner receipt');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('task state log keeps queued, built, imported, merged and deployed separate with source and exact commit', async () => {
    const saved = h;
    h = await boot();
    try {
        const base = '0'.repeat(40);
        const enq = await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n: 42 }, request_id: 'state-enq', source: 'codes', head_sha: base },
        });
        assert.strictEqual(enq.status, 201, enq.text);
        const id = enq.body.task_id;
        const get = async () => await request(h.base, 'GET', `/internal/agent-tasks/${id}`, { token: enqueueTok });
        const postState = async (target, body) => await request(h.base, 'POST', `/internal/agent-tasks/${target}/states`, { token: enqueueTok, body });
        const first = await get();
        assert.strictEqual(first.status, 200, first.text);
        assert.strictEqual(first.body.state_log.length, 1);
        assert.strictEqual(first.body.state_log[0].state, 'queued');
        assert.strictEqual(first.body.state_log[0].source, 'codes');
        assert.strictEqual(first.body.state_log[0].head_sha, base);
        assert.ok(!Number.isNaN(Date.parse(first.body.state_log[0].recorded_at)), 'recorded_at is a timestamp');
        const built = await postState(id, { state: 'built', source: 'codes/worker', head_sha: 'a'.repeat(40) });
        assert.strictEqual(built.status, 201, built.text);
        assert.strictEqual(built.body.state, 'built');
        assert.strictEqual(built.body.source, 'codes/worker');
        assert.strictEqual(built.body.head_sha, 'a'.repeat(40));
        const imported = await postState(id, { state: 'imported', source: 'dot-importer', head_sha: 'a'.repeat(40) });
        assert.strictEqual(imported.status, 201, imported.text);
        assert.notStrictEqual(imported.body.seq, built.body.seq, 'the same commit stays a separate state row');
        const merged = await postState(id, { state: 'merged', source: 'github', head_sha: 'b'.repeat(40) });
        assert.strictEqual(merged.status, 201, merged.text);
        const deployed = await postState(id, { state: 'deployed', source: 'deploy:live', head_sha: 'b'.repeat(40) });
        assert.strictEqual(deployed.status, 201, deployed.text);
        assert.notStrictEqual(deployed.body.seq, merged.body.seq, 'merge and deploy stay separate even on the same commit');
        // A retry of the same receipt stores nothing new and returns the first row; a later build at a
        // newer commit appends a second built row without touching the first.
        const replay = await postState(id, { state: 'imported', source: 'dot-importer', head_sha: 'a'.repeat(40) });
        assert.strictEqual(replay.status, 200, replay.text);
        assert.strictEqual(replay.body.seq, imported.body.seq);
        assert.strictEqual(replay.body.recorded_at, imported.body.recorded_at);
        const rebuilt = await postState(id, { state: 'built', source: 'codes/worker', head_sha: 'c'.repeat(40) });
        assert.strictEqual(rebuilt.status, 201, rebuilt.text);
        const log = (await get()).body.state_log;
        assert.deepStrictEqual(log.map((x) => x.state), ['queued', 'built', 'imported', 'merged', 'deployed', 'built']);
        assert.deepStrictEqual(log.map((x) => x.head_sha), [base, 'a'.repeat(40), 'a'.repeat(40), 'b'.repeat(40), 'b'.repeat(40), 'c'.repeat(40)]);
        assert.strictEqual(log[1].seq, built.body.seq);
        assert.strictEqual(log[1].source, 'codes/worker');
        // Invalid states, sources, commits and unknown tasks are refused without adding a row.
        const before = log.length;
        const badState = await postState(id, { state: 'reviewed', source: 'github', head_sha: 'b'.repeat(40) });
        assert.strictEqual(badState.status, 400, badState.text);
        assert.strictEqual(badState.body.code, 'agents.invalid_state');
        const badSource = await postState(id, { state: 'built', source: 'bad source', head_sha: 'd'.repeat(40) });
        assert.strictEqual(badSource.status, 400, badSource.text);
        assert.strictEqual(badSource.body.code, 'agents.invalid_source');
        for (const head_sha of ['abc123', 'g'.repeat(40), undefined]) {
            const badSha = await postState(id, { state: 'built', source: 'github', head_sha });
            assert.strictEqual(badSha.status, 400, badSha.text);
            assert.strictEqual(badSha.body.code, 'agents.invalid_head_sha');
        }
        const missing = await postState('task_missing', { state: 'built', source: 'github', head_sha: 'd'.repeat(40) });
        assert.strictEqual(missing.status, 404, missing.text);
        assert.strictEqual(missing.body.code, 'agents.not_found');
        const workerDenied = await request(h.base, 'POST', `/internal/agent-tasks/${id}/states`, {
            token: worker, body: { state: 'built', source: 'github', head_sha: 'd'.repeat(40) },
        });
        assert.strictEqual(workerDenied.status, 403, workerDenied.text);
        assert.strictEqual((await get()).body.state_log.length, before, 'refused reports leave the append-only log unchanged');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('an enqueue retry that loses the race to its first try answers that task with 200, not a 500', async () => {
    // On PostgreSQL two tries with one request_id both miss the replay lookup, and the later insert waits on the
    // unique request_id index until the first commits. This wraps the lookup so the first try commits right after
    // the retry's lookup missed: the exact interleaving, on PGlite and PostgreSQL alike.
    const testdb = await require('./db').testDb();
    const db = testdb.db;
    const prepare = db.prepare.bind(db);
    let firstTry = null;
    db.prepare = (text) => {
        const stmt = prepare(text);
        if (!/FROM agent_tasks WHERE enqueue_request_id = \?/.test(text)) return stmt;
        const wrapped = Object.create(stmt);
        wrapped.get = async (requestId) => {
            const row = await stmt.get(requestId);
            if (!row && requestId === 'race-enq' && !firstTry) {
                firstTry = 'task_first_try';
                await prepare(`INSERT INTO agent_tasks (id, kind, payload, status, revision, enqueue_request_id, created_at, updated_at)
                    VALUES (?, 'fix', 'null', 'queued', 1, ?, 1, 1)`).run(firstTry, requestId);
                await prepare(`INSERT INTO agent_task_states (task_id, state, source, head_sha, recorded_at)
                    VALUES (?, 'queued', 'enqueue', NULL, 1)`).run(firstTry);
            }
            return row;
        };
        return wrapped;
    };
    const saved = h;
    h = await boot({ db });
    try {
        const retry = await request(h.base, 'POST', '/internal/agent-tasks', { token: enqueueTok, body: { kind: 'fix', payload: null, request_id: 'race-enq' } });
        assert.strictEqual(retry.status, 200, retry.text);
        assert.strictEqual(retry.body.task_id, firstTry, 'the retry answers the task its first try made');
        assert.strictEqual(retry.body.status, 'queued');
        const tasks = await prepare(`SELECT id FROM agent_tasks WHERE enqueue_request_id = ?`).all('race-enq');
        assert.deepStrictEqual(tasks.map((x) => x.id), [firstTry], 'one task for one request_id');
        const read = await request(h.base, 'GET', `/internal/agent-tasks/${firstTry}`, { token: enqueueTok });
        assert.deepStrictEqual(read.body.state_log.map((x) => x.state), ['queued'], 'the losing try left no extra queued row');
    } finally {
        await h.stop();
        await testdb.close();
        h = saved;
    }
});

t('a report_progress retry that loses the race to its first try answers the stored renewal, not request_conflict', async () => {
    // The twin of the enqueue race: two report_progress tries with one request_id both miss the stored answer, the
    // first commits, and the later one's insert of the same (worker, request_id) is refused. This wraps the stored
    // answer lookup so the first try commits right after the retry's lookup missed, on PGlite and PostgreSQL alike.
    const testdb = await require('./db').testDb();
    const db = testdb.db;
    const prepare = db.prepare.bind(db);
    let firstAnswer = null;
    let claimToken = null;
    db.prepare = (text) => {
        const stmt = prepare(text);
        if (!/FROM agent_requests WHERE worker = \? AND request_id = \?/.test(text)) return stmt;
        const wrapped = Object.create(stmt);
        wrapped.get = async (who, requestId) => {
            const row = await stmt.get(who, requestId);
            if (!row && requestId === 'race-prog' && !firstAnswer) {
                firstAnswer = await call(worker, 'report_progress', { claim_token: claimToken, request_id: 'race-prog-first' });
                await prepare(`INSERT INTO agent_requests (worker, request_id, response, created_at) VALUES (?, ?, ?, 1)`)
                    .run(who, requestId, JSON.stringify(firstAnswer.structuredContent));
            }
            return row;
        };
        return wrapped;
    };
    const saved = h;
    h = await boot({ db });
    try {
        await enqueue('fix', null, 'race-prog-task');
        claimToken = (await call(worker, 'claim_tasks', {})).structuredContent.tasks[0].claim_token;
        const retry = await call(worker, 'report_progress', { claim_token: claimToken, request_id: 'race-prog' });
        assert.ok(firstAnswer, 'the first try ran inside the window');
        assert.notStrictEqual(retry.isError, true, JSON.stringify(retry));
        assert.deepStrictEqual(retry.structuredContent, firstAnswer.structuredContent, 'the retry answers what its first try stored');
        const later = await call(worker, 'report_progress', { claim_token: claimToken, request_id: 'race-prog' });
        assert.deepStrictEqual(later.structuredContent, firstAnswer.structuredContent, 'the same answer a later retry gets');
    } finally {
        await h.stop();
        await testdb.close();
        h = saved;
    }
});

t('a report_progress that loses its request_id to a claim racing it stays request_conflict and never answers the claim record', async () => {
    // The race catch above answers the stored renewal; when the request_id was taken by a claim meanwhile, the stored
    // record is that claim's (task ids and claim time), not a renewal. This wraps the stored answer lookup so a claim
    // with the same request_id commits right after the progress try's lookup missed, on PGlite and PostgreSQL alike.
    const testdb = await require('./db').testDb();
    const db = testdb.db;
    const prepare = db.prepare.bind(db);
    let raced = false;
    let claimed = null;
    let claimToken = null;
    db.prepare = (text) => {
        const stmt = prepare(text);
        if (!/FROM agent_requests WHERE worker = \? AND request_id = \?/.test(text)) return stmt;
        const wrapped = Object.create(stmt);
        wrapped.get = async (who, requestId) => {
            const row = await stmt.get(who, requestId);
            if (!row && requestId === 'race-mixed' && !raced) {
                raced = true;
                claimed = await call(worker, 'claim_tasks', { limit: 1, request_id: 'race-mixed' });
            }
            return row;
        };
        return wrapped;
    };
    const saved = h;
    h = await boot({ db });
    try {
        await enqueue('fix', null, 'race-mixed-a');
        await enqueue('fix', null, 'race-mixed-b');
        claimToken = (await call(worker, 'claim_tasks', { limit: 1 })).structuredContent.tasks[0].claim_token;
        const progress = await call(worker, 'report_progress', { claim_token: claimToken, request_id: 'race-mixed' });
        assert.ok(raced && claimed && claimed.structuredContent.tasks.length === 1, 'the claim ran inside the window');
        assert.strictEqual(toolErr(progress), 'request_conflict');
        assert.ok(!progress.structuredContent.claimed_task_ids, 'the claim record is never answered as a renewal');
        const replay = await call(worker, 'claim_tasks', { limit: 1, request_id: 'race-mixed' });
        assert.deepStrictEqual(replay.structuredContent.tasks.map((x) => x.task_id), claimed.structuredContent.tasks.map((x) => x.task_id),
            'the request_id still replays the claim that holds it');
    } finally {
        await h.stop();
        await testdb.close();
        h = saved;
    }
});

t('claim_tasks tries sent at once with one batch_id all answer the same batch: no 500, no empty answer beside it', async () => {
    // On PostgreSQL concurrent tries with one batch_id both missed the stored batch and claimed side by side: one
    // stored the batch, the others answered 500 on its key or an empty batch while the tasks stayed leased unseen.
    const saved = h;
    h = await boot();
    try {
        for (let round = 0; round < 4; round++) {
            for (let i = 0; i < 2; i++) await enqueue('fix', { round, i }, `batch-race-${round}-${i}`);
            const answers = await Promise.all(Array.from({ length: 3 }, () => rpc(worker, 'tools/call', { name: 'claim_tasks', arguments: { batch_id: `batch-race-${round}`, limit: 2 } })));
            const sets = answers.map((r) => {
                assert.strictEqual(r.status, 200, r.text);
                assert.notStrictEqual(r.body.result.isError, true, JSON.stringify(r.body.result));
                return r.body.result.structuredContent.tasks.map((x) => x.task_id).sort().join(',');
            });
            assert.strictEqual(sets[0].split(',').length, 2, `round ${round}: the batch holds both tasks`);
            assert.deepStrictEqual(sets, [sets[0], sets[0], sets[0]], `round ${round}: every try answers the one batch`);
            const live = await rpc(worker, 'tools/call', { name: 'claim_tasks', arguments: { batch_id: `batch-race-${round}` } });
            for (const x of live.body.result.structuredContent.tasks) {
                await call(worker, 'submit_result', { claim_token: x.claim_token, revision: 1, outcome: 'blocked', body: 'done', evidence: { model: 'm', effort: 'e', run_ref: 'r' } });
            }
        }
    } finally {
        await h.stop();
        h = saved;
    }
});

t('at most 6 active leases per worker', async () => {
    const w2 = serviceToken('dot2', ['events.agents.work']);
    for (let i = 0; i < 8; i++) await enqueue('bulk', { i }, `bulk-${i}`);
    const six = await call(w2, 'claim_tasks', { limit: 6 });
    assert.strictEqual(six.structuredContent.tasks.length, 6);
    const none = await call(w2, 'claim_tasks', {});
    assert.strictEqual(none.structuredContent.tasks.length, 0, 'a seventh lease is not given');
    h._w2 = { token: w2, first: six.structuredContent.tasks[0] };
});

t('an expired lease requeues the task for another worker', async () => {
    // A fresh boot, so the held task is the only one that can reclaim.
    const saved = h;
    h = await boot();
    try {
        const expiring = serviceToken('expw', ['events.agents.work']);
        await enqueue('expiry', { x: 9 }, 'enq-exp');
        const held = (await call(expiring, 'claim_tasks', { limit: 1 })).structuredContent.tasks[0];
        h.clock.advance(601_000);   // past the 600 s lease
        assert.strictEqual(toolErr(await call(expiring, 'get_task', { claim_token: held.claim_token })), 'lease_expired');
        const again = await call(other, 'claim_tasks', { limit: 1 });
        const reclaimed = again.structuredContent.tasks[0];
        assert.strictEqual(reclaimed.task_id, held.task_id, 'the expired task was reclaimed by another worker');
        assert.notStrictEqual(reclaimed.claim_token, held.claim_token);
    } finally {
        await h.stop();
        h = saved;
    }
});

t('batch replay returns the same tasks with rotated tokens (the old token dies)', async () => {
    const w3 = serviceToken('batchy', ['events.agents.work']);
    await enqueue('batchkind', { x: 1 }, 'enq-batch');
    const a = await call(w3, 'claim_tasks', { batch_id: 'b1' });
    const first = a.structuredContent.tasks[0];
    assert.ok(first, 'claimed');
    const b = await call(w3, 'claim_tasks', { batch_id: 'b1' });
    const second = b.structuredContent.tasks[0];
    assert.strictEqual(second.task_id, first.task_id);
    assert.notStrictEqual(second.claim_token, first.claim_token);
    assert.strictEqual(toolErr(await call(w3, 'get_task', { claim_token: first.claim_token })), 'claim_not_found');
    const got = await call(w3, 'get_task', { claim_token: second.claim_token });
    assert.strictEqual(got.structuredContent.task_id, first.task_id);
});

t("the dot's scoped OAuth token works as its subject; other scopes and issuers do not", async () => {
    await enqueue('oauthkind', { x: 2 }, 'enq-oauth');
    const claimed = await call(dotToken(), 'claim_tasks', { limit: 1 });
    const task = claimed.structuredContent.tasks[0];
    assert.ok(task, 'the dot claimed');
    assert.strictEqual(toolErr(await call(worker, 'get_task', { claim_token: task.claim_token })), 'wrong_worker',
        'the claim belongs to the dot subject, not to svc:dot');
    const noScope = await rpc(dotToken('profile'), 'tools/call', { name: 'claim_tasks', arguments: {} });
    assert.strictEqual(noScope.status, 401, 'without the agents.tasks scope');
    const normalUser = await rpc(userToken(), 'tools/call', { name: 'claim_tasks', arguments: {} });
    assert.strictEqual(normalUser.status, 401, 'a normal session token is not a worker');
    const app = await rpc(appToken({ cap: ['events.agents.work'] }), 'tools/call', { name: 'claim_tasks', arguments: {} });
    assert.strictEqual(app.status, 401, 'a developer-app token is never a worker');
});

t('one owner per scope_key: contended, same-batch, freed by submit and by an expired lease (worker restart)', async () => {
    const saved = h;
    h = await boot();
    try {
        const bad = await request(h.base, 'POST', '/internal/agent-tasks', { token: enqueueTok, body: { kind: 'fix', payload: {}, scope_key: 'bad key!' } });
        assert.strictEqual(bad.status, 400, bad.text);
        const enq = async (n, key) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n }, scope_key: key, request_id: `scope-${n}` },
        })).body;
        const t1 = await enq(1, 'OpenVibe.Codes:feat/x');
        const t2 = await enq(2, 'OpenVibe.Codes:feat/x');
        const t3 = await enq(3, 'OpenVibe.Codes:feat/y');
        assert.strictEqual(t1.scope_key, 'openvibe.codes:feat/x');
        const a = serviceToken('scope-a', ['events.agents.work']);
        const b = serviceToken('scope-b', ['events.agents.work']);
        // Same batch: the second task on feat/x is not handed out with the first, and it does not take
        // the slot of the eligible feat/y task behind it (limit 2 hands out feat/x and feat/y).
        const first = (await call(a, 'claim_tasks', { limit: 2 })).structuredContent.tasks;
        assert.deepStrictEqual(first.map((x) => x.task_id), [t1.task_id, t3.task_id], 'one feat/x task, and feat/y fills the second slot');
        assert.strictEqual(first[0].scope_key, 'openvibe.codes:feat/x', 'the repo is folded to its canonical case');
        // Contended: another worker gets nothing while both keys are held, not even by another spelling.
        const t4 = await enq(4, 'openvibe.CODES:feat/x');
        assert.strictEqual(t4.scope_key, 'openvibe.codes:feat/x');
        const second = (await call(b, 'claim_tasks', {})).structuredContent.tasks;
        assert.deepStrictEqual(second.map((x) => x.task_id), [], 'feat/x stays with its one owner, whatever the repo case');
        // Submitting frees the key: the next feat/x task can be claimed.
        await call(a, 'submit_result', {
            claim_token: first[0].claim_token, revision: 1, outcome: 'completed', body: 'ok',
            evidence: { model: 'm', effort: 'high', run_ref: 'r1' },
        });
        const third = (await call(b, 'claim_tasks', {})).structuredContent.tasks;
        assert.deepStrictEqual(third.map((x) => x.task_id), [t2.task_id]);
        // Worker restart: b goes silent, its lease expires, a (restarted) takes feat/x over with a new token.
        h.clock.advance(601_000);
        const fourth = (await call(a, 'claim_tasks', {})).structuredContent.tasks;
        assert.ok(fourth.some((x) => x.task_id === t2.task_id), 'the expired feat/x claim moved to the new owner');
        assert.strictEqual(toolErr(await call(b, 'get_task', { claim_token: third[0].claim_token })), 'claim_not_found');
        // The index refuses a second claimed row for one key even if a claim raced past the check.
        await assert.rejects(h.store.db.prepare(`UPDATE agent_tasks SET status = 'claimed', claimed_by = 'svc:race',
            lease_expires_at = ? WHERE id = ?`).run(h.clock.now() + 600000, t1.task_id), /one_owner_per_scope|unique/i);
        const read = await request(h.base, 'GET', `/internal/agent-tasks/${t2.task_id}`, { token: enqueueTok });
        assert.strictEqual(read.body.scope_key, 'openvibe.codes:feat/x');
        assert.strictEqual(read.body.status, 'claimed');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('a claim retried with the same request_id gets the same leased tasks back, not a second set', async () => {
    const saved = h;
    h = await boot();
    try {
        const enq = async (n, key) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n }, scope_key: key },
        })).body;
        const a = await enq(1, 'OpenVibe.Codes:feat/a');
        const b = await enq(2, 'OpenVibe.Codes:feat/b');
        const w = serviceToken('claim-retry', ['events.agents.work']);
        const first = (await call(w, 'claim_tasks', { limit: 1, request_id: 'pull-1' })).structuredContent.tasks;
        assert.deepStrictEqual(first.map((x) => x.task_id), [a.task_id]);
        // The answer was lost; the worker retries the same call.
        const retry = (await call(w, 'claim_tasks', { limit: 1, request_id: 'pull-1' })).structuredContent.tasks;
        assert.deepStrictEqual(retry.map((x) => x.task_id), [a.task_id], 'the retry hands out nothing new');
        assert.notStrictEqual(retry[0].claim_token, first[0].claim_token, 'the token is rotated');
        assert.strictEqual(retry[0].scope_key, 'openvibe.codes:feat/a');
        assert.strictEqual(toolErr(await call(w, 'get_task', { claim_token: first[0].claim_token })), 'claim_not_found');
        assert.strictEqual((await call(w, 'get_task', { claim_token: retry[0].claim_token })).structuredContent.task_id, a.task_id);
        const readB = await request(h.base, 'GET', `/internal/agent-tasks/${b.task_id}`, { token: enqueueTok });
        assert.strictEqual(readB.body.status, 'queued', 'feat/b was not leased behind the worker\'s back');
        // The claim's request_id is not a progress or submit receipt.
        assert.strictEqual(toolErr(await call(w, 'report_progress', { claim_token: retry[0].claim_token, request_id: 'pull-1' })), 'request_conflict');
        // A new request_id is a new pull.
        const next = (await call(w, 'claim_tasks', { limit: 1, request_id: 'pull-2' })).structuredContent.tasks;
        assert.deepStrictEqual(next.map((x) => x.task_id), [b.task_id]);
    } finally {
        await h.stop();
        h = saved;
    }
});

t('a claim\'s request_id is a string: other types are refused, never coerced into one replay key', async () => {
    const saved = h;
    h = await boot();
    try {
        const enq = async (n) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n } },
        })).body;
        const a = await enq(1);
        const w = serviceToken('claim-types', ['events.agents.work']);
        const first = (await call(w, 'claim_tasks', { limit: 1, request_id: 'pull-1' })).structuredContent.tasks;
        assert.deepStrictEqual(first.map((x) => x.task_id), [a.task_id]);
        await enq(2);
        // Two different ids that coerce to the same text ('[object Object]'), and other non-strings.
        for (const bad of [{}, { n: 2 }, ['pull-1'], 7, true]) {
            assert.strictEqual(toolErr(await call(w, 'claim_tasks', { limit: 1, request_id: bad })), 'invalid_params', JSON.stringify(bad));
        }
        assert.strictEqual((await call(w, 'get_task', { claim_token: first[0].claim_token })).structuredContent.task_id, a.task_id,
            'a refused claim rotated nothing');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('a late claim replay hands back only what that claim leased: a task re-claimed since keeps its newer token', async () => {
    const saved = h;
    h = await boot();
    try {
        const enq = async (n) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n } },
        })).body;
        const w = serviceToken('late-replay', ['events.agents.work']);
        for (const [label, first, later] of [
            ['request_id', { limit: 1, request_id: 'pull-1' }, { limit: 1, request_id: 'pull-2' }],
            ['batch_id', { limit: 1, batch_id: 'batch-1' }, { limit: 1, batch_id: 'batch-2' }],
        ]) {
            const a = await enq(label);
            const one = (await call(w, 'claim_tasks', first)).structuredContent.tasks;
            assert.deepStrictEqual(one.map((x) => x.task_id), [a.task_id], label);
            h.clock.advance(601_000);   // the lease runs out; the same worker claims the task again in a new pull
            const two = (await call(w, 'claim_tasks', later)).structuredContent.tasks;
            assert.deepStrictEqual(two.map((x) => x.task_id), [a.task_id], label);
            // The first pull's answer arrives late, or is retried late: that claim's lease is gone.
            const late = (await call(w, 'claim_tasks', first)).structuredContent.tasks;
            assert.deepStrictEqual(late, [], `${label}: the late replay hands back nothing it no longer holds`);
            const got = await call(w, 'get_task', { claim_token: two[0].claim_token });
            assert.notStrictEqual(got.isError, true, `${label}: the newer claim's token still works: ${JSON.stringify(got.structuredContent)}`);
            // The newer pull still replays its own claim.
            const again = (await call(w, 'claim_tasks', later)).structuredContent.tasks;
            assert.deepStrictEqual(again.map((x) => x.task_id), [a.task_id], `${label}: the newer claim replays`);
            const done = await call(w, 'submit_result', {
                claim_token: again[0].claim_token, revision: 1, outcome: 'completed', body: 'ok',
                evidence: { model: 'm', effort: 'e', run_ref: label },
            });
            assert.notStrictEqual(done.isError, true, JSON.stringify(done.structuredContent));
        }
    } finally {
        await h.stop();
        h = saved;
    }
});

t('a claim\'s batch_id is a string: other types are refused, never coerced into one replay key', async () => {
    const saved = h;
    h = await boot();
    try {
        const enq = async (n) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n } },
        })).body;
        const a = await enq(1);
        const w = serviceToken('batch-types', ['events.agents.work']);
        const first = (await call(w, 'claim_tasks', { limit: 1, batch_id: 'batch-1' })).structuredContent.tasks;
        assert.deepStrictEqual(first.map((x) => x.task_id), [a.task_id]);
        await enq(2);
        // {} and {"n":2} both coerced to '[object Object]', so a new pull replayed the last one and killed its token.
        for (const bad of [{}, { n: 2 }, ['batch-1'], 7, true]) {
            assert.strictEqual(toolErr(await call(w, 'claim_tasks', { limit: 1, batch_id: bad })), 'invalid_params', JSON.stringify(bad));
        }
        assert.strictEqual((await call(w, 'get_task', { claim_token: first[0].claim_token })).structuredContent.task_id, a.task_id,
            'a refused claim rotated nothing');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('scope_key has one grammar, <repo>:<branch>: other types and shapes are refused, never coerced into a key', async () => {
    const saved = h;
    h = await boot();
    try {
        const post = async (scope_key) => await request(h.base, 'POST', '/internal/agent-tasks', { token: enqueueTok, body: { kind: 'fix', payload: {}, scope_key } });
        const refused = [
            123, true, ['OpenVibe.Codes:feat/x'], { repo: 'OpenVibe.Codes', branch: 'feat/x' },
            '', 'feat-x', 'OpenVibe.Codes:', ':feat/x', 'OpenVibe.Codes:feat:x', 'OpenVibe.Codes:feat/../x',
            'OpenVibe.Codes:feat//x', 'OpenVibe.Codes:feat/x/', 'OpenVibe.Codes:-x', 'OpenVibe.Codes:.x',
            'OpenVibe.Codes:feat/x.lock', 'OpenVibe.Codes:feat x', 'Open/Vibe:feat/x', 'OpenVibe.git:main',
            `OpenVibe.Codes:${'b'.repeat(190)}`,
        ];
        for (const key of refused) {
            const r = await post(key);
            assert.strictEqual(r.status, 400, `${JSON.stringify(key)}: ${r.text}`);
            assert.strictEqual(r.body.code, 'agents.invalid_scope_key', JSON.stringify(key));
        }
        for (const [key, canonical] of [['OpenVibe.Codes:main', 'openvibe.codes:main'], ['OpenVibe.Events:claude/plan-28_x+1@2', 'openvibe.events:claude/plan-28_x+1@2']]) {
            const r = await post(key);
            assert.strictEqual(r.status, 201, r.text);
            assert.strictEqual(r.body.scope_key, canonical);
        }
        const none = await post(null);
        assert.strictEqual(none.status, 201, none.text);
        assert.strictEqual(none.body.scope_key, null, 'no key is still allowed');
    } finally {
        await h.stop();
        h = saved;
    }
});

t('resource metadata names Network as the authorization server', async () => {
    const r = await request(h.base, 'GET', '/.well-known/oauth-protected-resource', {});
    assert.strictEqual(r.status, 200, r.text);
    assert.deepStrictEqual(r.body.authorization_servers, [ISSUER]);
    assert.deepStrictEqual(r.body.scopes_supported, ['agents.tasks']);
});

t.run().then(async () => { await h.stop(); }).catch((e) => { console.error(e); process.exit(1); });
