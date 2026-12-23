'use strict';
// The agent bridge's claim retry under real concurrency (PostgreSQL through PgBouncer, npm run test:pg): a worker
// whose first claim_tasks is still running when it retries with the same request_id (its client timed out) must get
// that claim's tasks back, not an empty list or request_conflict. PGlite runs one transaction at a time, so it cannot
// hold the first claim open while the retry runs; there this file prints one `skipped (…)` line.
const assert = require('assert');
const { boot, request, serviceToken, suite } = require('./helpers');

const t = suite('agents-bridge-pg');
const PG = process.env.EVENTS_TEST_STORE === 'pg';
const enqueueTok = serviceToken('ops', ['events.agents.enqueue']);

/**
 * The service's database with one hook: the first claim's request record waits at its INSERT (its tasks are leased,
 * its transaction is open) until the retry has read the request records (or asked for their lock), the window a
 * slow first claim leaves open in production.
 */
function gated(real) {
    let armed = false;
    let holding = false;
    let release = () => {};
    let reachedResolve;
    const reached = new Promise((r) => { reachedResolve = r; });
    const wrap = (text, st) => new Proxy(st, {
        get(target, prop) {
            const v = target[prop];
            if (typeof v !== 'function') return v;
            if (/^\s*INSERT INTO agent_requests/.test(text) && prop === 'run') {
                return async (...a) => {
                    if (armed) {
                        armed = false;
                        holding = true;
                        const gate = new Promise((r) => { release = () => { holding = false; r(); }; });
                        reachedResolve();
                        await gate;
                    }
                    return v.apply(target, a);
                };
            }
            if (/pg_advisory_xact_lock/.test(text)) {
                return async (...a) => { if (holding) release(); return v.apply(target, a); };
            }
            if (/^\s*SELECT response FROM agent_requests/.test(text) && prop === 'get') {
                return async (...a) => { const out = await v.apply(target, a); if (holding) release(); return out; };
            }
            return v.bind(target);
        },
    });
    const db = new Proxy(real, {
        get(target, prop) {
            if (prop === 'prepare') return (text) => wrap(text, target.prepare(text));
            const v = target[prop];
            return typeof v === 'function' ? v.bind(target) : v;
        },
    });
    return { db, arm() { armed = true; return reached; } };
}

async function scenario(extraQueued) {
    const testdb = await require('./db').testDb();
    const g = gated(testdb.db);
    const h = await boot({ db: g.db });
    try {
        const enq = async (n, key) => (await request(h.base, 'POST', '/internal/agent-tasks', {
            token: enqueueTok, body: { kind: 'fix', payload: { n }, scope_key: key },
        })).body;
        const a = await enq(1, 'OpenVibe.Codes:feat/a');
        const b = extraQueued ? await enq(2, 'OpenVibe.Codes:feat/b') : null;
        const w = serviceToken(`claim-race-${extraQueued ? 2 : 1}`, ['events.agents.work']);
        const call = (args) => request(h.base, 'POST', '/mcp/agents', {
            token: w, body: { jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'claim_tasks', arguments: args } },
        });
        const reached = g.arm();
        const first = call({ limit: 1, request_id: 'pull-1' });
        await reached;   // the first claim has leased task a and is still open
        const retry = (await call({ limit: 1, request_id: 'pull-1' })).body.result;
        const got = (await first).body.result.structuredContent.tasks;
        assert.deepStrictEqual(got.map((x) => x.task_id), [a.task_id]);
        assert.notStrictEqual(retry.isError, true, `the retry is answered, not refused: ${JSON.stringify(retry.structuredContent)}`);
        assert.deepStrictEqual(retry.structuredContent.tasks.map((x) => x.task_id), [a.task_id], 'the retry gets the first claim\'s task');
        if (b) {
            const readB = await request(h.base, 'GET', `/internal/agent-tasks/${b.task_id}`, { token: enqueueTok });
            assert.strictEqual(readB.body.status, 'queued', 'the retry leased nothing more');
        }
    } finally {
        await h.stop();
        await testdb.close();
    }
}

t('a claim retried while the first is still open waits for it and replays its tasks (nothing else queued)', async () => {
    if (!PG) return;
    await scenario(false);
});

t('a claim retried while the first is still open waits for it and replays its tasks (another task queued)', async () => {
    if (!PG) return;
    await scenario(true);
});

if (!PG) console.log('agents-bridge-pg: skipped (needs PostgreSQL: run npm run test:pg with the test services up)');
t.run().catch((e) => { console.error(e); process.exit(1); });
