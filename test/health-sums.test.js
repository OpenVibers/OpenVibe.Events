'use strict';
// Isolated synthetic database only. Every status is fixture data, no deliveries are sent.
const assert = require('node:assert/strict');
const { testDb } = require('./db');
const { createStore } = require('../server/store');
const { eventCount, eventTypes } = require('../server/health-sums');

const HOUR = 3600000, DAY = 24 * HOUR;
const now = Date.parse('2026-12-26T00:17:00Z');
const cutoff = now - DAY, week = now - 7 * DAY, start = Math.floor(cutoff / HOUR) * HOUR;
const oldFailures = `WITH recent AS (
    SELECT d.subscription_id, BOOL_AND(COALESCE(d.last_status, 0) BETWEEN 400 AND 499) AS all_4xx
    FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id
    WHERE s.project_id IS NULL AND s.consumer NOT LIKE 'app:%' AND d.created_at >= ? GROUP BY d.subscription_id)
    SELECT s.id, s.consumer AS owner, l.last_status FROM recent r JOIN subscriptions s ON s.id = r.subscription_id
    JOIN LATERAL (SELECT d.last_status FROM deliveries d WHERE d.subscription_id = s.id
        ORDER BY d.created_at DESC, d.seq DESC, d.event_id DESC LIMIT 1) l ON true
    WHERE r.all_4xx AND EXISTS (SELECT 1 FROM deliveries old WHERE old.subscription_id = s.id
        AND old.created_at < ? AND old.last_status BETWEEN 400 AND 499)
    ORDER BY s.id LIMIT ?`;
const oldEvents = 'SELECT event_type, visibility, count(*) AS n, max(received_at) AS last FROM events WHERE received_at > ? GROUP BY 1,2';
const normalizedFailures = rows => rows.map(r => ({ id: String(r.id), owner: String(r.owner), last_status: Number(r.last_status) }));
const normalizedEvents = rows => rows.map(r => ({ event_type: r.event_type, visibility: r.visibility, n: Number(r.n), last: Number(r.last) }))
    .sort((a, b) => a.event_type.localeCompare(b.event_type) || a.visibility.localeCompare(b.visibility));

(async () => {
    const fixture = await testDb();
    try {
        const db = fixture.db, store = createStore(db, { clock: { now: () => now } });
        const sub = db.prepare(`INSERT INTO subscriptions (id, consumer, topic_pattern, endpoint, secret, enabled, created_at, updated_at, project_id)
            VALUES (?, ?, 'fixture.*', 'http://127.0.0.1:9/fixture', 'synthetic', 1, ?, ?, ?)`);
        for (const id of ['refused','mixed','stale','silent','late','recent','other','app','project','empty'])
            await sub.run(id, id === 'app' ? 'app:fixture' : id, now, now, id === 'project' ? 'fixture-project' : null);
        let seq = 0;
        const addEvent = async (at, type = 'fixture.measurement', visibility = 'internal') => {
            const id = 'fixture_' + (++seq);
            await db.prepare(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id,
                trace_id, priority, visibility, occurred_at, received_at, payload, publisher)
                VALUES (?, ?, ?, 1, 'fixture', '{}', 'fixture', 'fixture', ?, 'normal', ?, '2026-12-26T00:00:00Z', ?, '{}', 'fixture')`)
                .run(id, seq, type, id, visibility, at);
            return { id, seq };
        };
        const add = async (id, at, status) => {
            const ev = await addEvent(at);
            await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
                VALUES (?, ?, ?, 1, 'failed', ?, ?, ?)`).run(ev.id, id, ev.seq, status, at, at);
            return ev.id;
        };
        for (const id of ['refused','mixed','stale','silent','late','other','app','project']) await add(id, cutoff - 1, 401);
        const r1 = await add('refused', cutoff, 402);
        const r2 = await add('refused', now - 200, 403);
        await add('mixed', cutoff + 1, 404);
        await add('mixed', now - 100, 200);
        await add('silent', cutoff + 100, null);
        await add('silent', now - 100, 404);
        const late = await add('late', cutoff + 10, null);
        await add('recent', now - 300, 404);
        await add('other', cutoff + 10, 302);
        await add('other', now - 10, 404);
        await add('app', now - 300, 404);
        await add('project', now - 300, 404);
        const latestWeek = await addEvent(week + 1, 'fixture.public', 'public');
        await addEvent(week, 'fixture.public', 'public'); // strict > boundary
        await addEvent(cutoff, 'fixture.public', 'public');
        await addEvent(cutoff + 1, 'fixture.public', 'public');
        await addEvent(now, 'fixture.public', 'internal');

        const sameFailures = async () => {
            const expected = normalizedFailures(await db.prepare(oldFailures).all(cutoff, cutoff, 100));
            const actual = await store.failingServiceSubscriptions();
            assert.deepEqual(actual, expected);
            return actual;
        };
        const sameEvents = async () => {
            const expected = normalizedEvents(await db.prepare(oldEvents).all(week));
            const actual = normalizedEvents(await eventTypes(db, week));
            assert.deepEqual(actual, expected);
            assert.equal(Number((await eventCount(db, cutoff)).n), Number((await db.prepare('SELECT count(*) AS n FROM events WHERE received_at > ?').get(cutoff)).n));
            return actual;
        };
        assert.deepEqual(await sameFailures(), [{ id: 'refused', owner: 'refused', last_status: 403 }]);
        const eventBefore = await sameEvents();
        assert.deepEqual(eventBefore.find(r => r.event_type === 'fixture.public' && r.visibility === 'public'),
            { event_type: 'fixture.public', visibility: 'public', n: 3, last: cutoff + 1 });
        assert.equal((await db.prepare('SELECT count(*) AS n FROM delivery_health_hour WHERE subscription_id = ?').get('empty')).n, 0);

        const update = db.prepare('UPDATE deliveries SET last_status = ?, updated_at = ? WHERE event_id = ?');
        await update.run(404, now + 2 * HOUR, late); // answer arrives in a different hour
        let lateHour = await db.prepare('SELECT * FROM delivery_health_hour WHERE subscription_id = ? AND hour_start = ?').get('late', start);
        assert.equal(Number(lateHour.n), 2); // previous older refusal and recent delivery share cutoff hour
        assert.equal(Number(lateHour.n4xx), 2);
        assert.equal(Number(lateHour.no_answer), 0);
        assert.equal(Number(lateHour.last_status_at), now + 2 * HOUR);
        assert.deepEqual((await sameFailures()).map(r => r.id), ['late', 'refused']);
        await update.run(503, now + 3 * HOUR, late);
        lateHour = await db.prepare('SELECT * FROM delivery_health_hour WHERE subscription_id = ? AND hour_start = ?').get('late', start);
        assert.equal(Number(lateHour.n), 2);
        assert.equal(Number(lateHour.n4xx), 1);
        assert.equal(Number(lateHour.n5xx), 1);
        assert.deepEqual((await sameFailures()).map(r => r.id), ['refused']);
        await update.run(204, now + 4 * HOUR, late);
        lateHour = await db.prepare('SELECT * FROM delivery_health_hour WHERE subscription_id = ? AND hour_start = ?').get('late', start);
        assert.equal(Number(lateHour.n2xx), 1);
        assert.equal(Number(lateHour.n5xx), 0);
        await update.run(200, now + 3 * HOUR, r1); // a late success anywhere in period clears refusal
        assert.deepEqual(await sameFailures(), []);
        await update.run(402, now + 4 * HOUR, r1);
        // Correct the latest row's creation time (not just sequence or answer time).
        await db.prepare('UPDATE deliveries SET created_at = ?, updated_at = ? WHERE event_id = ?').run(cutoff - 2, now, r2);
        assert.deepEqual(await sameFailures(), [{ id: 'refused', owner: 'refused', last_status: 402 }]);
        assert.deepEqual(await sameEvents(), eventBefore);

        // A transaction that rolls back leaves neither raw rows nor kept sums.
        await assert.rejects(db.tx(async () => { await add('refused', now + 10, 200); throw new Error('fixture rollback'); }), /fixture rollback/);
        assert.deepEqual(await sameFailures(), [{ id: 'refused', owner: 'refused', last_status: 402 }]);
        assert.deepEqual(await sameEvents(), eventBefore);

        // Explain both real query shapes with a traced db; they must not scan raw history.
        const seen = [];
        const traced = new Proxy(db, { get(target, key) {
            if (key === 'prepare') return sql => {
                const stmt = target.prepare(sql);
                return { ...stmt, get: (...args) => { seen.push({ sql, args }); return stmt.get(...args); },
                    all: (...args) => { seen.push({ sql, args }); return stmt.all(...args); } };
            };
            const v = target[key]; return typeof v === 'function' ? v.bind(target) : v;
        } });
        await eventCount(traced, cutoff);
        await eventTypes(traced, week);
        await require('../server/health-sums').failingSubscriptions(traced, cutoff, 100);
        for (const {sql,args} of seen) {
            const row = await db.prepare('EXPLAIN (FORMAT JSON) ' + sql).get(...args);
            const plan = typeof row['QUERY PLAN'] === 'string' ? JSON.parse(row['QUERY PLAN']) : row['QUERY PLAN'];
            const relations = [];
            const visit = x => { if (!x || typeof x !== 'object') return; if (x['Relation Name']) relations.push(x['Relation Name']);
                for (const v of Object.values(x)) visit(v); };
            visit(plan);
            assert.ok(relations.some(x => x.includes('_health_')), JSON.stringify(plan));
            assert.ok(!relations.some(x => ['deliveries','events'].includes(x)), JSON.stringify(plan));
            console.log('kept sum plan:', [...new Set(relations)].join(', '));
        }

        // Prune raw rows from complete and boundary hours; the already observed sums are still exact.
        const beforePrune = await store.failingServiceSubscriptions();
        const beforeDay = Number((await eventCount(db, cutoff)).n);
        await db.prepare('DELETE FROM events WHERE received_at < ?').run(now + 1);
        const remaining = await db.prepare('SELECT count(*) AS n FROM events').get();
        assert.equal(Number(remaining.n), 0);
        assert.deepEqual(await store.failingServiceSubscriptions(), beforePrune);
        assert.deepEqual(normalizedEvents(await eventTypes(db, week)), eventBefore);
        assert.equal(Number((await eventCount(db, cutoff)).n), beforeDay);
        await db.prepare('DELETE FROM subscriptions WHERE id = ?').run('refused');
        assert.deepEqual(await store.failingServiceSubscriptions(), []);
        assert.equal(Number((await db.prepare('SELECT count(*) AS n FROM delivery_health_edge WHERE subscription_id = ?').get('refused')).n), 0);
        assert.equal(Number((await db.prepare('SELECT count(*) AS n FROM delivery_health_hour WHERE subscription_id = ?').get('refused')).n), 0);
        assert.ok(latestWeek.id);
        console.log('health sums: old/new exact, late replacement, cutoff, rollback, pruning, subscription removal and plans');
    } finally { await fixture.close(); }
})().catch(err => { console.error(err); process.exit(1); });
