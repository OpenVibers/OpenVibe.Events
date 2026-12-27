'use strict';
// Pure monitoring queries over an isolated migrated database. Nothing is delivered or published by a worker.
const assert = require('node:assert/strict');
const { testDb } = require('./db');
const { createStore } = require('../server/store');
const { createDb } = require('openvibe-sdk/db');

const HOUR = 3600000, now = Date.parse('2026-12-26T00:00:00Z'), cutoff = now - 24 * HOUR;
const oldCounts = `SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
                         count(*) FILTER (WHERE status = 'delivered') AS delivered,
                         count(*) FILTER (WHERE status = 'failed') AS failed,
                         count(*) FILTER (WHERE status = 'dead') AS dead FROM deliveries`;
const oldFailures = `WITH recent AS (
    SELECT d.subscription_id, BOOL_AND(COALESCE(d.last_status, 0) BETWEEN 400 AND 499) AS all_4xx
    FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id
    WHERE s.project_id IS NULL AND s.consumer NOT LIKE 'app:%' AND d.created_at >= ? GROUP BY d.subscription_id)
    SELECT s.id, s.consumer AS owner, l.last_status FROM recent r JOIN subscriptions s ON s.id = r.subscription_id
    JOIN LATERAL (SELECT d.last_status FROM deliveries d WHERE d.subscription_id = s.id ORDER BY d.created_at DESC, d.seq DESC, d.event_id DESC LIMIT 1) l ON true
    WHERE r.all_4xx AND EXISTS (SELECT 1 FROM deliveries old WHERE old.subscription_id = s.id AND old.created_at < ? AND old.last_status BETWEEN 400 AND 499)
    ORDER BY s.id LIMIT ?`;

async function seedEvents(db, first, last) {
    await db.prepare(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id,
        trace_id, priority, visibility, occurred_at, received_at, payload, publisher)
        SELECT 'fixture_' || n, n, 'fixture.measurement', 1, 'fixture', '{}', 'fixture', 'fixture', 'fixture_' || n,
               'normal', 'internal', '2026-12-26T00:00:00Z', ?, '{}', 'fixture'
        FROM generate_series(?::bigint, ?::bigint) AS n`).run(now, first, last);
}

(async () => {
    const fixture = await testDb();
    let owner;
    try {
        const db = fixture.db;
        owner = fixture.directUrl ? createDb({ url: fixture.directUrl, service: 'events-test-owner', max: 1 }) : db;
        const add = db.prepare(`INSERT INTO subscriptions (id, consumer, topic_pattern, endpoint, secret, enabled, created_at, updated_at, project_id)
            VALUES (?, ?, 'fixture.*', 'http://127.0.0.1:9/fixture', 'synthetic', 1, ?, ?, ?)`);
        for (let i = 0; i < 7; i++) await add.run(`s${i}`, i === 4 ? 'app:fixture' : `fixture${i}`, now, now, i === 5 ? 'fixture-project' : null);
        await seedEvents(db, 1, 300);
        // Six mixed 50-row histories: exact qualifier, a non-4xx inside the recent window but not the last
        // few, no old 4xx, no recent row, excluded app, excluded project. Creation order differs from sequence.
        await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
          SELECT 'fixture_' || n, 's' || ((n-1)/50), n, 1,
            CASE WHEN n % 5 = 0 THEN 'pending' WHEN n % 5 = 1 THEN 'failed' WHEN n % 5 = 2 THEN 'dead' ELSE 'delivered' END,
            CASE WHEN (n-1)/50 = 1 AND (n-1)%50 = 20 THEN NULL
                 WHEN (n-1)/50 = 2 AND (n-1)%50 > 24 THEN 200 ELSE 400 + ((n-1)%50) END,
            ?::bigint - (((n-1)%50) + CASE WHEN (n-1)/50 = 3 THEN 25 ELSE 0 END) * ?::bigint, ?
          FROM generate_series(1,300) AS n`).run(now, HOUR, now);
        const seen = [];
        const traced = new Proxy(db, { get(target, key) {
            if (key === 'prepare') return sql => {
                const stmt = target.prepare(sql);
                if (!/count\(\*\) FILTER \(WHERE status|SELECT s\.id, s\.consumer AS owner, l\.last_status/.test(sql)) return stmt;
                return { ...stmt, get: (...args) => { seen.push({ sql, args }); return stmt.get(...args); },
                    all: (...args) => { seen.push({ sql, args }); return stmt.all(...args); } };
            };
            const v = target[key]; return typeof v === 'function' ? v.bind(target) : v;
        } });
        const store = createStore(traced, { clock: { now: () => now } });
        const exact = await db.prepare(oldCounts).get();
        const beforeAnalyze = await store.deliveryCountSnapshot({ fresh: true });
        assert.equal(beforeAnalyze.deliveredApproximate, false);
        assert.equal(beforeAnalyze.counts.delivered, Number(exact.delivered));
        await owner.query('ANALYZE deliveries'); await owner.query('ANALYZE subscriptions');
        const snapshot = await store.deliveryCountSnapshot({ fresh: true });
        assert.equal(snapshot.deliveredApproximate, false);
        const counts = snapshot.counts;
        for (const key of ['pending', 'failed', 'dead']) assert.equal(counts[key], Number(exact[key]), key);
        assert.deepEqual(Object.keys(counts).sort(), ['dead', 'delivered', 'failed', 'pending']);
        assert.ok(counts.delivered >= 0 && Number.isInteger(counts.delivered));
        assert.equal(counts.delivered, Number(exact.delivered), 'analyzed small table remains exact');
        const prior = (await db.prepare(oldFailures).all(cutoff, cutoff, 100)).map(r => ({ id: String(r.id), owner: String(r.owner), last_status: r.last_status == null ? null : Number(r.last_status) }));
        assert.deepEqual(prior, [{ id: 's0', owner: 'fixture0', last_status: 400 }], 'fixture distinguishes old successful/null/eligible histories and sequence from creation time');
        assert.deepEqual(await store.failingServiceSubscriptions(), prior);

        // A small table's analyzed estimate is now stale: exact count still follows the new row.
        await seedEvents(db, 301, 301);
        await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
            VALUES ('fixture_301', 's6', 301, 1, 'delivered', 200, ?, ?)`).run(now, now);
        const staleSmall = await store.deliveryCountSnapshot({ fresh: true });
        assert.equal(staleSmall.deliveredApproximate, false);
        assert.equal(staleSmall.counts.delivered, Number(exact.delivered) + 1);

        // Add a large, entirely delivered history, so the partial-status index is genuinely selective.
        await seedEvents(db, 302, 20000);
        await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
            SELECT 'fixture_' || n, 's6', n, 1, 'delivered', 200, ?::bigint - n, ? FROM generate_series(302,20000) AS n`).run(now, now);
        await owner.query('ANALYZE deliveries'); await owner.query('ANALYZE subscriptions');
        seen.length = 0;
        const large = await store.deliveryCountSnapshot({ fresh: true });
        assert.equal(large.deliveredApproximate, true, 'large analyzed table is explicitly estimated');
        const current = await db.prepare(oldCounts).get();
        for (const key of ['pending', 'failed', 'dead']) assert.equal(large.counts[key], Number(current[key]));
        assert.deepEqual(await store.failingServiceSubscriptions(), prior);
        assert.equal(seen.length, 2, 'explain the actual two executed queries');
        for (const query of seen) {
            const row = await db.prepare('EXPLAIN (FORMAT JSON) ' + query.sql).get(...query.args);
            const plan = typeof row['QUERY PLAN'] === 'string' ? JSON.parse(row['QUERY PLAN']) : row['QUERY PLAN'];
            const nodes = [];
            const visit = x => { if (!x || typeof x !== 'object') return; if (x['Node Type']) nodes.push(x); for (const v of Object.values(x)) visit(v); };
            visit(plan);
            const scans = nodes.filter(x => ['deliveries', 'delivery_health_hour', 'delivery_health_edge'].includes(x['Relation Name']));
            assert.ok(scans.length, JSON.stringify(plan));
            if (query.sql.includes('delivery_health_hour')) {
                assert.ok(scans.every(x => x['Relation Name'] !== 'deliveries'), 'health never reads raw deliveries');
                assert.ok(scans.some(x => x['Relation Name'] === 'delivery_health_hour'), JSON.stringify(scans));
            } else {
                assert.ok(scans.some(x => x['Relation Name'] === 'deliveries'), JSON.stringify(scans));
                assert.ok(scans.every(x => x['Node Type'] !== 'Seq Scan'), JSON.stringify(scans));
            }
            console.log('delivery monitoring plan:', scans.map(x => `${x['Node Type']} ${x['Relation Name']} ${x['Index Name'] || ''}`).join(', '));
        }
        const { createMetrics } = require('../server/metrics');
        const metrics = await createMetrics({ store }).registry.metricsAsync();
        assert.match(metrics, /events_deliveries_approximate\{status="delivered"\} 1\n/);
        assert.ok(metrics.includes(`events_deliveries{status="delivered"} ${large.counts.delivered}\n`));
        console.log('delivery monitoring indexes: small exact, large labeled estimate, counts avoid sequential delivery scans; health uses kept sums');
    } finally { if (owner && owner !== fixture.db) await owner.close(); await fixture.close(); }
})().catch(err => { console.error(err); process.exit(1); });
