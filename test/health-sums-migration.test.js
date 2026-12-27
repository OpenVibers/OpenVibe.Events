'use strict';
// Seed an old schema, then run the actual additive migration. No external service or live database.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { createTestDb } = require('openvibe-sdk/testing');
const { createDb } = require('openvibe-sdk/db');
const { MIGRATIONS, createStore } = require('../server/store');
const { eventTypes } = require('../server/health-sums');
(async () => {
    const oldDir = fs.mkdtempSync(path.join(os.tmpdir(), 'events-old-schema-'));
    let fixture, owner;
    try {
        for (const name of fs.readdirSync(MIGRATIONS).filter(n => /^00(?:0\d|1\d|2[01])_.*\.sql$/.test(n))) {
            fs.copyFileSync(path.join(MIGRATIONS, name), path.join(oldDir, name));
        }
        fixture = await createTestDb({ migrations: oldDir, store: process.env.EVENTS_TEST_STORE || 'pglite', service: 'events' });
        const db = fixture.db, now = Date.parse('2026-12-26T00:17:00Z'), hour = 3600000;
        await db.prepare(`INSERT INTO subscriptions (id, consumer, topic_pattern, endpoint, secret, enabled, created_at, updated_at)
          VALUES ('fixture-sub', 'fixture', 'fixture.*', 'http://127.0.0.1:9/fixture', 'synthetic', 1, ?, ?)`).run(now, now);
        const seed = async (id, seq, at, status) => {
            await db.prepare(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id,
              priority, visibility, occurred_at, received_at, payload, publisher)
              VALUES (?, ?, 'fixture.measurement', 1, 'fixture', '{}', 'fixture', 'fixture', ?, 'normal', 'public',
              '2026-12-26T00:00:00Z', ?, '{}', 'fixture')`).run(id, seq, id, at);
            await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
              VALUES (?, 'fixture-sub', ?, 1, 'failed', ?, ?, ?)`).run(id, seq, status, at, at);
        };
        await seed('fixture-old', 1, now - 25 * hour, 401);
        await seed('fixture-new', 2, now - hour, 403);
        owner = fixture.directUrl ? createDb({ url: fixture.directUrl, service: 'events-test-owner', max: 1 }) : db;
        await owner.migrate({ dir: MIGRATIONS, log: { info() {}, warn() {} } });
        const store = createStore(db, { clock: { now: () => now } });
        assert.deepEqual(await store.failingServiceSubscriptions(), [{ id: 'fixture-sub', owner: 'fixture', last_status: 403 }]);
        let types = await eventTypes(db, now - 7 * 24 * hour);
        assert.equal(Number(types[0].n), 2);
        assert.equal(Number(types[0].last), now - hour);
        await seed('fixture-later', 3, now, 200);
        assert.deepEqual(await store.failingServiceSubscriptions(), []);
        types = await eventTypes(db, now - 7 * 24 * hour);
        assert.equal(Number(types[0].n), 3);
        assert.equal(Number(types[0].last), now);
        // A duplicate no-op insert or rerun of the migration cannot add another contribution.
        await db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, status, last_status, created_at, updated_at)
            VALUES ('fixture-later', 'fixture-sub', 3, 1, 'failed', 200, ?, ?) ON CONFLICT DO NOTHING`).run(now, now);
        const snapshot = await db.prepare('SELECT sum(n) AS n FROM delivery_health_hour').get();
        assert.equal(Number(snapshot.n), 3);
        await owner.migrate({ dir: MIGRATIONS, log: { info() {}, warn() {} } });
        assert.equal(Number((await db.prepare('SELECT sum(n) AS n FROM delivery_health_hour').get()).n), 3);
        console.log('health sums migration: existing hot rows backfilled, later insert, duplicate and rerun counted once');
    } finally {
        if (owner && owner !== fixture.db) await owner.close();
        if (fixture) await fixture.close();
        fs.rmSync(oldDir, { recursive: true, force: true });
    }
})().catch(err => { console.error(err); process.exit(1); });
