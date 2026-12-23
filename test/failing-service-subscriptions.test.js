'use strict';
/**
 * The readiness/status flag for persistently failing service subscriptions (plan item 43):
 * a service subscription whose deliveries in the last 24 hours were all 4xx and that also had
 * an older 4xx delivery is listed with its id, owner and last status; an optional readiness
 * failure degrades /api/ready without making it unready and sends no event/page.
 */
const assert = require('assert');
const { boot, request, envelope, suite } = require('./helpers');

const t = suite('failing-service-subscriptions');
const HOUR = 60 * 60 * 1000;
const DAY = 24 * HOUR;
let h;
let now;
const events = {};

async function subscribe(id, consumer, topic, projectId = null) {
    await h.store.createSubscription({
        id, consumer, topicPattern: topic, endpoint: 'http://127.0.0.1:9/hook',
        secret: 's'.repeat(40), projectId, env: 'production',
    });
}

async function publish(key, eventType, appSub = null, createdAt = null) {
    const env = envelope('live', {
        event_type: eventType, trace_id: `tr_${key}`, priority: 'important', visibility: 'internal',
    });
    await h.store.insertBatch([env], { publisher: 'svc:live', requestId: null });
    events[key] = env.event_id;
    if (appSub) {
        // An app subscription sees only its project's events; insert its delivery row directly for the flag test.
        const row = await h.db.prepare('SELECT id, seq FROM events WHERE id = ?').get(env.event_id);
        await h.db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, attempt, status, last_status, created_at, updated_at)
            VALUES (?, ?, ?, 1, 1, 'dead', 404, ?, ?)`).run(row.id, appSub, row.seq, createdAt, createdAt);
    }
}

const mark = (eventKey, subId, lastStatus, createdAt) => h.db.prepare(
    `UPDATE deliveries SET status = ?, attempt = 1, last_status = ?, last_error = ?, created_at = ?, updated_at = ?
      WHERE event_id = ? AND subscription_id = ?`,
).run(lastStatus >= 200 && lastStatus < 300 ? 'delivered' : 'dead', lastStatus,
    lastStatus >= 400 ? `HTTP ${lastStatus}` : null, createdAt, createdAt, events[eventKey], subId);

t('boot and seed subscriptions with failure histories', async () => {
    h = await boot({ env: { EVENTS_DLQ_DEGRADED_AT: '1000' } });
    now = h.clock.now();
    await subscribe('sub_service_fail', 'media', 'live.fail.*');
    await subscribe('sub_recent_only', 'games', 'live.recent.*');
    await subscribe('sub_old_success', 'live', 'live.ok.*');
    await subscribe('sub_stale_fail', 'tools', 'live.stale.*');
    await subscribe('sub_app_fail', 'app:app_01J8Z3Q4R5S6T7V8W9X0Y1ZAAA', 'live.app.*', 'prj_app_1');

    // Failing for >24h: an old 401 delivery and a recent 403 delivery (last_status must be 403).
    await publish('failOld', 'live.fail.started');
    await publish('failRecent', 'live.fail.started');
    await mark('failOld', 'sub_service_fail', 401, now - 25 * HOUR);
    await mark('failRecent', 'sub_service_fail', 403, now - HOUR);

    // Only a recent 4xx delivery: no failure older than 24h, so not flagged.
    await publish('recent', 'live.recent.started');
    await mark('recent', 'sub_recent_only', 404, now - 2 * HOUR);

    // Old 4xx but a recent 200 delivery: no longer all 4xx in the last day.
    await publish('okOld', 'live.ok.started');
    await publish('okRecent', 'live.ok.started');
    await mark('okOld', 'sub_old_success', 404, now - 25 * HOUR);
    await mark('okRecent', 'sub_old_success', 200, now - HOUR);

    // Old 4xx with no delivery in the last 24h: stale, not an active 24h failure.
    await publish('stale', 'live.stale.started');
    await mark('stale', 'sub_stale_fail', 404, now - 25 * HOUR);

    // A developer app's subscription is not a service subscription.
    await publish('appOld', 'live.app.started', 'sub_app_fail', now - 25 * HOUR);
    await publish('appRecent', 'live.app.started', 'sub_app_fail', now - HOUR);
});

t('store lists only the persistently failing service subscription with its last status', async () => {
    assert.strictEqual(typeof h.store.failingServiceSubscriptions, 'function');
    assert.deepStrictEqual(await h.store.failingServiceSubscriptions(), [
        { id: 'sub_service_fail', owner: 'media', last_status: 403 },
    ]);
});

t('/api/ready flags it on the status surface without unready or sending pages', async () => {
    const before = Number((await h.db.prepare('SELECT COUNT(*) AS n FROM events').get()).n);
    const r = await request(h.base, 'GET', '/api/ready');
    assert.strictEqual(r.status, 200);
    assert.strictEqual(r.body.ready, true);
    assert.strictEqual(r.body.status, 'degraded');
    assert.ok(r.body.degraded.includes('service_subscriptions'));
    const c = r.body.checks.service_subscriptions;
    assert.strictEqual(c.status, 'fail');
    assert.strictEqual(c.required, false);
    assert.match(c.error, /sub_service_fail/);
    assert.match(c.error, /owner media/);
    assert.match(c.error, /last status 403/);
    assert.deepStrictEqual(c.detail, { subscriptions: [{ id: 'sub_service_fail', owner: 'media', last_status: 403 }] });
    assert.strictEqual(typeof c.latency_ms, 'number');
    assert.ok(Date.parse(c.checked_at));
    const after = Number((await h.db.prepare('SELECT COUNT(*) AS n FROM events').get()).n);
    assert.strictEqual(after, before, 'checking readiness sends no event/page');
});

t('a recent success clears the flag', async () => {
    await mark('failRecent', 'sub_service_fail', 200, now - HOUR);
    const r = await request(h.base, 'GET', '/api/ready');
    assert.strictEqual(r.status, 200);
    assert.strictEqual(r.body.status, 'ready');
    assert.strictEqual(r.body.checks.service_subscriptions.status, 'ok');
    assert.deepStrictEqual(r.body.checks.service_subscriptions.detail, { subscriptions: [] });
    assert.strictEqual((await h.store.failingServiceSubscriptions()).length, 0);
    await h.close();
});

t.run();
