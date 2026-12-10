'use strict';
// A first-party subscription to an /internal/ path on a public host can never be delivered: every public site's
// nginx answers /internal/ with 404. 12-10: Bench's and Cam's account-export subscriptions pointed at
// https://bench.openvibe.services/internal/events and https://openvibe.cam/internal/events from October on, every
// delivery was a 404, and their parts were missing from every account export until the main session found them by
// hand. Now Events refuses such an endpoint where the subscription is made (422, the loopback fix named) and fails
// an existing one for good at delivery time without sending anything.
//   node test/endpoint-internal-path.test.js
const assert = require('assert');
const { ids } = require('openvibe-contracts');
const { checkEndpoint, isInternalPath } = require('../server/endpoints');
const { boot, request, serviceToken, envelope, suite } = require('./helpers');

const t = suite('endpoint-internal-path');
const ALLOWED = ['127.0.0.1', '*.openvibe.*'];

t('checkEndpoint: /internal/ only on a loopback host, the way nginx matches the path', () => {
    for (const ep of [
        'https://bench.openvibe.services/internal/events',
        'https://openvibe.cam/internal/events',
        'http://openvibe.cam/internal/events',
        'https://openvibe.cam/internal',
        'https://openvibe.cam/INTERNAL/events',
        'https://openvibe.cam//internal/events',
        'https://openvibe.cam/%69nternal/events',
        'https://openvibe.cam/internal/events?x=1',
    ]) {
        const r = checkEndpoint(ep, ALLOWED);
        assert.strictEqual(r.ok, false, ep);
        assert.match(r.reason, /every public site answers with 404/, ep);
        assert.match(r.reason, /http:\/\/127\.0\.0\.1:<its port>\//, `${ep}: the reason names the fix`);
    }
    for (const ep of [
        'http://127.0.0.1:5110/internal/events',
        'http://127.0.0.1/internal',
        'https://bench.openvibe.services/hooks/events',
        'https://openvibe.cam/internal-docs',
        'https://openvibe.cam/api/internal/events',
    ]) {
        assert.strictEqual(checkEndpoint(ep, ALLOWED).ok, true, ep);
    }
    assert.strictEqual(checkEndpoint('http://localhost:5110/internal/events', ['localhost']).ok, true, 'localhost is loopback when allowed');
    assert.strictEqual(checkEndpoint('http://[::1]:5110/internal/events', ['::1']).ok, true, '::1 is loopback when allowed');
    assert.match(checkEndpoint('http://localhost:5110/internal/events', ALLOWED).reason, /allow-list/, 'the allow-list still decides the host');
    assert.strictEqual(isInternalPath('/internal/%E0%A4%A'), true, 'a broken escape is matched raw');
});

let h;
t('boot', async () => { h = await boot(); });

t('POST /api/v1/subscriptions refuses a public /internal/ endpoint with 422 and the fix', async () => {
    const token = serviceToken('bench', ['events.subscription.manage']);
    const bad = await request(h.base, 'POST', '/api/v1/subscriptions', { token, body: { topic_pattern: 'network.account.deleted', endpoint: 'https://bench.openvibe.services/internal/events' } });
    assert.strictEqual(bad.status, 422, bad.text);
    assert.strictEqual(bad.body.code, 'events.endpoint_not_allowed');
    assert.match(bad.body.detail, /loopback address/);
    const good = await request(h.base, 'POST', '/api/v1/subscriptions', { token, body: { topic_pattern: 'network.account.deleted', endpoint: 'http://127.0.0.1:5110/internal/events' } });
    assert.strictEqual(good.status, 201, good.text);
    const listed = await request(h.base, 'GET', '/api/v1/subscriptions', { token });
    assert.deepStrictEqual(listed.body.subscriptions.map((s) => s.endpoint), ['http://127.0.0.1:5110/internal/events']);
});

t('an existing public /internal/ subscription fails for good at delivery time, nothing sent', async () => {
    const sent = [];
    const h2 = await boot({ deliveryFetch: async (url) => { sent.push(url); return new Response(null, { status: 404 }); } });
    try {
        const id = `sub_${ids.ulid()}`;
        await h2.store.createSubscription({ id, consumer: 'svc:cam', topicPattern: 'live.stream.*', endpoint: 'https://openvibe.cam/internal/events', secret: 'w'.repeat(40) });
        const env = envelope('live');
        const r = await request(h2.base, 'POST', '/api/v1/events', { token: serviceToken('live', ['events.event.publish']), body: env });
        assert.ok(r.status === 201 || r.status === 200, r.text);
        await h2.worker.drain();
        const d = await h2.store.getDelivery(env.event_id, id);
        assert.strictEqual(d.status, 'dead', 'never retried');
        assert.match(d.last_error, /every public site answers with 404/);
        assert.deepStrictEqual(sent, [], 'no request left Events');
    } finally {
        await h2.stop();
    }
});

t('stop', async () => { await h.stop(); });

t.run();
