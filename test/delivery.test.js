'use strict';
const assert = require('assert');
const crypto = require('crypto');
const { verifyDelivery, verifyDeliveryV2, signV2, sign } = require('../lib/client');
const cursor = require('../server/cursor');
const { boot, request, serviceToken, envelope, subscriber, suite, sleep } = require('./helpers');

const t = suite('delivery');
let h;
const live = serviceToken('live', ['events.event.publish']);
const media = serviceToken('media', ['events.subscription.manage']);
const admin = serviceToken('ops', ['events.delivery.admin']);

async function subscribe(token, body) {
    return await request(h.base, 'POST', '/api/v1/subscriptions', { token, body });
}
async function publish(env) {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    assert.ok(r.status === 201 || r.status === 200, r.text);
    return r.body;
}

t('signV2 / verifyDeliveryV2: HMAC of "<t>.<raw body>", ±300 s, constant-time', async () => {
    const secret = `whsec_${'cd'.repeat(32)}`;
    const raw = Buffer.from(JSON.stringify({ event: { event_id: 'evt_1' } }));
    const now = 1790000000000;
    const t = Math.floor(now / 1000);
    const v2 = signV2(raw, secret, t);
    assert.strictEqual(v2, `t=${t},v2=${crypto.createHmac('sha256', secret).update(`${t}.${raw}`).digest('hex')}`);
    const headers = { 'x-openvibe-timestamp': String(t), 'x-openvibe-signature-v2': v2, 'x-openvibe-signature': sign(raw, secret) };
    assert.ok(verifyDeliveryV2(raw, headers, secret, { now }));
    assert.ok(verifyDeliveryV2(raw.toString(), new Headers(headers), secret, { now }), 'Fetch Headers and string bodies');
    assert.ok(verifyDeliveryV2(raw, { 'X-OpenVibe-Signature-V2': v2 }, secret, { now }), 'any header case; X-OpenVibe-Timestamp optional');
    assert.ok(verifyDeliveryV2(raw, headers, secret, { now: now + 300000 }), 'edge of the window');
    assert.ok(verifyDeliveryV2(raw, headers, secret, { now: now - 300000 }));
    assert.ok(!verifyDeliveryV2(raw, headers, secret, { now: now + 301000 }), 'too old');
    assert.ok(!verifyDeliveryV2(raw, headers, secret, { now: now - 301000 }), 'too far in the future');
    assert.ok(verifyDeliveryV2(raw, headers, secret, { now: now + 3600000, toleranceSec: 3601 }));
    assert.ok(!verifyDeliveryV2(raw, headers, 'whsec_other', { now }));
    assert.ok(!verifyDeliveryV2(Buffer.from(raw.toString().replace('evt_1', 'evt_2')), headers, secret, { now }), 'body changed');
    assert.ok(!verifyDeliveryV2(raw, { ...headers, 'x-openvibe-signature-v2': v2.replace(`t=${t}`, `t=${t + 1}`) }, secret, { now }), 'timestamp changed');
    assert.ok(!verifyDeliveryV2(raw, { ...headers, 'x-openvibe-timestamp': String(t + 1) }, secret, { now }), 'X-OpenVibe-Timestamp must match t');
    assert.ok(verifyDeliveryV2(raw, { 'x-openvibe-signature-v2': `${v2},v2=${'0'.repeat(64)}` }, secret, { now }), 'one of several v2 values');
    for (const bad of [undefined, '', 'v2=abc', `t=${t}`, `t=${t},t=${t},${v2.split(',')[1]}`, `t=x${t},${v2.split(',')[1]}`, `t=${t},v2=00`, 'garbage', sign(raw, secret)]) {
        assert.ok(!verifyDeliveryV2(raw, { 'x-openvibe-signature-v2': bad }, secret, { now }), String(bad));
    }
    assert.ok(!verifyDeliveryV2(raw, headers, '', { now }));
    assert.ok(!verifyDeliveryV2(null, headers, secret, { now }));
    assert.throws(() => verifyDeliveryV2(raw, headers, secret, { toleranceSec: -1 }), TypeError);
    assert.throws(() => signV2(raw, secret, 1.5), TypeError);
    assert.match(signV2(raw, secret), /^t=\d{10},v2=[0-9a-f]{64}$/, 'defaults to now');
});

t('boot', async () => { h = await boot(); });

t('subscription API: create, list own, secret shown once', async () => {
    const stub = await subscriber();
    const r = await subscribe(media, { topic_pattern: 'live.demo.*', endpoint: stub.url });
    assert.strictEqual(r.status, 201, r.text);
    assert.match(r.body.id, /^sub_/);
    assert.strictEqual(r.body.consumer, 'media');
    assert.match(r.body.secret, /^whsec_[0-9a-f]{64}$/);
    const list = await request(h.base, 'GET', '/api/v1/subscriptions', { token: media });
    assert.strictEqual(list.body.subscriptions.length, 1);
    assert.strictEqual(list.body.subscriptions[0].secret, undefined);
    const other = await request(h.base, 'GET', '/api/v1/subscriptions', { token: serviceToken('games', ['events.subscription.manage']) });
    assert.strictEqual(other.body.subscriptions.length, 0, 'consumers only see their own');
    const dup = await subscribe(media, { topic_pattern: 'live.demo.*', endpoint: stub.url });
    assert.strictEqual(dup.status, 409);
    const foreign = await request(h.base, 'POST', `/api/v1/subscriptions/${r.body.id}/disable`, { token: serviceToken('games', ['events.subscription.manage']) });
    assert.strictEqual(foreign.status, 404, 'cannot disable another consumer\'s subscription');
    const noCap = await subscribe(serviceToken('media', ['events.event.read']), { topic_pattern: 'x.y.z', endpoint: stub.url });
    assert.strictEqual(noCap.status, 403);
    await request(h.base, 'POST', `/api/v1/subscriptions/${r.body.id}/disable`, { token: media });
    await stub.close();
});

t('subscription secret: supplied 32..256 kept, a duplicate 409 names the existing id', async () => {
    const stub = await subscriber();
    const secret = `whsec_${'ab'.repeat(32)}`;                       // 70 characters
    const created = await subscribe(media, { topic_pattern: 'live.secret.*', endpoint: stub.url, secret });
    assert.strictEqual(created.status, 201, created.text);
    assert.strictEqual(created.body.secret, secret, 'the supplied secret is kept and returned once');
    const dup = await subscribe(media, { topic_pattern: 'live.secret.*', endpoint: stub.url, secret });
    assert.strictEqual(dup.status, 409);
    assert.strictEqual(dup.body.code, 'events.subscription_exists');
    assert.match(dup.body.subscription_id, /^sub_/, 'the 409 carries the existing id');
    assert.strictEqual(dup.body.subscription_id, created.body.id);

    // The bound is 32..256 (server/api/subscriptions.js); refuse it here, not with a late delivery failure.
    const bounds = [
        ['boundshort', 'x'.repeat(31), 422],
        ['boundlong', 'x'.repeat(257), 422],
        ['bound32', 'x'.repeat(32), 201],
        ['bound256', 'x'.repeat(256), 201],
    ];
    const made = [];
    for (const [service, value, status] of bounds) {
        const token = serviceToken(service, ['events.subscription.manage']);
        const res = await subscribe(token, { topic_pattern: 'live.bound.*', endpoint: stub.url, secret: value });
        assert.strictEqual(res.status, status, `${service}: ${res.text}`);
        if (status === 422) {
            assert.strictEqual(res.body.code, 'events.bad_request');
            assert.match(res.body.detail, /32\.\.256/);
        } else {
            assert.strictEqual(res.body.secret, value);
            made.push([token, res.body.id]);
        }
    }
    await request(h.base, 'POST', `/api/v1/subscriptions/${created.body.id}/disable`, { token: media });
    for (const [token, id] of made) await request(h.base, 'POST', `/api/v1/subscriptions/${id}/disable`, { token });
    await stub.close();
});

t('SSRF: only http(s) endpoints on 127.0.0.1 or *.openvibe.* are accepted', async () => {
    const bad = [
        'http://10.0.0.5/hook', 'http://169.254.169.254/latest/meta-data', 'http://localhost:4000/x', 'http://[::1]:4000/x',
        'https://evil.example/hook', 'https://openvibe.live.evil.com/x', 'https://xopenvibe.live/x', 'file:///etc/passwd',
        'gopher://127.0.0.1:25/', 'http://user:pw@127.0.0.1/x', 'http://0.0.0.0:4000/x', 'https://openvibe.network./x', 'not a url',
    ];
    for (const endpoint of bad) {
        const r = await subscribe(media, { topic_pattern: 'live.*', endpoint });
        assert.strictEqual(r.status, 422, endpoint);
        assert.strictEqual(r.body.code, 'events.endpoint_not_allowed', endpoint);
    }
    // A public host's /internal/ answers 404 everywhere (nginx), so it is refused too: test/endpoint-internal-path.test.js.
    for (const endpoint of ['http://127.0.0.1:3000/internal/events', 'https://openvibe.live/hooks/events', 'https://live.openvibe.network/hook']) {
        const r = await subscribe(serviceToken('ssrfok', ['events.subscription.manage']), { topic_pattern: 'nothing.matches.this', endpoint });
        assert.strictEqual(r.status, 201, endpoint);
    }
    // http://2130706433/ is 127.0.0.1 once parsed; it is stored normalised.
    const r = await subscribe(serviceToken('ssrfok', ['events.subscription.manage']), { topic_pattern: 'nothing.matches.that', endpoint: 'http://2130706433:9/x' });
    assert.strictEqual(r.status, 201);
    assert.strictEqual(r.body.endpoint, 'http://127.0.0.1:9/x');
});

t('success: signed POST (v2 only), verified by verifyDeliveryV2; trace propagated', async () => {
    const stub = await subscriber();
    const sub = (await subscribe(media, { topic_pattern: 'live.stream.*', endpoint: stub.url })).body;
    const env = envelope('live', { trace_id: '4bf92f3577b34da6a3ce929d0e0e4736' });
    await publish(env);
    assert.strictEqual((await h.store.getDelivery(env.event_id, sub.id)).status, 'pending', 'persisted before delivery');
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 1);
    const call = stub.calls[0];
    assert.strictEqual(call.headers['x-openvibe-signature'], undefined, 'no v1 signature any more (C-60 retired)');
    assert.ok(verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() }));
    assert.ok(!verifyDeliveryV2(call.rawBody, call.headers, 'whsec_wrong_secret_wrong_secret_wrong', { now: h.clock.now() }));
    assert.ok(!verifyDeliveryV2(Buffer.concat([call.rawBody, Buffer.from(' ')]), call.headers, sub.secret, { now: h.clock.now() }));
    const ts = Number(call.headers['x-openvibe-timestamp']);
    assert.strictEqual(ts, Math.floor(h.clock.now() / 1000), 'X-OpenVibe-Timestamp is the attempt time in unix seconds');
    assert.match(call.headers['x-openvibe-signature-v2'], new RegExp(`^t=${ts},v2=[0-9a-f]{64}$`));
    assert.ok(verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() }));
    assert.ok(!verifyDeliveryV2(call.rawBody, call.headers, 'whsec_wrong_secret_wrong_secret_wrong', { now: h.clock.now() }));
    assert.ok(!verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() + 301000 }), 'a replay after the window fails');
    assert.strictEqual(call.headers['x-openvibe-event-id'], env.event_id);
    assert.match(call.headers.traceparent, /^00-4bf92f3577b34da6a3ce929d0e0e4736-[0-9a-f]{16}-01$/);
    assert.deepStrictEqual(call.body.event.payload, env.payload);
    assert.strictEqual(call.body.seq, undefined);
    assert.strictEqual(call.headers['x-openvibe-seq'], undefined);
    const d = await h.store.getDelivery(env.event_id, sub.id);
    assert.strictEqual(d.status, 'delivered');
    assert.strictEqual(d.attempt, 1);
    await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/disable`, { token: media });
    await stub.close();
});

t('retries with backoff (injectable clock), then DLQ after 8 attempts, then replay', async () => {
    let healthy = false;
    const stub = await subscriber(() => (healthy ? 200 : 503));
    const sub = (await subscribe(media, { topic_pattern: 'live.retry.*', endpoint: stub.url })).body;
    const env = envelope('live', { event_type: 'live.retry.me' });
    await publish(env);
    const expectedWaits = [1000, 5000, 30000, 120000, 600000, 3600000, 3600000];
    for (let attempt = 1; attempt <= 8; attempt++) {
        await h.worker.drain();
        assert.strictEqual(stub.calls.length, attempt, `attempt ${attempt} made`);
        const call = stub.calls[attempt - 1];
        assert.strictEqual(call.headers['x-openvibe-timestamp'], String(Math.floor(h.clock.now() / 1000)), 'every retry is signed with a fresh timestamp');
        assert.ok(verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() }));
        if (attempt > 1) assert.notStrictEqual(call.headers['x-openvibe-signature-v2'], stub.calls[attempt - 2].headers['x-openvibe-signature-v2']);
        const d = await h.store.getDelivery(env.event_id, sub.id);
        assert.strictEqual(d.attempt, attempt);
        if (attempt < 8) {
            assert.strictEqual(d.status, 'failed');
            assert.strictEqual(d.next_attempt_at - h.clock.now(), expectedWaits[attempt - 1]);
            h.clock.advance(expectedWaits[attempt - 1] - 1);
            await h.worker.drain();
            assert.strictEqual(stub.calls.length, attempt, 'not retried before the backoff elapses');
            h.clock.advance(1);
        } else {
            assert.strictEqual(d.status, 'dead');
            assert.strictEqual(d.last_error, 'HTTP 503');
        }
    }
    h.clock.advance(86400000);
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 8, 'a dead delivery is never retried on its own');

    const dlq = await request(h.base, 'GET', `/api/v1/deliveries?status=dead&subscription_id=${sub.id}`, { token: admin });
    assert.strictEqual(dlq.status, 200);
    assert.strictEqual(dlq.body.deliveries.length, 1);
    assert.strictEqual(dlq.body.deliveries[0].event_id, env.event_id);
    const denied = await request(h.base, 'GET', '/api/v1/deliveries?status=dead', { token: media });
    assert.strictEqual(denied.status, 403);

    healthy = true;
    const rp = await request(h.base, 'POST', '/api/v1/deliveries/replay', { token: admin, body: { subscription_id: sub.id, event_ids: [env.event_id] } });
    assert.strictEqual(rp.status, 200, rp.text);
    assert.strictEqual(rp.body.queued, 1);
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 9);
    assert.strictEqual((await h.store.getDelivery(env.event_id, sub.id)).status, 'delivered');
    await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/disable`, { token: media });
    await stub.close();
});

t('replay from_seq re-sends retained matching events (new subscription catches up)', async () => {
    const e1 = envelope('live', { event_type: 'live.history.a' });
    const e2 = envelope('live', { event_type: 'live.history.b' });
    const e3 = envelope('live', { event_type: 'live.other.c' });
    const { cursor: firstCursor } = await publish(e1);
    await publish(e2);
    await publish(e3);
    const stub = await subscriber();
    const sub = (await subscribe(media, { topic_pattern: 'live.history.*', endpoint: stub.url })).body;
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 0, 'subscriptions only get events published after they exist');
    const rp = await request(h.base, 'POST', '/api/v1/deliveries/replay', { token: admin, body: { subscription_id: sub.id, from_seq: cursor.decode(firstCursor).seq } });
    assert.strictEqual(rp.body.queued, 2);
    await h.worker.drain();
    assert.deepStrictEqual(stub.calls.map(c => c.body.event.event_id), [e1.event_id, e2.event_id]);
    await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/disable`, { token: media });
    await stub.close();
});

t('a pause keeps its missed events: resume reports them, delivers them once or discards them only when told', async () => {
    const stub = await subscriber();
    const sub = (await subscribe(media, { topic_pattern: 'live.pause.*', endpoint: stub.url })).body;
    const enable = async (body) => await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/enable`, { token: media, body });
    const disable = async () => await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/disable`, { token: media });
    const sent = () => stub.calls.map(c => c.body.event.event_id);
    const [e1, e2, e3, e4, e5, e6] = ['a', 'b', 'c', 'd', 'e', 'f'].map(x => envelope('live', { event_type: `live.pause.${x}` }));
    await publish(e1);
    await h.worker.drain();
    assert.strictEqual((await disable()).status, 200);
    await disable();                                           // a second pause keeps the gap where the first one began
    await publish(e2);
    await publish(e3);
    await publish(envelope('live', { event_type: 'live.elsewhere.x' }));
    await h.worker.drain();
    assert.deepStrictEqual(sent(), [e1.event_id], 'nothing is sent while paused');

    assert.strictEqual((await enable({ missed: 'resend' })).status, 422, 'an unknown choice is refused');
    const kept = await enable();
    assert.strictEqual(kept.status, 200, kept.text);
    assert.strictEqual(kept.body.enabled, true);
    assert.deepStrictEqual(kept.body.missed, { action: 'kept', events: 2, complete: true }, 'a plain resume reports the gap and keeps it');
    await publish(e4);
    await h.worker.drain();
    assert.deepStrictEqual(sent(), [e1.event_id, e4.event_id], 'a plain resume sends new events only');

    const queued = await enable({ missed: 'deliver' });
    assert.deepStrictEqual(queued.body.missed, { action: 'queued', events: 2, complete: true });
    await h.worker.drain();
    assert.deepStrictEqual(sent(), [e1.event_id, e4.event_id, e2.event_id, e3.event_id], 'the missed events, each id once');
    assert.strictEqual((await enable({ missed: 'deliver' })).body.missed, null, 'the gap is closed: nothing is sent twice');
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 4);

    await disable();
    await publish(e5);
    await publish(e6);
    assert.deepStrictEqual((await enable({ missed: 'discard' })).body.missed, { action: 'discarded', events: 2, complete: true });
    assert.strictEqual((await enable({ missed: 'deliver' })).body.missed, null, 'a discard is final');
    await h.worker.drain();
    assert.strictEqual(stub.calls.length, 4, 'discarded events are never sent');
    await disable();
    await stub.close();
});

t('priority classes: critical before important before low', async () => {
    const orders = [[], [], []];
    const stubs = [];
    for (let i = 0; i < 3; i++) stubs.push(await subscriber((c) => { orders[i].push(c.body.event.priority); return 204; }));
    for (let i = 0; i < 3; i++) await subscribe(serviceToken(`prio${i}`, ['events.subscription.manage']), { topic_pattern: 'live.prio.*', endpoint: stubs[i].url });
    // Low first, critical last: the queue must still send critical first.
    await publish(envelope('live', { event_type: 'live.prio.x', priority: 'low' }));
    await publish(envelope('live', { event_type: 'live.prio.x', priority: 'important' }));
    await publish(envelope('live', { event_type: 'live.prio.x', priority: 'critical' }));
    // A probe claim (leased for 1 ms) sees each subscription's head; its leases then lapse and the worker claims again.
    const due = await h.store.claimDeliveries(h.clock.now(), 100, { owner: 'probe', leaseUntil: h.clock.now() + 1 });
    assert.strictEqual(due.length, 3, 'one per subscription');
    assert.ok(due.every(d => d.priority === 0), 'each subscription\'s head is its critical event');
    h.clock.advance(2);
    await h.worker.drain();
    for (const o of orders) assert.deepStrictEqual(o, ['critical', 'important', 'low']);
    for (const s of stubs) await s.close();
    for (const sub of await h.store.listSubscriptions()) await h.store.setSubscriptionEnabled(sub.id, false);
});

t('backpressure: one in flight per subscription, <= maxInflight (20) overall', async () => {
    let concurrent = 0;
    let peak = 0;
    const perSub = new Map();
    let perSubPeak = 0;
    // Barrier, not a sleep: completions are held until all 20 slots are in
    // flight, so the peak is deterministic. Through PgBouncer the claim loop
    // can take longer than a 15ms fetch to launch 20 deliveries (CI saw
    // peak 19); holding the first wave makes the launch order irrelevant.
    let releaseGate;
    const gate = new Promise((resolve) => { releaseGate = resolve; });
    const fetchImpl = async (url, init) => {
        const sub = init.headers['X-OpenVibe-Subscription-Id'];
        concurrent++; peak = Math.max(peak, concurrent);
        perSub.set(sub, (perSub.get(sub) || 0) + 1); perSubPeak = Math.max(perSubPeak, perSub.get(sub));
        if (concurrent >= 20) releaseGate();
        await gate;
        concurrent--; perSub.set(sub, perSub.get(sub) - 1);
        return new Response(null, { status: 204 });
    };
    const bp = await boot({ deliveryFetch: fetchImpl });
    let gateFailsafe;
    try {
        for (let i = 0; i < 25; i++) {
            const r = await request(bp.base, 'POST', '/api/v1/subscriptions', { token: serviceToken(`bp${i}`, ['events.subscription.manage']), body: { topic_pattern: 'live.bp.*', endpoint: 'http://127.0.0.1:9/hook' } });
            assert.strictEqual(r.status, 201);
        }
        for (let i = 0; i < 3; i++) await request(bp.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'live.bp.x' }) });
        gateFailsafe = setTimeout(releaseGate, 8000); // never hang the drain if the wave size changes
        await bp.worker.drain();

        // Both peaks include all 75 deliveries, not just the blocked first wave.
        assert.strictEqual(peak, 20, `peak in flight ${peak}`);
        assert.strictEqual(perSubPeak, 1, 'never two in flight for one subscription, across every batch');
        assert.strictEqual((await bp.store.deliveryCounts({ fresh: true })).delivered, 75);
    } finally {
        clearTimeout(gateFailsafe);
        releaseGate();
        await bp.stop();
    }
});

t('the real loop delivers without drain()', async () => {
    const stub = await subscriber();
    const loop = await boot({ worker: 'on', env: { EVENTS_WORKER_INTERVAL_MS: '50' } });
    await request(loop.base, 'POST', '/api/v1/subscriptions', { token: media, body: { topic_pattern: 'live.loop.*', endpoint: stub.url } });
    await request(loop.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'live.loop.go' }) });
    for (let i = 0; i < 50 && !stub.calls.length; i++) await sleep(20);
    assert.strictEqual(stub.calls.length, 1);
    const ready = await request(loop.base, 'GET', '/api/ready');
    assert.strictEqual(ready.status, 200);
    assert.strictEqual(ready.body.checks.delivery_worker.status, 'ok');
    await loop.stop();
    await stub.close();
});

t('secret rotation: both secrets sign during the overlap, only the new one after it', async () => {
    const stub = await subscriber();
    const sub = (await subscribe(media, { topic_pattern: 'live.rotate.*', endpoint: stub.url })).body;
    const r = await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/rotate-secret`, { token: media, body: { overlap_s: 3600 } });
    assert.strictEqual(r.status, 200);
    assert.ok(r.body.secret && r.body.secret !== sub.secret && r.body.previous_secret_valid_until);
    assert.ok(!('previous_secret' in r.body), 'the old secret is never echoed');
    const other = await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/rotate-secret`, { token: serviceToken('someone', ['events.subscription.manage']), body: {} });
    assert.strictEqual(other.status, 404, 'only the consumer rotates its own subscription');
    await publish(envelope('live', { event_type: 'live.rotate.one' }));
    await h.worker.drain();
    let call = stub.calls.pop();
    assert.ok(verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() }), 'the old secret still verifies');
    assert.ok(verifyDeliveryV2(call.rawBody, call.headers, r.body.secret, { now: h.clock.now() }), 'the new secret verifies');
    h.clock.advance(3601 * 1000);
    await publish(envelope('live', { event_type: 'live.rotate.two' }));
    await h.worker.drain();
    call = stub.calls.pop();
    assert.ok(!verifyDeliveryV2(call.rawBody, call.headers, sub.secret, { now: h.clock.now() }), 'after the overlap the old secret no longer verifies');
    assert.ok(verifyDeliveryV2(call.rawBody, call.headers, r.body.secret, { now: h.clock.now() }));
    await stub.close();
});

t('stop', async () => { await h.stop(); });

t.run();
