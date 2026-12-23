'use strict';
const assert = require('assert');
const { ids, validate } = require('openvibe-contracts');
const cursor = require('../server/cursor');
const { boot, request, serviceToken, appToken, envelope, suite } = require('./helpers');

const t = suite('publish');
let h;
const live = serviceToken('live', ['events.event.publish']);

t('boot', async () => { h = await boot(); });

t('the network agent namespace: any first-party service may publish agent.step.*', async () => {
		const codes = serviceToken('codes', ['events.event.publish']);
		const r = await request(h.base, 'POST', '/api/v1/events', {
			token: codes,
			body: envelope('codes', { event_type: 'agent.step.started', subject: { type: 'user', id: 'usr_01JAB2C3D4E5F6G7H8J9K0MNPS' }, payload: { step_id: 'tsk_01JAB2C3D4E5F6G7H8J9K0MNPS' } }),
		});
		assert.strictEqual(r.status, 201, r.text);
		// A developer app never publishes into a network-wide namespace.
		const appId = ids.newId('app');
		const appUlid = appId.split('_')[1].toLowerCase();
		const app = await request(h.base, 'POST', '/api/v1/events', {
			token: appToken({ appId, cap: ['events.app.publish'] }),
			body: envelope('app', { source: `app-${appUlid}`, actor: { type: 'app', id: appId }, event_type: 'agent.step.started' }),
		});
		assert.strictEqual(app.status, 403, JSON.stringify(app.body));
		assert.strictEqual(app.body.code, 'events.type_not_allowed', JSON.stringify(app.body));
	});



t('media-hub authorization accepts its declared ai.activity type and refuses another ai.* type', async () => {
    const mediaHub = serviceToken('media-hub', ['events.event.publish']);
    const activity = { kind: 'ai_run', site: 'media', at: '2026-12-20T10:00:00.000Z', counts: { actions: 1 }, actor: null };
    const ok = await request(h.base, 'POST', '/api/v1/events', {
        token: mediaHub,
        body: envelope('media-hub', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'media-hub' }, payload: activity }),
    });
    assert.strictEqual(ok.status, 201, ok.text);
    // The grant does not relax the ai.activity rules: a person subject or another site is still refused.
    const person = await request(h.base, 'POST', '/api/v1/events', {
        token: mediaHub,
        body: envelope('media-hub', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'user', id: 'usr_01JAB2C3D4E5F6G7H8J9K0MNPS' }, payload: activity }),
    });
    assert.strictEqual(person.status, 403, person.text);
    assert.strictEqual(person.body.code, 'events.activity_metadata');
    const site = await request(h.base, 'POST', '/api/v1/events', {
        token: mediaHub,
        body: envelope('media-hub', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'media-hub' }, payload: { ...activity, site: 'ai' } }),
    });
    assert.strictEqual(site.status, 403, site.text);
    assert.strictEqual(site.body.code, 'events.activity_site');
    const denied = await request(h.base, 'POST', '/api/v1/events', {
        token: mediaHub,
        body: envelope('media-hub', { event_type: 'ai.other' }),
    });
    assert.strictEqual(denied.status, 403, denied.text);
    assert.strictEqual(denied.body.code, 'events.type_not_allowed');
});

t('no token -> 401, wrong audience -> 401, missing capability -> 403', async () => {
    let r = await request(h.base, 'POST', '/api/v1/events', { body: envelope() });
    assert.strictEqual(r.status, 401);
    assert.strictEqual(r.body.code, 'token.missing');
    assert.match(r.headers.get('content-type'), /problem\+json/);
    r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('live', ['events.event.publish'], { aud: 'openvibe.media' }), body: envelope() });
    assert.strictEqual(r.status, 401);
    assert.strictEqual(r.body.code, 'token.wrong_audience');
    r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('live', ['events.event.read']), body: envelope() });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'capability.denied');
});

t('a family grant (events.*) covers events.event.publish', async () => {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('live', ['events.*']), body: envelope() });
    assert.strictEqual(r.status, 201);
});

t('valid envelope -> 201 with a cursor; defaults filled', async () => {
    const env = envelope('live');
    delete env.priority; delete env.visibility;
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env, headers: { traceparent: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01' } });
    assert.strictEqual(r.status, 201, r.text);
    assert.strictEqual(r.body.event_id, env.event_id);
    assert.ok(typeof r.body.cursor === 'string');
    assert.ok(!Object.hasOwn(r.body, 'seq'));
    assert.strictEqual(r.body.duplicate, false);
    assert.ok(validate('events.publish-result@1', r.body).valid, JSON.stringify(validate('events.publish-result@1', r.body).errors));
    const row = await h.store.getEvent(env.event_id);
    assert.deepStrictEqual(cursor.decode(r.body.cursor), { seq: row.seq, epoch: await h.store.epoch() });
    assert.strictEqual(row.priority, 'important');
    assert.strictEqual(row.visibility, 'internal');
    assert.strictEqual(row.trace_id, '0af7651916cd43dd8448eb211c80319c', 'trace taken from traceparent');
    assert.strictEqual(row.publisher, 'svc:live');
});

t('bad envelope -> 422 events.invalid_envelope with errors', async () => {
    for (const bad of [
        { ...envelope(), event_id: 'nope' },
        { ...envelope(), event_type: 'live' },                    // needs 2+ segments (contracts 0.280.0; it was 3+)
        { ...envelope(), actor: { type: 'user', id: 57 } },
        { ...envelope(), extra: true },
        (() => { const e = envelope(); delete e.subject; return e; })(),
        { ...envelope(), visibility: 'everyone' },
    ]) {
        const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: bad });
        assert.strictEqual(r.status, 422, JSON.stringify(bad));
        assert.strictEqual(r.body.code, 'events.invalid_envelope');
    }
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, raw: '{not json', headers: { 'Content-Type': 'application/json' } });
    assert.strictEqual(r.status, 400);
    assert.strictEqual(r.body.code, 'events.bad_json');
});

t('source must be the calling service', async () => {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('media') });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.source_mismatch');
});

t('event_type must use a prefix the source owns', async () => {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'media.vod.ready' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.type_not_allowed');
});

t('any first-party service may publish the network-wide provider.* namespace', async () => {
    const media = serviceToken('media', ['events.event.publish']);
    // Media observes a provider's capacity/health and reports it under the network prefix.
    for (const event_type of ['provider.health.degraded', 'provider.capacity.warning']) {
        const r = await request(h.base, 'POST', '/api/v1/events', { token: media, body: envelope('media', { event_type }) });
        assert.strictEqual(r.status, 201, r.text);
    }
    // The review's rename to Media's own namespace also passes, unchanged.
    const r = await request(h.base, 'POST', '/api/v1/events', { token: media, body: envelope('media', { event_type: 'media.provider.health_degraded' }) });
    assert.strictEqual(r.status, 201, r.text);
    // Network-wide means shared: another service may report the same provider stream ...
    const r2 = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'provider.capacity.warning' }) });
    assert.strictEqual(r2.status, 201, r2.text);
    // ... but a shared prefix never hands a source another source's namespace.
    const r3 = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'media.vod.ready' }) });
    assert.strictEqual(r3.status, 403);
    assert.strictEqual(r3.body.code, 'events.type_not_allowed');
});

t('a declared foreign type is granted exactly, never as a prefix', async () => {
    const media = serviceToken('media', ['events.event.publish']);
    // Media's manifest declares views.milestone: that exact type passes...
    let r = await request(h.base, 'POST', '/api/v1/events', { token: media, body: envelope('media', { event_type: 'views.milestone' }) });
    assert.strictEqual(r.status, 201, r.text);
    // ...but nothing under it, and nothing else in views.*: the grant is the type, not the namespace.
    for (const event_type of ['views.milestone.sibling', 'views.other']) {
        r = await request(h.base, 'POST', '/api/v1/events', { token: media, body: envelope('media', { event_type }) });
        assert.strictEqual(r.status, 403, event_type);
        assert.strictEqual(r.body.code, 'events.type_not_allowed', event_type);
    }
});

t('ai.activity: internal only, pinned schema, site bound to the authenticated producer', async () => {
    const ai = serviceToken('ai', ['events.event.publish']);
    const payload = { kind: 'ai_run', site: 'ai', at: '2026-12-20T10:00:00.000Z', counts: { actions: 1 }, actor: null };
    const pub = (over, tok = ai) => request(h.base, 'POST', '/api/v1/events', {
        token: tok,
        body: envelope('ai', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'ai' }, payload, ...over }),
    });
    let r = await pub({});
    assert.strictEqual(r.status, 201, r.text);
    r = await pub({ visibility: 'public' });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.activity_visibility');
    r = await pub({ payload: { kind: 'nope', site: 'ai' } });
    assert.strictEqual(r.status, 422);
    assert.strictEqual(r.body.code, 'events.invalid_activity');
    r = await pub({ payload: { ...payload, site: 'blog' } });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.activity_site', 'ai may only claim its own site');
    r = await pub({ version: 2 });
    assert.strictEqual(r.status, 422);
    assert.strictEqual(r.body.code, 'events.invalid_activity', 'only envelope version 1 is validated/stored for activity');
    r = await pub({ subject: { type: 'run', id: 'run_secret' } });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.activity_metadata', 'a run-id subject never rides the rollup feed');
    r = await pub({ actor: { type: 'user', id: 'usr_01JAB2C3D4E5F6G7H8J9K0MNPS' } });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.activity_metadata', 'a person actor never rides the rollup feed');
    r = await pub({ payload: { ...payload, actor: { type: 'user', id: 'usr_01JAB2C3D4E5F6G7H8J9K0MNPS' } } });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.activity_identity', 'activity stays anonymous until erasure covers payload identities');
    // A producer with no declaration in the pinned contracts has no exact grant yet: refused by type.
    const blog = serviceToken('blog', ['events.event.publish']);
    r = await request(h.base, 'POST', '/api/v1/events', {
        token: blog,
        body: envelope('blog', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'blog' }, payload: { ...payload, site: 'blog' } }),
    });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.type_not_allowed', 'undeclared foreign types stay refused until the contracts pin lands');
});

t('ai.activity trace is independent of its batch siblings and the request trace', async () => {
    const ai = serviceToken('ai', ['events.event.publish']);
    const payload = { kind: 'ai_run', site: 'ai', at: '2026-12-20T10:00:00.000Z', counts: { actions: 1 }, actor: null };
    const activity = envelope('ai', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'ai' }, payload, trace_id: 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' });
    const sibling = envelope('ai', { event_type: 'ai.stream.started' });
    const r = await request(h.base, 'POST', '/api/v1/events', {
        token: ai,
        headers: { traceparent: '00-cccccccccccccccccccccccccccccccc-dddddddddddddddddd-01' },
        body: { events: [sibling, activity] },
    });
    assert.strictEqual(r.status, 201, r.text);
    const [sibRes, actRes] = r.body.results;
    const sib = await h.store.getEvent(sibRes.event_id);
    const act = await h.store.getEvent(actRes.event_id);
    assert.match(act.trace_id, /^[0-9a-f]{32}$/);
    assert.notStrictEqual(act.trace_id, 'cccccccccccccccccccccccccccccccc', 'not the request/batch trace');
    assert.notStrictEqual(act.trace_id, 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', 'not even the producer preset: Events mints its own');
    assert.match(sib.trace_id, /^[0-9a-f]{32}$/, 'the sibling carries its own stored trace');
    assert.notStrictEqual(act.trace_id, sib.trace_id, 'not the sibling event trace');
});

t('a bot service principal publishes bot.* only', async () => {
    const bot = serviceToken('bot', ['events.event.publish']);
    let r = await request(h.base, 'POST', '/api/v1/events', { token: bot, body: envelope('bot', { event_type: 'bot.robot.online' }) });
    assert.strictEqual(r.status, 201, r.text);
    r = await request(h.base, 'POST', '/api/v1/events', { token: bot, body: envelope('bot', { event_type: 'live.stream.started' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.type_not_allowed');
});

t('a hyphenated service publishes in its namespace without the hyphen: media-hub → mediahub.* only', async () => {
    const hub = serviceToken('media-hub', ['events.event.publish']);
    let r = await request(h.base, 'POST', '/api/v1/events', { token: hub, body: envelope('media-hub', { event_type: 'mediahub.video.published' }) });
    assert.strictEqual(r.status, 201, r.text);
    r = await request(h.base, 'POST', '/api/v1/events', { token: hub, body: envelope('media-hub', { event_type: 'media.object.deleted' }) });
    assert.deepStrictEqual([r.status, r.body.code], [403, 'events.type_not_allowed'], 'not Media\'s namespace');
    r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('media', ['events.event.publish']), body: envelope('media', { event_type: 'mediahub.video.published' }) });
    assert.deepStrictEqual([r.status, r.body.code], [403, 'events.type_not_allowed'], 'and Media cannot claim MediaHub\'s');
});

t('a watch service principal publishes watch.* only', async () => {
    const watch = serviceToken('watch', ['events.event.publish']);
    // Real ids from openvibe-contracts (Watch, v0.102.0+): watch.watch.triggered, not watch.triggered.
    let r = await request(h.base, 'POST', '/api/v1/events', { token: watch, body: envelope('watch', { event_type: 'watch.watch.triggered' }) });
    assert.strictEqual(r.status, 201, r.text);
    r = await request(h.base, 'POST', '/api/v1/events', { token: watch, body: envelope('watch', { event_type: 'live.stream.started' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.type_not_allowed');
    // A source not in the list cannot claim the watch namespace.
    r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('stranger', ['events.event.publish']), body: envelope('stranger', { event_type: 'watch.watch.triggered' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.unknown_source');
});

t('a space service principal publishes space.* only', async () => {
    const space = serviceToken('space', ['events.event.publish']);
    // Real ids from openvibe-contracts (Space, v0.110.0+): space.thread.created, space.post.created, space.moderation.action.
    for (const event_type of ['space.thread.created', 'space.post.created', 'space.moderation.action']) {
        const r = await request(h.base, 'POST', '/api/v1/events', { token: space, body: envelope('space', { event_type }) });
        assert.strictEqual(r.status, 201, r.text);
    }
    let r = await request(h.base, 'POST', '/api/v1/events', { token: space, body: envelope('space', { event_type: 'live.stream.started' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.type_not_allowed');
    // A source not in the list cannot claim the space namespace.
    r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('stranger', ['events.event.publish']), body: envelope('stranger', { event_type: 'space.thread.created' }) });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.unknown_source');
});

t('unknown source (not in the manifest map) -> 403', async () => {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: serviceToken('stranger', ['events.event.publish']), body: envelope('stranger') });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.code, 'events.unknown_source');
});

t('app principals cannot publish as a service', async () => {
    // A first-party capability in an app token is never honoured (apps publish with events.app.publish).
    let r = await request(h.base, 'POST', '/api/v1/events', {
        token: appToken({ cap: ['events.event.publish'], env: 'production' }), body: envelope('live'),
    });
    assert.strictEqual(r.status, 403);
    // An app token without a project is not a usable app token at all.
    r = await request(h.base, 'POST', '/api/v1/events', {
        token: serviceToken('x', ['events.event.publish'], { sub: `app:${ids.newId('app')}` }), body: envelope('live'),
    });
    assert.strictEqual(r.status, 401);
    assert.strictEqual(r.body.code, 'token.invalid_claims');
});

t('idempotent repeat: same event_id -> 200, same cursor, stored once', async () => {
    const env = envelope();
    const a = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    const b = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    assert.strictEqual(a.status, 201);
    assert.strictEqual(b.status, 200);
    assert.strictEqual(b.body.duplicate, true);
    assert.strictEqual(b.body.cursor, a.body.cursor);
    assert.strictEqual((await h.db.prepare('SELECT COUNT(*) AS n FROM events WHERE id = ?').get(env.event_id)).n, 1);
    const c = await request(h.base, 'POST', '/api/v1/events', { token: live, body: { ...env, event_type: 'live.stream.ended' } });
    assert.strictEqual(c.status, 409);
    assert.strictEqual(c.body.code, 'events.id_conflict');
});

t('batch: atomic, <= 100, results per event', async () => {
    const events = [envelope(), envelope(), envelope()];
    let r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: { events } });
    assert.strictEqual(r.status, 201);
    assert.strictEqual(r.body.results.length, 3);
    assert.ok(r.body.results.every(item => typeof item.cursor === 'string' && !Object.hasOwn(item, 'seq')));
    assert.deepStrictEqual(r.body.results.map(item => item.event_id), events.map(event => event.event_id));
    const positions = r.body.results.map(item => cursor.decode(item.cursor).seq);
    assert.ok(positions[0] < positions[1] && positions[1] < positions[2]);

    const before = await h.store.lastSeq();
    r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: { events: [envelope(), envelope('media')] } });
    assert.strictEqual(r.status, 403);
    assert.strictEqual(r.body.index, 1);
    assert.strictEqual(await h.store.lastSeq(), before, 'nothing of a rejected batch is stored');

    r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: { events: Array.from({ length: 101 }, () => envelope()) } });
    assert.strictEqual(r.status, 413);
    assert.strictEqual(r.body.code, 'events.batch_too_large');
});

t('payload size limit', async () => {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { payload: { big: 'x'.repeat(70 * 1024) } }) });
    assert.strictEqual(r.status, 413);
    assert.strictEqual(r.body.code, 'events.payload_too_large');
});

t('loop guard: a trace bouncing between services is refused at 8 hops', async () => {
    const trace = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa';
    const media = serviceToken('media', ['events.event.publish']);
    let last;
    for (let i = 0; i < 9; i++) {
        const src = i % 2 ? 'media' : 'live';
        last = await request(h.base, 'POST', '/api/v1/events', {
            token: src === 'live' ? live : media,
            body: envelope(src, { event_type: `${src}.ping.pong`, trace_id: trace }),
        });
        if (i < 8) assert.strictEqual(last.status, 201, `hop ${i + 1}: ${last.text}`);
    }
    assert.strictEqual(last.status, 409);
    assert.strictEqual(last.body.code, 'events.loop_detected');
    assert.strictEqual(last.body.max_hops, 8);
});

t('loop guard: one service re-triggering itself on the same subject', async () => {
    const trace = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb';
    let last;
    for (let i = 0; i < 9; i++) {
        last = await request(h.base, 'POST', '/api/v1/events', { token: live, body: envelope('live', { event_type: 'live.chat.echoed', trace_id: trace }) });
    }
    assert.strictEqual(last.status, 409);
    assert.strictEqual(last.body.code, 'events.loop_detected');
    // …but a batch of siblings in one request is not a loop.
    const siblings = Array.from({ length: 20 }, () => envelope('live', { event_type: 'live.chat.imported', trace_id: 'cccccccccccccccccccccccccccccccc' }));
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: { events: siblings } });
    assert.strictEqual(r.status, 201, r.text);
});

t('publish receipts outlive retention: a pruned id is still a duplicate', async () => {
    const env = envelope();
    await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    await h.store.prune({ retentionDays: 30, receiptRetentionDays: 90, now: Date.now() + 31 * 86400000 });
    assert.strictEqual(await h.store.getEvent(env.event_id), null);
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    assert.strictEqual(r.status, 200);
    assert.strictEqual(r.body.duplicate, true);
    assert.strictEqual(r.body.pruned, true);
    assert.ok(!Object.hasOwn(r.body, 'cursor') && !Object.hasOwn(r.body, 'seq'));
});

t('stop', async () => { await h.stop(); });

t.run();
