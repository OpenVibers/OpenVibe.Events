'use strict';
// Private bypass (roadmap WS-R task 5). With the seeded world of test/security-world.js (public,
// internal and per-user subject first-party events; app events of project PA in sandbox and in
// production and of project PB in sandbox, each with a distinct marker), every read path is tried by
// every caller and the markers it gets back are compared with what it may see:
//   - pull reads (GET /api/v1/events with every topic pattern, GET /api/v1/events/:id for every id):
//     first-party readers see first-party production events and app events only in production and only
//     through app.* patterns; an app sees its own project in its own environment plus public first-party
//     events, never another project, never the other environment, never internal or subject events;
//     people and anonymous callers pull nothing
//   - realtime (SSE, replayed from the start): anonymous and people see public events, a person also
//     their own subject events (ticket, cookie or Bearer), services everything first-party, nobody any
//     app event; an app token is never a service viewer, whatever capabilities it carries
//   - DLQ views and replay are the operator's; replay never widens a subscription's scope
//   - subscription listings, single reads and checkpoints are the caller's own
//   node test/security-private.test.js
const assert = require('assert');
const { suite, appToken, request, cursorAt } = require('./helpers');
const { buildWorld, endOfReplay, readReplay } = require('./security-world');

const t = suite('security-private');
let w;
const seenIn = (text) => Object.entries(w.markers).filter(([, m]) => text.includes(m)).map(([k]) => k).sort();

t('world', async () => { w = await buildWorld(); });

t('pull reads: each caller gets exactly its scope, by every topic pattern and every id', async () => {
    const { tok, ids, ev } = w;
    const FIRST_PARTY = ['appA2', 'internal', 'public', 'subjectX', 'subjectY'];
    const expected = {
        live: FIRST_PARTY, reader: FIRST_PARTY, ops: [], userX: [], anonymous: [],
        appA: ['appA', 'public'], appA2: ['appA2', 'public'], appB: ['appB', 'public'],
    };
    const topicsList = ['*', 'live.*', 'network.*', 'network.notification.*', 'app.*', `app.${ids.keyA}.*`, `app.${ids.keyB}.*`, `app.${ids.keyA}.*,app.${ids.keyB}.*`, '*.*.*', 'live.*,network.*,app.*'];
    const bad = [];
    for (const [who, want] of Object.entries(expected)) {
        const token = who === 'anonymous' ? undefined : tok[who] || tok.userX;
        let got = [];
        for (const topic of topicsList) {
            const r = await request(w.base, 'GET', `/api/v1/events?topic=${encodeURIComponent(topic)}&limit=1000`, { token });
            got = got.concat(seenIn(r.text));
        }
        for (const [name, id] of Object.entries(ev)) {
            const r = await request(w.base, 'GET', `/api/v1/events/${id}`, { token });
            const s = seenIn(r.text);
            if (s.length && !want.includes(name)) bad.push(`${who} reads ${name} by id (${r.status})`);
            if (!s.length && want.includes(name) && r.status !== 200) bad.push(`${who} cannot read its own ${name} by id (${r.status})`);
            got = got.concat(s);
        }
        const gotSet = [...new Set(got)].sort();
        if (JSON.stringify(gotSet) !== JSON.stringify([...want].sort())) bad.push(`${who}: sees ${gotSet.join(',') || 'nothing'}; may see ${want.join(',') || 'nothing'}`);
    }
    assert.deepStrictEqual(bad, [], bad.join('\n'));
});

t('realtime: visibility by viewer, replayed from the start, app events never streamed', async () => {
    const { tok, ids } = w;
    const topics = encodeURIComponent('live.*,network.notification.*,app.*');
    // The stream replayed from the start and read to the end of its replay (an event published after every
    // other), not to a time limit: what a late replay sends is read too, and a stream that never gets there fails.
    const end = await endOfReplay(w);
    const from = await cursorAt(w.h, 0);
    const open = async (headers = {}, extra = '') => readReplay(w.base, `/realtime/stream?topics=${topics}&last_event_id=${from}${extra}`, { headers, end });
    const cases = [
        ['anonymous', {}, '', ['public']],
        ['x by ticket', {}, `&ticket=${w.realtimeTicket({ subjectId: ids.x })}`, ['public', 'subjectX']],
        ['x by cookie', { cookie: `ov_token=${tok.userX}` }, '', ['public', 'subjectX']],
        ['y by Bearer', { authorization: `Bearer ${tok.userY}` }, '', ['public', 'subjectY']],
        ['service', { authorization: `Bearer ${tok.live}` }, '', ['internal', 'public', 'subjectX', 'subjectY']],
    ];
    const bad = [];
    for (const [who, headers, extra, want] of cases) {
        const r = await open(headers, extra);
        if (r.status !== 200) { bad.push(`${who}: ${r.status}`); continue; }
        if (!r.reached) { bad.push(`${who}: the replay was not read to its end (${r.error || 'the stream ended'})`); continue; }
        const got = seenIn(r.text);
        if (JSON.stringify(got) !== JSON.stringify(want)) bad.push(`${who}: sees ${got.join(',') || 'nothing'}; may see ${want.join(',')}`);
    }
    // App tokens are never service viewers: not with the app's own capabilities, not in production,
    // not even when a first-party read capability is in the token.
    for (const [who, token] of [
        ['sandbox app', tok.appA],
        ['production app', tok.appA2],
        ['production app carrying events.event.read', appToken({ appId: ids.A2, projectId: ids.PA, env: 'production', cap: ['events.event.read', 'events.app.read'] })],
        ['sandbox app carrying events.event.read', appToken({ appId: ids.A, projectId: ids.PA, env: 'sandbox', cap: ['events.event.read'] })],
    ]) {
        bad.push(...appStreamFaults(who, await open({ authorization: `Bearer ${token}` })));
    }
    assert.deepStrictEqual(bad, [], bad.join('\n'));
});

// An app token's attempt at the stream, judged: a refusal read whole, or a stream read to the end of its replay, with
// nothing beyond public events in what came. A body that broke part-way is a fault, and what it sent first is judged.
function appStreamFaults(who, r) {
    const bad = [];
    if (r.status === null) bad.push(`${who}: no answer (${r.error})`);
    else if (r.error && !r.stream) bad.push(`${who}: ${r.status}, the body was not read whole (${r.error})`);
    if (r.stream && !r.reached) bad.push(`${who}: the replay was not read to its end (${r.error || 'the stream ended'})`);
    const got = seenIn(r.text);
    if (got.some((k) => k !== 'public')) bad.push(`${who}: ${r.status}, sees ${got.join(',')}`);
    return bad;
}

t('a refusal whose body breaks after a marker is a fault: the bytes sent are kept and the break is not passed over', async () => {
    // A 403 that sends part of a body (carrying the internal marker) and then fails, as a dropped connection does.
    const broken = () => new Response(new ReadableStream({
        sent: false,
        pull(c) {
            if (!this.sent) { this.sent = true; c.enqueue(new TextEncoder().encode(`{"code":"capability.denied","leak":"${w.markers.internal}"`)); return; }
            c.error(new TypeError('terminated'));
        },
    }), { status: 403, headers: { 'content-type': 'application/problem+json' } });
    const real = globalThis.fetch;
    globalThis.fetch = async () => broken();
    let r;
    try { r = await readReplay(w.base, '/realtime/stream?topics=live.*', { end: 'never' }); } finally { globalThis.fetch = real; }
    assert.strictEqual(r.status, 403);
    assert.ok(r.text.includes(w.markers.internal), `the bytes sent before the break are kept (got ${JSON.stringify(r.text)})`);
    assert.ok(r.error, 'the break is reported');
    const faults = appStreamFaults('broken refusal', r);
    assert.ok(faults.some((f) => /not read whole/.test(f)), faults.join('\n'));
    assert.ok(faults.some((f) => /sees internal/.test(f)), faults.join('\n'));
    // A refusal read whole, with no marker, is no fault (positive control).
    globalThis.fetch = async () => new Response('{"code":"capability.denied"}', { status: 403, headers: { 'content-type': 'application/problem+json' } });
    try { r = await readReplay(w.base, '/realtime/stream?topics=live.*', { end: 'never' }); } finally { globalThis.fetch = real; }
    assert.deepStrictEqual(appStreamFaults('clean refusal', r), []);
});

t('DLQ views and replay are the operator\'s, and replay never widens a subscription', async () => {
    const { tok, subs, ev } = w;
    for (const who of ['live', 'reader', 'appA', 'appA2', 'appB', 'userX']) {
        const r = await request(w.base, 'GET', '/api/v1/deliveries?limit=1000', { token: tok[who] });
        assert.ok(r.status === 401 || r.status === 403, `${who} reads no deliveries (${r.status})`);
        const rp = await request(w.base, 'POST', '/api/v1/deliveries/replay', { token: tok[who], body: { subscription_id: subs.appB.id, from_seq: 0 } });
        assert.ok(rp.status === 401 || rp.status === 403, `${who} replays nothing (${rp.status})`);
    }
    assert.strictEqual((await request(w.base, 'GET', '/api/v1/deliveries?limit=1000')).status, 401);
    const ops = await request(w.base, 'GET', '/api/v1/deliveries?limit=1000', { token: tok.ops });
    assert.strictEqual(ops.status, 200, 'the operator reads them (positive control)');
    assert.deepStrictEqual(seenIn(ops.text), [], 'the DLQ view carries delivery state, not event payloads');
    // Replay every event into B's subscription, by id and from the start: only B's own go out.
    w.appSeen.length = 0;
    let r = await request(w.base, 'POST', '/api/v1/deliveries/replay', { token: tok.ops, body: { subscription_id: subs.appB.id, event_ids: Object.values(ev) } });
    assert.strictEqual(r.status, 200); assert.strictEqual(r.body.queued, 1, 'only B\'s own event is requeued');
    r = await request(w.base, 'POST', '/api/v1/deliveries/replay', { token: tok.ops, body: { subscription_id: subs.appA.id, from_seq: 0 } });
    assert.strictEqual(r.status, 200); assert.strictEqual(r.body.queued, 1, 'a sandbox subscription gets its own sandbox event only');
    r = await request(w.base, 'POST', '/api/v1/deliveries/replay', { token: tok.ops, body: { subscription_id: subs.live.id, event_ids: Object.values(ev) } });
    assert.strictEqual(r.body.queued, 2, 'a first-party subscription gets its own topic, never app or sandbox events');
    await w.h.worker.drain();
    const byPath = {};
    for (const s of w.appSeen) byPath[s.url] = (byPath[s.url] || []).concat(seenIn(s.rawBody));
    assert.deepStrictEqual(byPath, { '/a': ['appA'], '/b': ['appB'] });
});

t('subscriptions and checkpoints are the caller\'s own', async () => {
    const { tok, subs, ids } = w;
    const own = { live: [subs.live.id], media: [subs.media.id], appA: [subs.appA.id], appA2: [subs.appA2.id], appB: [subs.appB.id] };
    const bad = [];
    for (const [who, mine] of Object.entries(own)) {
        const r = await request(w.base, 'GET', '/api/v1/subscriptions', { token: tok[who] });
        const listed = (r.body && r.body.subscriptions || []).map((s) => s.id).sort();
        if (JSON.stringify(listed) !== JSON.stringify(mine)) bad.push(`${who} lists ${listed.join(',')}`);
        for (const id of Object.values(subs).map((s) => s.id)) {
            const one = await request(w.base, 'GET', `/api/v1/subscriptions/${id}`, { token: tok[who] });
            if ((one.status === 200) !== mine.includes(id)) bad.push(`${who} GET ${id} → ${one.status}`);
        }
    }
    for (const who of ['reader', 'ops', 'userX']) {
        const r = await request(w.base, 'GET', `/api/v1/subscriptions/${subs.live.id}`, { token: tok[who] });
        if (r.status < 400) bad.push(`${who} reads live's subscription (${r.status})`);
    }
    // Checkpoints are keyed by the calling principal.
    let r = await request(w.base, 'PUT', '/api/v1/checkpoints', { token: tok.live, body: { topic: 'live.*', cursor: await cursorAt(w.h, 5) } });
    assert.strictEqual(r.status, 200);
    r = await request(w.base, 'PUT', '/api/v1/checkpoints', { token: tok.appA, body: { topic: `app.${ids.keyA}.*`, cursor: await cursorAt(w.h, 3) } });
    assert.strictEqual(r.status, 200);
    for (const [who, topic] of [['media', 'live.*'], ['reader', 'live.*'], ['appA2', `app.${ids.keyA}.*`]]) {
        r = await request(w.base, 'GET', `/api/v1/checkpoints?topic=${encodeURIComponent(topic)}`, { token: tok[who] });
        if (r.status === 200 && r.body.cursor !== null) bad.push(`${who} reads another consumer's checkpoint (${r.body.cursor})`);
    }
    r = await request(w.base, 'GET', `/api/v1/checkpoints?topic=${encodeURIComponent(`app.${ids.keyA}.*`)}`, { token: tok.appB });
    assert.strictEqual(r.status, 403, 'another project\'s pattern is refused');
    r = await request(w.base, 'GET', '/api/v1/checkpoints?topic=live.*', { token: tok.live });
    assert.strictEqual(r.body.cursor, await cursorAt(w.h, 5), 'positive control');
    assert.deepStrictEqual(bad, [], bad.join('\n'));
});

t('stop', async () => { await w.stop(); });

t.run();
