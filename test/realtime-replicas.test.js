'use strict';
// Two Events replicas on one database with the store tail on (REALTIME_STORE_TAIL_MS): a browser on either replica
// gets every committed event it may see, once, in seq order, whichever replica stored it and whenever (or whether) a
// carrier's signal arrives; a failed read loses nothing; a stream resumes on the other replica without a repeat or a
// gap. Off by default, a process fans out only what is handed to it, and a late remote row is dropped.
const assert = require('assert');
const { ids } = require('openvibe-contracts');
const cursor = require('../server/cursor');
const { load } = require('../server/config');
const { testDb } = require('./db');
const { boot, request, serviceToken, userToken, envelope, sse, sleep, suite, manualClock } = require('./helpers');

const t = suite('realtime-replicas');
const live = serviceToken('live', ['events.event.publish']);
const reader = serviceToken('media', ['events.event.read']);
const U1 = ids.newId('user');
const TOPICS = 'topics=live.rep.*';
let shared;
let a;
let b;
let slow;   // tail on, but its poll never fires during the test: only signals (kicks) move it
const open = [];

async function stream(inst, headers = {}, q = TOPICS) {
    const c = await sse(inst.base, `/realtime/stream?${q}`, { headers });
    open.push(c);
    await c.waitFor((x) => x.comments.some((m) => m.startsWith('connected')));
    return c;
}
async function publish(inst, over = {}) {
    const env = envelope('live', { event_type: 'live.rep.x', visibility: 'public', ...over });
    const r = await request(inst.base, 'POST', '/api/v1/events', { token: live, body: env });
    assert.strictEqual(r.status, 201, r.text);
    return { id: env.event_id, seq: cursor.decode(r.body.cursor).seq };
}
const idsOf = (c) => c.events().map((e) => e.event.event_id);
const has = (id) => (c) => idsOf(c).includes(id);
function assertOrderedOnce(c, label) {
    const seqs = c.events().map((e) => e.seq);
    for (let i = 1; i < seqs.length; i++) assert.ok(seqs[i] > seqs[i - 1], `${label}: seq order ${seqs}`);
    assert.strictEqual(new Set(idsOf(c)).size, idsOf(c).length, `${label}: an event twice`);
}

t('boot two replicas on one database', async () => {
    shared = await testDb();
    const clock = manualClock();
    a = await boot({ db: shared.db, clock, env: { REALTIME_STORE_TAIL_MS: '40' } });
    b = await boot({ db: shared.db, clock, env: { REALTIME_STORE_TAIL_MS: '40' } });
    slow = await boot({ db: shared.db, clock, env: { REALTIME_STORE_TAIL_MS: '600000' } });
});

t('the switch is off by default', () => {
    assert.strictEqual(load({ NODE_ENV: 'test' }).realtime.storeTailMs, 0);
});

t('events stored on either replica reach a stream on the other, once, in order, only to who may see them', async () => {
    const anon = await stream(b);
    const u1 = await stream(b, { Authorization: `Bearer ${userToken({ subjectId: U1 })}` });
    const u2 = await stream(b, { Authorization: `Bearer ${userToken({ subjectId: ids.newId('user') })}` });
    const svc = await stream(b, { Authorization: `Bearer ${reader}` });
    const p1 = await publish(a);
    const p2 = await publish(b);
    const s = await publish(a, { visibility: 'subject', subject: { type: 'user', id: U1 } });
    const i = await publish(a, { visibility: 'internal' });
    const p3 = await publish(b);
    await svc.waitFor(has(p3.id));
    await u1.waitFor(has(p3.id));
    await anon.waitFor(has(p3.id));
    await u2.waitFor(has(p3.id));
    await sleep(150);   // a second pass or a late poll would show here as a repeat
    assert.deepStrictEqual(idsOf(svc), [p1.id, p2.id, s.id, i.id, p3.id]);
    assert.deepStrictEqual(idsOf(u1), [p1.id, p2.id, s.id, p3.id]);
    assert.deepStrictEqual(idsOf(u2), [p1.id, p2.id, p3.id], 'another person never sees the subject event');
    assert.deepStrictEqual(idsOf(anon), [p1.id, p2.id, p3.id], 'internal never reaches a browser');
    for (const [c, n] of [[svc, 'svc'], [u1, 'u1'], [u2, 'u2'], [anon, 'anon']]) assertOrderedOnce(c, n);
});

t('a remote row whose signal comes after a later local row is sent in its place, and its late signal is not a repeat', async () => {
    const c = await stream(slow);
    const x = await publish(a);           // stored on `a`; no carrier tells `slow`
    const y = await publish(slow);        // the local publish wakes the tail: x, then y
    await c.waitFor(has(y.id));
    const row = await slow.store.getEvent(x.id);
    slow.realtime.publish([row]);         // x's signal arrives late (a carrier, after y)
    slow.realtime.publish([row]);         // and twice
    await slow.realtime.kick();
    await sleep(50);
    assert.deepStrictEqual(idsOf(c), [x.id, y.id], 'x is not lost behind y, nor sent again');
    assertOrderedOnce(c, 'slow');
});

t('a failed store read moves nothing: the next signal sends what it missed', async () => {
    const c = await stream(slow);
    const realScan = slow.store.scan;
    let failed = 0;
    slow.store.scan = async () => { failed++; throw new Error('connection terminated'); };
    let z;
    try {
        z = await publish(slow);
        await slow.realtime.kick();
        assert.ok(failed >= 1, 'the tail read the store');
        assert.deepStrictEqual(idsOf(c), [], 'nothing sent while the store failed');
    } finally {
        slow.store.scan = realScan;
    }
    const w = await publish(a);
    await slow.realtime.kick();
    await c.waitFor(has(z.id));
    await slow.realtime.kick();
    await c.waitFor(has(w.id));
    assert.deepStrictEqual(idsOf(c), [z.id, w.id]);
});

t('a stream resumes on the other replica with no repeat and no gap', async () => {
    const onB = await stream(b);
    const first = await publish(a);
    await onB.waitFor(has(first.id));
    const last = onB.messages.filter((m) => m.id).pop().id;
    onB.close();
    const missed1 = await publish(b);
    const missed2 = await publish(a);
    const onA = await stream(a, { 'Last-Event-ID': last });
    await onA.waitFor(has(missed2.id));
    const after = await publish(b);
    await onA.waitFor(has(after.id));
    await sleep(100);
    assert.deepStrictEqual(onA.gaps(), []);
    assert.deepStrictEqual(idsOf(onA), [missed1.id, missed2.id, after.id]);
});

// An event committed after the resume read the head but before its replay scan is in the replay; the live fan-out (the
// store tail on, or a publish on one process with the switch off) must not send it a second time.
async function resumeRace(inst, other) {
    const first = await publish(inst);
    const realOldest = inst.store.oldestSeq;   // read between the head and the replay scan
    let x;
    let raced;
    const done = new Promise((r) => { raced = r; });
    inst.store.oldestSeq = async () => {
        inst.store.oldestSeq = realOldest;
        x = await publish(other);
        raced();
        return realOldest();
    };
    const c = await stream(inst, { 'Last-Event-ID': cursor.encode(first.seq, await inst.store.epoch()) });
    await done;
    await c.waitFor(has(x.id));
    await inst.realtime.kick();
    const y = await publish(inst);
    await c.waitFor(has(y.id));
    return { c, x, y };
}

t('an event committed during a resume\'s catch-up is sent once (store tail on, stored on the other replica)', async () => {
    const { c, x, y } = await resumeRace(slow, a);
    assert.deepStrictEqual(idsOf(c), [x.id, y.id]);
});

t('an event committed during a resume\'s catch-up is sent once (switch off, one process)', async () => {
    const one = await boot();
    try {
        const { c, x, y } = await resumeRace(one, one);
        assert.deepStrictEqual(idsOf(c), [x.id, y.id]);
        c.close();
    } finally {
        await one.stop();
    }
});

t('stop', async () => {
    for (const c of open) c.close();
    await a.stop(); await b.stop(); await slow.stop();
    await shared.close();
});

t.run();
