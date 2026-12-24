'use strict';
/**
 * A paused subscription's gap (migration 0017, store.setEnabled / resumeSubscription, POST …/enable { missed }): the
 * events published while it was paused are kept until the owner delivers or discards them, exactly, in either commit
 * order of a pause, a resume and a publish, and a failure changes nothing. One boot; the retention section runs last
 * (its prune moves every event of this boot to the replay tier).
 */
const assert = require('assert');
const crypto = require('crypto');
const { ids } = require('openvibe-contracts');
const { boot, request, serviceToken, appToken, envelope, subscriber, suite } = require('./helpers');

const t = suite('subscription-missed');
let h;
let stub;
const live = serviceToken('live', ['events.event.publish']);
const media = serviceToken('media', ['events.subscription.manage']);
const PG = process.env.EVENTS_TEST_STORE === 'pg';
const DAY = 24 * 60 * 60 * 1000;

async function subscribe(topic) {
    const r = await request(h.base, 'POST', '/api/v1/subscriptions', { token: media, body: { topic_pattern: topic, endpoint: stub.url } });
    assert.strictEqual(r.status, 201, r.text);
    return r.body;
}
async function publish(env) {
    const r = await request(h.base, 'POST', '/api/v1/events', { token: live, body: env });
    assert.ok(r.status === 201 || r.status === 200, r.text);
    return env;
}
const ev = (type) => envelope('live', { event_type: type });
const enable = async (sub, body) => await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/enable`, { token: media, body });
const disable = async (sub) => {
    const r = await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/disable`, { token: media });
    assert.strictEqual(r.status, 200, r.text);
};
const sentTo = (prefix) => stub.calls.map(c => c.body.event).filter(e => e.event_type.startsWith(prefix)).map(e => e.event_id);
const enabledNow = async (sub) => Boolean((await h.store.getSubscription(sub.id)).enabled);
/** A stored envelope with the publish defaults filled, for writes straight into the store (app events, revocations). */
const filled = (env) => ({ priority: 'important', visibility: 'public', trace_id: crypto.randomBytes(16).toString('hex'), ...env });

t('boot', async () => {
    h = await boot();
    stub = await subscriber();
});

t('a pause keeps its missed events: resume reports them, delivers them once or discards them only when told', async () => {
    const sub = await subscribe('live.pause.*');
    const [e1, e2, e3, e4, e5, e6] = ['a', 'b', 'c', 'd', 'e', 'f'].map(x => ev(`live.pause.${x}`));
    await publish(e1);
    await h.worker.drain();
    await disable(sub);
    await disable(sub);                                        // a second pause keeps the gap where the first one began
    await publish(e2);
    await publish(e3);
    await publish(ev('live.elsewhere.x'));
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.pause.'), [e1.event_id], 'nothing is sent while paused');

    assert.strictEqual((await enable(sub, { missed: 'resend' })).status, 422, 'an unknown choice is refused');
    assert.strictEqual(await enabledNow(sub), false, 'a refused resume changes nothing');
    const kept = await enable(sub);
    assert.strictEqual(kept.status, 200, kept.text);
    assert.strictEqual(kept.body.enabled, true);
    assert.deepStrictEqual(kept.body.missed, { action: 'kept', events: 2, complete: true, expired: 0, pruned: 0 }, 'a plain resume reports the gap and keeps it');
    await publish(e4);
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.pause.'), [e1.event_id, e4.event_id], 'a plain resume sends new events only');

    const queued = await enable(sub, { missed: 'deliver' });
    assert.deepStrictEqual(queued.body.missed, { action: 'queued', events: 2, complete: true, expired: 0, pruned: 0 });
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.pause.'), [e1.event_id, e4.event_id, e2.event_id, e3.event_id], 'the missed events, each id once');
    assert.strictEqual((await enable(sub, { missed: 'deliver' })).body.missed, null, 'the gap is closed: nothing is sent twice');
    await h.worker.drain();
    assert.strictEqual(sentTo('live.pause.').length, 4);

    await disable(sub);
    await publish(e5);
    await publish(e6);
    assert.deepStrictEqual((await enable(sub, { missed: 'discard' })).body.missed, { action: 'discarded', events: 2, complete: true, expired: 0, pruned: 0 });
    assert.strictEqual((await enable(sub, { missed: 'deliver' })).body.missed, null, 'a discard is final');
    await h.worker.drain();
    assert.strictEqual(sentTo('live.pause.').length, 4, 'discarded events are never sent');
    await disable(sub);
});

// Review point 1: the resume and its resolution were two transactions, so a pause committing between them was undone by
// the resolution (it cleared the gap while the subscription stayed paused): what was published next vanished.
t('a pause that commits between a resume and its resolution keeps its own gap (and the other order too)', async () => {
    const sub = await subscribe('live.order.*');
    const [e1, e2, e3, e4, e5] = ['a', 'b', 'c', 'd', 'e'].map(x => ev(`live.order.${x}`));
    await disable(sub);
    await publish(e1);
    // The first transaction the resume opens starts only after a pause and a publish committed (the old code's window:
    // after its enable, before its resolution).
    const tx = h.store.db.tx;
    let armed = true;
    h.store.db.tx = async (fn, opts) => {
        if (armed) {
            armed = false;
            await disable(sub);
            await publish(e2);
        }
        return await tx(fn, opts);
    };
    let first;
    try { first = await enable(sub, { missed: 'discard' }); } finally { h.store.db.tx = tx; }
    assert.strictEqual(first.status, 200, first.text);
    assert.strictEqual(armed, false, 'the pause ran inside the resume');
    assert.strictEqual(first.body.enabled, true, 'the resume committed last, so the subscription is on');
    assert.strictEqual(await enabledNow(sub), true, 'and stays on: the answer is the state');
    assert.deepStrictEqual(first.body.missed, { action: 'discarded', events: 2, complete: true, expired: 0, pruned: 0 }, 'both events, exactly');
    await publish(e3);
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.order.'), [e3.event_id], 'an event published after the resume answered is delivered, never lost');

    // The other commit order: the resolution first, the pause after it. That pause opens a gap of its own.
    await disable(sub);
    await publish(e4);
    await publish(e5);
    assert.deepStrictEqual((await enable(sub, { missed: 'deliver' })).body.missed, { action: 'queued', events: 2, complete: true, expired: 0, pruned: 0 });
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.order.'), [e3.event_id, e4.event_id, e5.event_id]);
    await disable(sub);
});

// Review point 1: a publish that read the subscriptions while it was paused and committed after a resume's resolution had
// no delivery and fell outside the closed gap. Under PostgreSQL the resume now waits for it; PGlite runs them in turn.
t('an event in flight across a resume is in the gap or delivered, in either commit order', async () => {
    const sub = await subscribe('live.flight.*');
    const [e1, e2] = ['a', 'b'].map(x => filled(ev(`live.flight.${x}`)));
    await disable(sub);
    let stored;
    const isStored = new Promise((r) => { stored = r; });
    let release;
    const gate = new Promise((r) => { release = r; });
    const held = h.store.db.tx(async () => {
        await h.store.insertBatch([e1], { publisher: 'live' });  // holds the sequence row until `gate`
        stored();
        await gate;
    });
    await isStored;
    const resume = enable(sub, { missed: 'deliver' });
    if (PG) {
        // Commit the publish only once the resume waits for it (the old code never did: it answered first).
        let settled = false;
        resume.then(() => { settled = true; }, () => { settled = true; });
        const waiting = h.store.db.prepare(`SELECT COUNT(*)::int AS n FROM pg_stat_activity WHERE datname = current_database()
            AND wait_event_type = 'Lock'`);
        for (let i = 0; i < 20000 && !settled; i++) if ((await waiting.get()).n > 0) break;
    }
    release();
    await held;
    const r = await resume;
    assert.strictEqual(r.status, 200, r.text);
    assert.deepStrictEqual(r.body.missed, { action: 'queued', events: 1, complete: true, expired: 0, pruned: 0 }, 'the in-flight event is in the gap');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.flight.'), [e1.event_id]);

    // The other order: a resume committed before the publish took the sequence row. The publish sees it enabled.
    await disable(sub);
    assert.deepStrictEqual((await enable(sub)).body.missed, { action: 'kept', events: 0, complete: true, expired: 0, pruned: 0 });
    await h.store.insertBatch([e2], { publisher: 'live' });
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.flight.'), [e1.event_id, e2.event_id], 'fanned out, not missed');
    assert.deepStrictEqual((await enable(sub, { missed: 'deliver' })).body.missed, { action: 'queued', events: 0, complete: true, expired: 0, pruned: 0 },
        'it is after the gap: nothing to queue');
    assert.strictEqual((await enable(sub, { missed: 'deliver' })).body.missed, null, 'and the empty gap is closed');
    await disable(sub);
});

// Review point 2: the resume committed on its own, then the recovery query failed: the subscription was left enabled, the
// gap half-resolved and the async handler's rejection never answered (Express 4).
t('a failing recovery query changes nothing and answers 500; the same call succeeds after', async () => {
    const sub = await subscribe('live.fail.*');
    const [e1, e2] = ['a', 'b'].map(x => ev(`live.fail.${x}`));
    await disable(sub);
    await publish(e1);
    await publish(e2);
    const prepare = h.store.db.prepare;
    let failed = 0;
    h.store.db.prepare = (text) => {
        if (/NOT EXISTS \(SELECT 1 FROM deliveries d/.test(text)) {
            failed++;
            throw new Error('recovery query failed (test)');
        }
        return prepare(text);
    };
    let r;
    try {
        r = await fetch(`${h.base}/api/v1/subscriptions/${sub.id}/enable`, {
            method: 'POST', headers: { Authorization: `Bearer ${media}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({ missed: 'deliver' }), signal: AbortSignal.timeout(20000),
        });
    } finally { h.store.db.prepare = prepare; }
    assert.strictEqual(failed, 1);
    assert.strictEqual(r.status, 500, 'answered, not hung');
    assert.strictEqual((await r.json()).code, 'events.internal');
    assert.strictEqual(await enabledNow(sub), false, 'still paused: the resume rolled back with it');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.fail.'), [], 'nothing half-queued');
    const again = await enable(sub, { missed: 'deliver' });
    assert.deepStrictEqual(again.body.missed, { action: 'queued', events: 2, complete: true, expired: 0, pruned: 0 }, 'retryable, the gap intact');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.fail.'), [e1.event_id, e2.event_id]);
    await disable(sub);
});

// The previous release beside this one (or after a rollback) resumes with a bare UPDATE and records no end, so the pause's
// interval stayed open on a subscription that was on. The next pause here inserted a second interval: at the same
// position (nothing published since) its primary key collided and every pause answered 500 until something was
// published; otherwise two intervals overlapped. The stale one now runs up to the pause, which reopens it.
t('a resume by the previous release leaves no second interval: the next pause succeeds and the gap is counted once', async () => {
    const search = serviceToken('search', ['events.subscription.manage']);   // a caller of its own: the toggle limit is per caller
    const own = async (topic) => {
        const r = await request(h.base, 'POST', '/api/v1/subscriptions', { token: search, body: { topic_pattern: topic, endpoint: stub.url } });
        assert.strictEqual(r.status, 201, r.text);
        return r.body;
    };
    const toggle = async (sub, action, body) => await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/${action}`, { token: search, body });
    const pause = async (sub) => assert.strictEqual((await toggle(sub, 'disable')).status, 200);
    const intervals = async (sub) => await h.store.db.prepare('SELECT after_seq, until_seq FROM subscription_gaps WHERE subscription_id = ?').all(sub.id);
    const oldResume = async (sub) => await h.store.db.prepare('UPDATE subscriptions SET enabled = 1, updated_at = ? WHERE id = ?').run(h.clock.now(), sub.id);

    const quiet = await own('live.prevquiet.*');
    await pause(quiet);
    await oldResume(quiet);
    const r = await toggle(quiet, 'disable');
    assert.strictEqual(r.status, 200, `a pause with nothing published since: ${r.text}`);
    assert.strictEqual((await intervals(quiet)).length, 1);
    const resumed = await toggle(quiet, 'enable', { missed: 'discard' });
    assert.strictEqual(resumed.status, 200, resumed.text);

    const sub = await own('live.prevbusy.*');
    await pause(sub);
    await oldResume(sub);
    const on = await publish(ev('live.prevbusy.on'));         // fanned out by the subscription that is on again
    await h.worker.drain();
    await pause(sub);
    const off = await publish(ev('live.prevbusy.off'));
    const rows = await intervals(sub);
    assert.strictEqual(rows.length, 1, `one interval, never two overlapping: ${JSON.stringify(rows)}`);
    assert.strictEqual(rows[0].until_seq, null, 'paused now');
    const kept = await toggle(sub, 'enable');
    assert.deepStrictEqual(kept.body.missed, { action: 'kept', events: 1, complete: true, expired: 0, pruned: 0 }, 'only the event published while paused');
    await toggle(sub, 'enable', { missed: 'deliver' });
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.prevbusy.'), [on.event_id, off.event_id], 'each once');
    await pause(sub);
});

// Review point 4: the LIMIT counted rows before the scope filter, so another tenant's events filled the window: a keep
// reported a capped, scope-blind count, and a deliver's continuation skipped and recounted.
t('capped scans count the subscription\'s own events: exact keep, exact deliver pages', async () => {
    const sub = await subscribe('*.scoped');                   // a first-party pattern: never an app project's event
    await disable(sub);
    const projectId = `prj_${ids.ulid()}`;
    const key = `p${projectId.slice(4).toLowerCase()}`;
    const app = (n) => filled({ ...envelope(`app-${ids.ulid().toLowerCase()}`.slice(0, 30), { event_type: `app.${key}.scoped` }), visibility: 'public', subject: { type: 'thing', id: `t${n}` } });
    for (let i = 0; i < 4; i++) await h.store.insertBatch([app(i)], { publisher: 'app', project: { projectId, env: 'production' } });
    const mine = ['a', 'b', 'c'].map(x => ev(`live.${x}.scoped`));
    for (const e of mine) await publish(e);
    const kept = await h.store.resumeSubscription(sub.id, 'keep', { max: 2 });
    assert.deepStrictEqual(kept.missed, { action: 'kept', events: 3, complete: true, expired: 0, pruned: 0 }, 'all three, never the app\'s four');
    assert.deepStrictEqual((await h.store.resumeSubscription(sub.id, 'deliver', { max: 2 })).missed,
        { action: 'queued', events: 2, complete: false, expired: 0, pruned: 0 }, 'a full page of its own events: call again');
    assert.deepStrictEqual((await h.store.resumeSubscription(sub.id, 'keep', { max: 2 })).missed,
        { action: 'kept', events: 1, complete: true, expired: 0, pruned: 0 }, 'the queued ones are not missed any more');
    assert.deepStrictEqual((await h.store.resumeSubscription(sub.id, 'deliver', { max: 2 })).missed,
        { action: 'queued', events: 1, complete: true, expired: 0, pruned: 0 });
    assert.strictEqual((await h.store.resumeSubscription(sub.id, 'deliver', { max: 2 })).missed, null);
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.').filter(id => mine.some(e => e.event_id === id)).sort(), mine.map(e => e.event_id).sort(), 'each once');
    assert.strictEqual(stub.calls.filter(c => c.body.event.event_type.startsWith('app.')).length, 0, 'never another scope');
    await disable(sub);
});

// Privacy: a gap must not outlive an app's revocation (the events published while it was revoked would reach it later).
t('an app\'s revocation closes its paused subscriptions\' gaps', async () => {
    const appId = ids.newId('app');
    const projectId = `prj_${ids.ulid()}`;
    const key = `p${projectId.slice(4).toLowerCase()}`;
    const sub = await h.store.createSubscription({ id: ids.newId('subscription'), consumer: `app:${appId}`, topicPattern: `app.${key}.*`,
        endpoint: stub.url, secret: `whsec_${'ef'.repeat(32)}`, projectId, env: 'production' });
    await h.store.setSubscriptionEnabled(sub.id, false);
    await h.store.insertBatch([filled({ ...envelope(`app-${appId.slice(4).toLowerCase()}`, { event_type: `app.${key}.x` }) })],
        { publisher: 'app', project: { projectId, env: 'production' } });
    await h.store.insertBatch([filled(envelope('network', { event_type: 'network.app.revoked', subject: { type: 'app', id: appId }, payload: {} }))], { publisher: 'network' });
    const out = await h.store.resumeSubscription(sub.id, 'deliver');
    assert.strictEqual(out.missed, null, 'nothing of the gap is left to deliver');
    await h.store.setSubscriptionEnabled(sub.id, false);
});

// Review point 3: only the hot tier was looked at, so a gap whose events retention had moved or deleted was reported
// complete and closed: the owner never learned they were lost. Last: the prune moves every event of this boot.
t('expired and pruned events of a gap are reported, keep the gap open, and only a discard closes it', async () => {
    const sub = await subscribe('live.old.*');
    await disable(sub);
    const moved = await publish(ev('live.old.moved'));
    await publish(ev('live.old.gone'));
    await publish(ev('live.other.moved'));                    // another topic: archived, so known not to match
    const now = h.clock.now() + 31 * DAY;
    const p = await h.store.prune({ now, retentionDays: 30, replayRetentionDays: 90, bulk: { types: ['live.old.gone'], days: 1 } });
    assert.ok(p.archived >= 2 && p.bulk === 1, JSON.stringify(p));
    assert.ok(await h.store.getEvent(moved.event_id), 'moved to the replay tier, not lost');
    h.clock.advance(31 * DAY);
    const fresh = await publish(ev('live.old.fresh'));
    const kept = await enable(sub);
    assert.deepStrictEqual(kept.body.missed, { action: 'kept', events: 1, complete: false, expired: 1, pruned: 1 }, 'never reported complete');
    const queued = await enable(sub, { missed: 'deliver' });
    assert.deepStrictEqual(queued.body.missed, { action: 'queued', events: 1, complete: false, expired: 1, pruned: 1 }, 'the hot one goes, the gap stays open');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.old.'), [fresh.event_id]);
    assert.deepStrictEqual((await enable(sub, { missed: 'deliver' })).body.missed, { action: 'queued', events: 0, complete: false, expired: 1, pruned: 1 }, 'retryable, still exact');
    assert.deepStrictEqual((await enable(sub, { missed: 'discard' })).body.missed, { action: 'discarded', events: 0, complete: true, expired: 1, pruned: 1 });
    assert.strictEqual((await enable(sub)).body.missed, null, 'the owner closed it');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.old.'), [fresh.event_id], 'nothing sent twice');
    await disable(sub);
});

// Review of 833f06f8, point 1: the gap was one range from the first pause to the last resume, so an event published while
// the subscription was on between two pauses (and delivered then) fell inside it; once retention moved it to the replay
// tier its delivery row went with it and it was counted expired, leaving the gap open for ever. The same happened to a
// missed event a deliver had already queued and sent: archived later, it came back as expired. Each pause is its own
// interval now, and a deliver records what it resolved. After the retention section: this boot's clock is a month on.
t('only the paused intervals are the gap: an event delivered between pauses, or sent by a deliver, never comes back as lost', async () => {
    const sub = await subscribe('live.twice.*');
    await disable(sub);
    assert.deepStrictEqual((await enable(sub)).body.missed, { action: 'kept', events: 0, complete: true, expired: 0, pruned: 0 }, 'an empty gap, kept');
    const between = await publish(ev('live.twice.between'));
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.twice.'), [between.event_id], 'delivered normally: the subscription was on');
    h.clock.advance(31 * DAY);
    await disable(sub);
    const [m1, m2] = [await publish(ev('live.twice.a')), await publish(ev('live.twice.b'))];
    const p = await h.store.prune({ now: h.clock.now(), retentionDays: 30, replayRetentionDays: 90 });
    assert.ok(p.archived >= 1, JSON.stringify(p));
    assert.ok(await h.store.getEvent(between.event_id), 'the delivered one is in the replay tier now');
    const queued = await enable(sub, { missed: 'deliver' });
    assert.deepStrictEqual(queued.body.missed, { action: 'queued', events: 2, complete: true, expired: 0, pruned: 0 },
        'the two genuinely missed, and nothing lost: the delivered one was never in a pause');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.twice.'), [between.event_id, m1.event_id, m2.event_id]);
    assert.strictEqual((await enable(sub, { missed: 'deliver' })).body.missed, null, 'closed');

    // A deliver page sends the first missed event; retention then moves it. The next page must not count it as expired.
    await disable(sub);
    const m3 = await publish(ev('live.twice.c'));
    h.clock.advance(31 * DAY);
    const m4 = await publish(ev('live.twice.d'));
    assert.deepStrictEqual((await h.store.resumeSubscription(sub.id, 'deliver', { max: 1 })).missed,
        { action: 'queued', events: 1, complete: false, expired: 0, pruned: 0 }, 'one page: call again');
    await h.worker.drain();
    await h.store.prune({ now: h.clock.now(), retentionDays: 30, replayRetentionDays: 90 });
    assert.ok(await h.store.getEvent(m3.event_id), 'the sent one is in the replay tier now');
    assert.deepStrictEqual((await h.store.resumeSubscription(sub.id, 'deliver', { max: 1 })).missed,
        { action: 'queued', events: 1, complete: true, expired: 0, pruned: 0 }, 'the sent one is resolved, not expired');
    await h.worker.drain();
    assert.deepStrictEqual(sentTo('live.twice.'), [between.event_id, m1.event_id, m2.event_id, m3.event_id, m4.event_id], 'each once');

    // A real loss stays reported, and is reported the same after the events a deliver sent next to it are moved too.
    await disable(sub);
    const lost = await publish(ev('live.twice.lost'));
    h.clock.advance(31 * DAY);
    const m5 = await publish(ev('live.twice.e'));
    await h.store.prune({ now: h.clock.now(), retentionDays: 30, replayRetentionDays: 90 });
    assert.ok(await h.store.getEvent(lost.event_id), 'moved before anyone resumed');
    assert.deepStrictEqual((await enable(sub, { missed: 'deliver' })).body.missed, { action: 'queued', events: 1, complete: false, expired: 1, pruned: 0 });
    await h.worker.drain();
    h.clock.advance(31 * DAY);
    await h.store.prune({ now: h.clock.now(), retentionDays: 30, replayRetentionDays: 90 });
    assert.ok(await h.store.getEvent(m5.event_id), 'the sent one is in the replay tier now');
    assert.deepStrictEqual((await enable(sub)).body.missed, { action: 'kept', events: 0, complete: false, expired: 1, pruned: 0 }, 'still the one loss');
    assert.deepStrictEqual((await enable(sub, { missed: 'discard' })).body.missed, { action: 'discarded', events: 0, complete: true, expired: 1, pruned: 0 });
    await disable(sub);
});

// Review of 833f06f8, point 2: the route checked the app's grant, then resumed in a transaction of its own, so a
// revocation committing in between was followed by an enable: a revoked app's subscription was on again. The ownership
// and the revocation are checked inside the resume's transaction now, after the sequence row it shares with a revocation.
t('a revocation that commits after the route\'s check refuses the resume and leaves the subscription paused', async () => {
    for (const [type, payload, status, code] of [
        ['network.app.revoked', {}, 401, 'token.revoked'],
        ['network.grant.changed', { capability: 'events.app.subscribe', to: 'revoked' }, 403, 'capability.denied'],
    ]) {
        const appId = ids.newId('app');
        const projectId = `prj_${ids.ulid()}`;
        const key = `p${projectId.slice(4).toLowerCase()}`;
        const sub = await h.store.createSubscription({ id: ids.newId('subscription'), consumer: `app:${appId}`, topicPattern: `app.${key}.*`,
            endpoint: stub.url, secret: `whsec_${'cd'.repeat(32)}`, projectId, env: 'production' });
        await h.store.setSubscriptionEnabled(sub.id, false);
        const token = appToken({ appId, projectId, env: 'production', cap: ['events.app.subscribe'] });
        const revocation = filled(envelope('network', { event_type: type, subject: { type: 'app', id: appId }, payload }));
        const tx = h.store.db.tx;
        let armed = true;
        h.store.db.tx = async (fn, opts) => {
            if (armed) {
                armed = false;
                await h.store.insertBatch([revocation], { publisher: 'network' });
            }
            return await tx(fn, opts);
        };
        let r;
        try {
            r = await request(h.base, 'POST', `/api/v1/subscriptions/${sub.id}/enable`, { token, body: { missed: 'deliver' } });
        } finally { h.store.db.tx = tx; }
        assert.strictEqual(armed, false, `${type}: the revocation committed between the check and the resume`);
        assert.strictEqual(r.status, status, `${type}: ${r.text}`);
        assert.strictEqual(r.body.code, code);
        assert.strictEqual(await enabledNow(sub), false, `${type}: still paused`);
    }
});

t('stop', async () => {
    await stub.close();
    await h.stop();
});

t.run();
