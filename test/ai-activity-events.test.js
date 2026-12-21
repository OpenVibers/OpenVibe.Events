'use strict';
// The shared AI activity feed (plan-ai-activity-1217): a first-party event that is never public. The publisher is where
// the rules are held: the grant a producer declared is the exact type (ai.activity, never ai.activity.something), the
// payload must fit ai.activity@1 (the kind and the site from the vocabulary, the minute the work ended, the counts, and
// the consenting user subject or null - no prompts, no outputs, no free text, nobody named without the switch), and the
// event itself stays internal, so no reader and no shared cache ever sees the raw event.
const assert = require('node:assert/strict');
const { ids } = require('openvibe-contracts');
const { boot, request, serviceToken, envelope, suite } = require('./helpers');

const t = suite('ai-activity-events');
const token = serviceToken('bot', ['events.event.publish']);
const payload = (patch = {}) => ({ kind: 'coding_task', site: 'bot', at: '2026-12-21T10:04:00.000Z', counts: { actions: 1, minutes: 3 }, actor: null, ...patch });
const activity = (patch = {}) => envelope('bot', {
    event_type: 'ai.activity', visibility: 'internal',
    subject: { type: 'service', id: 'bot' },
    payload: payload(),
    ...patch,
});
let h;
const publish = (body, auth = token) => request(h.base, 'POST', '/api/v1/events', { token: auth, body });

t('boot', async () => { h = await boot(); });

t('the declared grant is the exact type: ai.activity is published, a type under it is not', async () => {
    const ok = await publish(activity());
    assert.equal(ok.status, 201, ok.text);
    const under = activity({ event_type: 'ai.activity.something' });
    const r = await publish(under);
    assert.equal(r.status, 403, r.text);
    assert.equal(r.body.code, 'events.type_not_allowed');
    assert.ok(!await h.store.getEvent(under.event_id), 'the refused event is not stored');
});

t('a source that did not declare it may not publish it', async () => {
    // The envelope names the calling service, so this is Live publishing, and Live's manifest declares no ai.activity.
    const fromLive = envelope('live', { event_type: 'ai.activity', visibility: 'internal', subject: { type: 'service', id: 'live' }, payload: payload({ site: 'live' }) });
    const r = await publish(fromLive, serviceToken('live', ['events.event.publish']));
    assert.equal(r.status, 403, r.text);
    assert.equal(r.body.code, 'events.type_not_allowed');
});

t('the event is internal only', async () => {
    for (const visibility of ['public', 'subject']) {
        const bad = activity({ visibility });
        const r = await publish(bad);
        assert.equal(r.status, 403, r.text);
        assert.equal(r.body.code, 'events.identity_visibility');
        assert.ok(!await h.store.getEvent(bad.event_id), 'the refused event is not stored');
    }
});

t('the payload must fit ai.activity@1', async () => {
    const user = ids.newId('user');
    for (const patch of [
        { kind: 'other' },                                            // a kind outside the vocabulary
        { site: 'elsewhere' },                                       // a site outside the vocabulary
        { at: '2026-12-21T10:04:30.000Z' },                           // not rounded down to the minute
        { counts: { actions: 0 } },                                  // no work at all
        { counts: { actions: 1, minutes: -1 } },                     // a negative count
        { prompt: 'the prompt' },                                    // free-form metadata
        { actor: { subject_id: user } },                             // a person named without the consent switch
        { kind: 'lending', actor: { subject_id: user, show_my_ai_activity: true } },  // lending without the second switch
    ]) {
        const bad = activity({ payload: payload(patch) });
        const r = await publish(bad);
        assert.equal(r.status, 422, r.text);
        assert.equal(r.body.code, 'events.invalid_envelope');
        assert.ok(!await h.store.getEvent(bad.event_id), 'the refused event is not stored');
    }
});

t('the envelope names the producing service and nothing else', async () => {
    const user = ids.newId('user');
    for (const patch of [
        { subject: { type: 'user', id: user } },        // the person's own subject
        { actor: { type: 'user', id: user } },           // a person as the actor
        { subject: { type: 'service', id: 'another' } }, // another service
    ]) {
        const bad = activity(patch);
        const r = await publish(bad);
        assert.equal(r.status, 403, r.text);
        assert.equal(r.body.code, 'events.actor_mismatch');
        assert.ok(!await h.store.getEvent(bad.event_id), 'the refused event is not stored');
    }
});

t('a consenting subject is published, and lending with both switches too', async () => {
    const user = ids.newId('user');
    const named = await publish(activity({ payload: payload({ actor: { subject_id: user, show_my_ai_activity: true } }) }));
    assert.equal(named.status, 201, named.text);
    const lent = await publish(activity({ payload: payload({ kind: 'lending', actor: { subject_id: user, show_my_ai_activity: true, show_me_as_lender: true } }) }));
    assert.equal(lent.status, 201, lent.text);
});

t('stop', async () => { await h.stop(); });
t.run().catch(err => { console.error(err); process.exit(1); });
