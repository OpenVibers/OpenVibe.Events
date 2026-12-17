'use strict';
const assert = require('node:assert/strict');
const { ids } = require('openvibe-contracts');
const { boot, request, serviceToken, userToken, envelope, sse, suite } = require('./helpers');

const t = suite('username-events');
const token = serviceToken('network', ['events.event.publish']);
const id = ids.newId('user');
const snapshot = (patch = {}) => envelope('network', {
    event_type: 'network.username.changed', visibility: 'internal',
    subject: { type: 'user', id, revision: 8 },
    payload: { subject_id: id, username: 'example', display_name: 'Example', kind: 'rename', identity_version: 8 },
    ...patch,
});
let h;
const publish = (body, auth = token) => request(h.base, 'POST', '/api/v1/events', { token: auth, body });
t('boot', async () => { h = await boot(); });
t('internal snapshots remain private even when a producer supplies the wrong visibility', async () => {
    for (const event_type of ['network.username.changed', 'network.user.updated']) {
        for (const visibility of ['public', 'subject']) {
            const bad = snapshot({ event_type, visibility });
            const r = await publish(bad);
            assert.equal(r.status, 403, r.text);
            assert.equal(r.body.code, 'events.identity_visibility');
            assert.ok(!await h.store.getEvent(bad.event_id));
        }
    }
    assert.equal((await publish(snapshot(), serviceToken('live', ['events.event.publish']))).status, 403);
});
t('identity, generation, capitalization and private history validated before batch commit', async () => {
    const p = snapshot().payload;
    for (const patch of [
        { subject: { type: 'user', id: ids.newId('user'), revision: 8 } },
        { subject: { type: 'user', id, revision: 7 } },
        { subject: { type: 'guest', id, revision: 8 } },
        { payload: { ...p, display_name: 'different' } },
        { payload: { ...p, username: 'Example' } },
        { payload: { ...p, old_username: 'prior' } },
        { payload: { ...p, kind: 'other' } },
        { payload: { ...p, display_name: 'Ｅxample' } },
        { version: 2 },
    ]) {
        const first = snapshot();
        const r = await publish({ events: [first, snapshot(patch)] });
        assert.equal(r.status, 422, r.text);
        assert.equal(r.body.code, 'events.invalid_envelope');
        assert.ok(!await h.store.getEvent(first.event_id));
    }
});
t('one retry, one stored snapshot, one service delivery, no browser event even to the owner', async () => {
    const stream = (token) => sse(h.base, '/realtime/stream?topics=network.username.*,network.test.*', { headers: { Authorization: 'Bearer ' + token } });
    const person = await stream(userToken({ subjectId: id }));
    const service = await stream(serviceToken('live', ['events.event.read']));
    try {
        const event = snapshot();
        assert.equal((await publish(event)).status, 201);
        assert.equal((await publish(event)).body.duplicate, true);
        const end = envelope('network', { event_type: 'network.test.marker', visibility: 'public' });
        assert.equal((await publish(end)).status, 201);
        await Promise.all([person, service].map(s => s.waitFor(c => c.events().some(e => e.event.event_id === end.event_id))));
        assert.deepEqual(person.events().map(e => e.event.event_id), [end.event_id]);
        assert.deepEqual(service.events().map(e => e.event.event_id), [event.event_id, end.event_id]);
    } finally { person.close(); service.close(); }
});
t('stop', async () => { await h.stop(); });
t.run().catch(err => { console.error(err); process.exit(1); });
