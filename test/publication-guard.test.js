'use strict';
// Public publication events (plan card 34, SRC-04): blog.post.published is public only as exactly the registered
// type, with its pinned payload, for a post that is itself public. The internal (unlisted) version is stored but
// never reaches a public reader; look-alike types under the blog.* grant are never public.
const assert = require('assert');
const { ids } = require('openvibe-contracts');
const { boot, request, serviceToken, appToken, envelope, suite } = require('./helpers');

const t = suite('publication-guard');
let h;
const blog = serviceToken('blog', ['events.event.publish']);
const reader = appToken({ cap: ['events.app.read'] });   // a developer app: public first-party events only

const payload = (visibility = 'public') => ({
    canonical_url: 'https://openvibe.blog/@openvibe/back-in-time-for-chat',
    publication_state: 'published',
    indexability: { decision: visibility === 'public' ? 'index' : 'noindex', reasons: [] },
    blog: { id: `blg_${ids.ulid()}`, handle: 'openvibe' },
    visibility,
});
const article = (over = {}) => envelope('blog', {
    event_type: 'blog.post.published', visibility: 'public', subject: { type: 'post', id: `pst_${ids.ulid()}`, revision: 1 }, payload: payload(), ...over,
});
const publish = (body) => request(h.base, 'POST', '/api/v1/events', { token: blog, body });
const publicIds = async () => {
    const r = await request(h.base, 'GET', `/api/v1/events?topic=${encodeURIComponent('blog.*')}`, { token: reader });
    assert.strictEqual(r.status, 200, r.text);
    return r.body.events.map((e) => e.event.event_id);
};

t('boot', async () => { h = await boot(); });

t('a public article is accepted, read publicly, and a repeat answers the same receipt', async () => {
    const env = article();
    const r = await publish(env);
    assert.strictEqual(r.status, 201, r.text);
    assert.strictEqual((await h.store.getEvent(env.event_id)).visibility, 'public');
    assert.ok((await publicIds()).includes(env.event_id));
    const again = await publish(env);
    assert.strictEqual(again.status, 200, again.text);
    assert.deepStrictEqual([again.body.event_id, again.body.cursor, again.body.duplicate], [env.event_id, r.body.cursor, true]);
});

t('an unlisted post is stored as internal and never reaches a public read', async () => {
    const env = article({ visibility: 'internal', payload: payload('unlisted') });
    const r = await publish(env);
    assert.strictEqual(r.status, 201, r.text);
    assert.strictEqual((await h.store.getEvent(env.event_id)).visibility, 'internal');
    assert.ok(!(await publicIds()).includes(env.event_id), 'an internal publication is never public');
});

t('an unlisted, members or private post claiming public is refused and not stored', async () => {
    for (const v of ['unlisted', 'members', 'private']) {
        const env = article({ payload: payload(v) });
        const r = await publish(env);
        assert.strictEqual(r.status, 403, `${v}: ${r.text}`);
        assert.strictEqual(r.body.code, 'events.publication_visibility');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
});

t('a look-alike type under blog.* is never public (exact type, not a prefix)', async () => {
    for (const type of ['blog.post.published.unlisted', 'blog.post.published_v2', 'blog.post.publishedx']) {
        const env = article({ event_type: type });
        const r = await publish(env);
        assert.strictEqual(r.status, 403, `${type}: ${r.text}`);
        assert.strictEqual(r.body.code, 'events.publication_not_registered');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
    // The owner's prefix grant still covers it as an internal event.
    const internal = await publish(article({ event_type: 'blog.post.published.unlisted', visibility: 'internal' }));
    assert.strictEqual(internal.status, 201, internal.text);
});

t('a public article with a wrong version, subject or payload is refused', async () => {
    for (const env of [
        article({ version: 2 }),
        article({ subject: { type: 'stream', id: 'str_1', revision: 1 } }),
        article({ payload: { title: 'hello' } }),
        article({ payload: { ...payload(), publication_state: 'draft' } }),
    ]) {
        const r = await publish(env);
        assert.strictEqual(r.status, 422, r.text);
        assert.strictEqual(r.body.code, 'events.invalid_envelope');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
});

t('one refused article refuses the whole batch', async () => {
    const good = article();
    const bad = article({ payload: payload('unlisted') });
    const r = await publish({ events: [good, bad] });
    assert.strictEqual(r.status, 403, r.text);
    assert.strictEqual(r.body.code, 'events.publication_visibility');
    assert.strictEqual(r.body.index, 1);
    assert.strictEqual(await h.store.getEvent(good.event_id), null);
});

t('stop', async () => { await h.stop(); });

t.run();
