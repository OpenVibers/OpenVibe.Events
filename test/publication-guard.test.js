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

// The producer, as shipped: openvibe-publishing lib/index-hooks.js publicationEvent with OpenVibe.Blog
// server/domain/publication.js afterChange's arguments. The envelope is public only when the post is public and the
// gate lets it be listed (indexable or not); a removal carries a tombstone (canonical_url and indexability null).
const produce = ({ action, visibility = 'public', listable = true, indexable = true, revision = 3, actor = { type: 'user', id: `usr_${ids.ulid()}` } }) => {
    const removal = action === 'unpublished' || action === 'deleted';
    const isPublic = !removal && visibility === 'public' && listable;
    return {
        event_id: ids.newId('event'), event_type: `blog.post.${action}`, version: 1, source: 'blog', actor,
        timestamp: new Date().toISOString(), visibility: isPublic ? 'public' : 'internal',
        subject: { type: 'post', id: `pst_${ids.ulid()}`, revision },
        payload: {
            canonical_url: removal ? null : 'https://openvibe.blog/@openvibe/back-in-time-for-chat',
            publication_state: removal ? action : 'published',
            indexability: removal ? null : { decision: indexable ? 'index' : 'noindex', reasons: indexable ? [] : ['owner_decision'] },
            blog: { id: `blg_${ids.ulid()}`, handle: 'openvibe' },
            visibility,
        },
    };
};

t('producer parity: every state the producer emits is accepted, listable noindex stays public, the rest internal', async () => {
    const cases = [
        { action: 'published' },
        { action: 'published', indexable: false },                       // listable, kept out of search: still public
        { action: 'published', actor: { type: 'service', id: 'blog' } },  // a scheduled publication
        { action: 'published', revision: 0 },
        { action: 'updated' },
        { action: 'updated', indexable: false },
        { action: 'published', listable: false },                        // public but not listable: internal
        { action: 'updated', visibility: 'unlisted' },                   // made unlisted: internal
        { action: 'updated', visibility: 'members' },
        { action: 'published', visibility: 'private' },
        { action: 'unpublished' },
        { action: 'deleted', visibility: 'unlisted' },
    ];
    const pub = [];
    for (const c of cases) {
        const env = produce(c);
        const r = await publish(env);
        assert.strictEqual(r.status, 201, `${JSON.stringify(c)}: ${r.text}`);
        assert.strictEqual((await h.store.getEvent(env.event_id)).visibility, env.visibility);
        if (env.visibility === 'public') pub.push(env.event_id);
        else assert.ok(!(await publicIds()).includes(env.event_id), `${JSON.stringify(c)} is internal`);
    }
    assert.strictEqual(pub.length, 6);
    const seen = await publicIds();
    for (const id of pub) assert.ok(seen.includes(id), 'a public, listable post reaches a public read');
});

t('transition parity: an update is held to the same rules as a publication', async () => {
    for (const v of ['unlisted', 'members', 'private']) {
        const env = { ...produce({ action: 'updated', visibility: v }), visibility: 'public' };
        const r = await publish(env);
        assert.strictEqual(r.status, 403, `${v}: ${r.text}`);
        assert.strictEqual(r.body.code, 'events.publication_visibility');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
    for (const env of [
        { ...produce({ action: 'updated' }), payload: { title: 'hello' } },
        { ...produce({ action: 'updated' }), version: 2 },
    ]) {
        const r = await publish(env);
        assert.strictEqual(r.status, 422, r.text);
        assert.strictEqual(r.body.code, 'events.invalid_envelope');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
});

t('a first-party transition (unpublished, deleted) or a look-alike of any transition is never public', async () => {
    const refused = [
        { ...produce({ action: 'unpublished' }), visibility: 'public' },
        { ...produce({ action: 'deleted' }), visibility: 'public' },
        { ...produce({ action: 'updated' }), event_type: 'blog.post.updated.unlisted' },
        { ...produce({ action: 'updated' }), event_type: 'blog.post.updatedx' },
        { ...produce({ action: 'unpublished' }), visibility: 'public', event_type: 'blog.post.unpublished_v2' },
    ];
    for (const env of refused) {
        const r = await publish(env);
        assert.strictEqual(r.status, 403, `${env.event_type}: ${r.text}`);
        assert.strictEqual(r.body.code, 'events.publication_not_registered');
        assert.strictEqual(await h.store.getEvent(env.event_id), null);
    }
});

t('a public transition names its post by the producer identity: a pst_ id and a revision', async () => {
    for (const subject of [
        { type: 'post', id: 'p1', revision: 1 },
        { type: 'post', id: `usr_${ids.ulid()}`, revision: 1 },
        { type: 'post', id: `pst_${ids.ulid()}` },
    ]) {
        for (const action of ['published', 'updated']) {
            const env = { ...produce({ action }), subject };
            const r = await publish(env);
            assert.strictEqual(r.status, 422, `${action} ${JSON.stringify(subject)}: ${r.text}`);
            assert.strictEqual(r.body.code, 'events.invalid_envelope');
            assert.strictEqual(await h.store.getEvent(env.event_id), null);
        }
    }
});

t('a registered batch from the producer is stored whole', async () => {
    const batch = [produce({ action: 'published' }), produce({ action: 'updated', indexable: false }), produce({ action: 'updated', visibility: 'unlisted' }), produce({ action: 'unpublished' })];
    const r = await publish({ events: batch });
    assert.strictEqual(r.status, 201, r.text);
    for (const env of batch) assert.strictEqual((await h.store.getEvent(env.event_id)).visibility, env.visibility);
});

t('stop', async () => { await h.stop(); });

t.run();
