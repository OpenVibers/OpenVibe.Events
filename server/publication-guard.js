'use strict';
/**
 * Public publication events (plan card 34, SRC-04). A public publication event tells anyone reading the bus
 * (developer apps, the realtime stream, the home page) that an article is out or changed. The producer is
 * openvibe-publishing index-hooks publicationEvent, called by OpenVibe.Blog server/domain/publication.js
 * afterChange: it emits blog.post.<published|updated|unpublished|deleted>, from source blog, version 1, about
 * subject { type: post, id: pst_<ULID>, revision: <published revision, 0 if none> }, and makes the envelope public
 * only when the post itself is public and the SEO gate lets it be listed; everything else is internal.
 *
 * Events holds every publication transition to that producer contract and to the pinned Contracts registration:
 *
 * - The transitions are exactly the registered types. The owner's prefix grant (blog.*) does not make a
 *   look-alike such as blog.post.published.unlisted, blog.post.published_v2 or blog.post.updatedx public.
 * - A transition may be public only when the catalog registers it public (published, updated). unpublished and
 *   deleted are first-party: always internal.
 * - A public one comes from the registered owner, is version 1 about a pst_ post with a revision, carries a
 *   payload valid against <type>@1, and that payload's own visibility is public.
 * - A listable public post the gate keeps out of search (indexability noindex) is still public: listing and
 *   indexing are different decisions, and the producer makes the envelope public on listable alone.
 *
 * Only public events are checked here; internal and subject events keep the rules they had.
 */
const { validate, catalog } = require('openvibe-contracts');

/** Each registered publication transition and the subject type its producer sends. */
const TRANSITIONS = {
    'blog.post.published': 'post',
    'blog.post.updated': 'post',
    'blog.post.unpublished': 'post',
    'blog.post.deleted': 'post',
};
const SUBJECT_ID = { post: /^pst_[0-9A-HJKMNP-TV-Z]{26}$/ };

/** The pinned Contracts registration (major version 1), or null when the pin does not register the type. */
function registration(type) {
    return catalog.find((c) => c.id === type && String(c.version).startsWith('1.')) || null;
}

/** The transitions the pinned catalog lets be public (published and updated today). */
const PUBLIC_PUBLICATIONS = Object.keys(TRANSITIONS).filter((t) => {
    const reg = registration(t);
    return Boolean(reg && reg.visibility === 'public');
});

/** Null when the event may be stored, or { status, code, detail, errors? } when it must be refused. */
function checkPublicPublication(env) {
    if (env.visibility !== 'public') return null;
    const type = env.event_type;
    const lookalike = Object.keys(TRANSITIONS).find((t) => type !== t && type.startsWith(t));
    if (lookalike) {
        return { status: 403, code: 'events.publication_not_registered', detail: `only ${lookalike} itself is a registered publication, not ${type}` };
    }
    if (!TRANSITIONS[type]) return null;
    if (!PUBLIC_PUBLICATIONS.includes(type)) {
        return { status: 403, code: 'events.publication_not_registered', detail: `${type} is registered first-party: it is published as an internal event, never public` };
    }
    const reg = registration(type);
    if (env.source !== reg.owner) {
        return { status: 403, code: 'events.publication_not_registered', detail: `${type} is public only from its registered owner` };
    }
    const subjectType = TRANSITIONS[type];
    const subject = env.subject || {};
    if (env.version !== 1 || subject.type !== subjectType || !SUBJECT_ID[subjectType].test(String(subject.id))
        || !Number.isInteger(subject.revision) || subject.revision < 0) {
        return { status: 422, code: 'events.invalid_envelope', detail: `a public ${type} is version 1 about a ${subjectType} (id and revision)` };
    }
    const v = validate(`${type}@1`, env.payload);
    if (!v.valid) {
        return { status: 422, code: 'events.invalid_envelope', detail: `payload does not match ${type}@1`, errors: v.errors };
    }
    if (env.payload.visibility !== 'public') {
        return { status: 403, code: 'events.publication_visibility', detail: `a ${env.payload.visibility} post is published as an internal event, never public` };
    }
    return null;
}

module.exports = { checkPublicPublication, PUBLIC_PUBLICATIONS, TRANSITIONS };
