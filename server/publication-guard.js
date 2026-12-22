'use strict';
/**
 * Public publication events (plan card 34, SRC-04). A public publication event tells anyone reading the bus
 * (developer apps, the realtime stream, the home page) that an article is out. Events accepts one publicly only
 * when it is exactly the registered type, from its registered owner, with the pinned payload, for a post that is
 * itself public:
 *
 * - The type must equal the registered one: the owner's prefix grant (blog.*) does not make a look-alike such
 *   as blog.post.published.unlisted or blog.post.published_v2 public.
 * - Version 1, subject { type: 'post' }, and the payload valid against blog.post.published@1.
 * - The payload's own visibility must be public. An unlisted, members or private post is published as an
 *   internal event (openvibe-publishing publicationEvent already does this), which public reads never show.
 *
 * Only public events are checked here; internal and subject events keep the rules they had.
 */
const { validate, catalog } = require('openvibe-contracts');

const PUBLIC_PUBLICATIONS = ['blog.post.published'];
const SUBJECT_TYPE = { 'blog.post.published': 'post' };

/** The pinned Contracts registration: owner, major version 1, public. Null when the pin does not register it. */
function registration(type) {
    const entry = catalog.find((c) => c.id === type && String(c.version).startsWith('1.'));
    return entry && entry.visibility === 'public' ? entry : null;
}

/** Null when the event may be stored, or { status, code, detail, errors? } when it must be refused. */
function checkPublicPublication(env) {
    if (env.visibility !== 'public') return null;
    const type = env.event_type;
    const lookalike = PUBLIC_PUBLICATIONS.find((t) => type !== t && type.startsWith(t));
    if (lookalike) {
        return { status: 403, code: 'events.publication_not_registered', detail: `only ${lookalike} itself may be public, not ${type}` };
    }
    if (!PUBLIC_PUBLICATIONS.includes(type)) return null;
    const reg = registration(type);
    if (!reg || env.source !== reg.owner) {
        return { status: 403, code: 'events.publication_not_registered', detail: `${type} is public only from its registered owner` };
    }
    if (env.version !== 1 || !env.subject || env.subject.type !== SUBJECT_TYPE[type]) {
        return { status: 422, code: 'events.invalid_envelope', detail: `a public ${type} is version 1 about a ${SUBJECT_TYPE[type]}` };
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

module.exports = { checkPublicPublication, PUBLIC_PUBLICATIONS };
