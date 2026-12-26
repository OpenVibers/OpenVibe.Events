'use strict';
/**
 * POST /api/v1/events  (service token, audience openvibe.events, capability events.event.publish;
 *                       or a developer app token with events.app.publish)
 *
 *   body: <envelope>            -> 201 { event_id, cursor, duplicate: false } | 200 on a repeat
 *   body: { events: [...] }     -> 201 { results: [{ event_id, cursor, duplicate }] } (<= 100, atomic)
 *
 * `cursor` (ADR-042 decision 7) is the event's opaque position; there is no sequence number on the wire and no
 * global order. A repeat whose stored copy retention already removed answers { event_id, duplicate: true,
 * pruned: true } with no cursor.
 *
 * Every envelope must validate against events.event-envelope@1; `source` must be the calling
 * service (svc:live -> 'live'); `event_type` must start with a prefix that source owns. A
 * re-published event_id is answered with its stored position and never stored twice.
 *
 * Developer apps (ADR-014, server/apps.js): `source` must be the app's `app-<lowercased ULID>`,
 * `event_type` must start with `app.<project_key>.`, and `actor` must be the app itself or the user
 * the token acts for. The event is stored with the token's project_id and env, under the project's
 * publish-rate and retained-bytes quotas (429 events.quota_exceeded).
 *
 * Redaction (server/redaction.js): an event whose payload carries `redacts` turns the named earlier
 * events of the same source into tombstones when it is stored. A malformed directive is 422
 * events.invalid_redaction; naming another source's event is 403 events.redaction_not_allowed.
 *
 * Usage (server/usage.js): an app's stored events count toward its project's events.app.publish in
 * insertBatch's transaction; a request refused with a problem counts as one error, sampled with its
 * code, status and trace id (and the event id, when one event was refused).
 *
 * Public publication events (server/publication-guard.js): a public blog.post.published or blog.post.updated must be
 * exactly that registered type, from its owner, about a pst_ post, with its pinned payload, for a post that is itself
 * public (403 events.publication_visibility otherwise; a listable noindex post stays public); unpublished, deleted
 * and a look-alike type under the same prefix are never public (403 events.publication_not_registered).
 */
const crypto = require('crypto');
const express = require('express');
const { validate, http, catalog } = require('openvibe-contracts');
const { StoreError } = require('../store');
const { CAPS } = require('../auth');
const { parseDirective } = require('../redaction');
const { checkPublicPublication } = require('../publication-guard');

// A public/subject stream would permanently link identities through replay. These snapshots
// are for first-party services only; even the user receives their current state from Network.
const USERNAME_CHANGE = 'network.username.changed';
const hasUsernameSchema = catalog.some(c => c.id === USERNAME_CHANGE && c.version.startsWith('1.'));
function validUsernameEvent(env) {
    const { subject, payload: p } = env;
    if (env.version !== 1 || subject.type !== 'user' || subject.id !== p.subject_id ||
        subject.revision !== p.identity_version) return false;
    if (hasUsernameSchema) return validate('network.username.changed@1', p).valid;
    // Rolling upgrade: while this service is still pinned to the pre-username catalog the
    // relay must not lose a batch or silently skip validation. Remove after the pin round.
    return Object.keys(p).length === 5 && /^usr_[0-9A-HJKMNP-TV-Z]{26}$/.test(p.subject_id) &&
        Number.isSafeInteger(p.identity_version) && p.identity_version > 0 &&
        typeof p.display_name === 'string' && /^[A-Za-z0-9_]{3,24}$/.test(p.display_name) &&
        p.display_name.toLowerCase() === p.username &&
        ['rename', 'capitalization', 'recovery', 'protection', 'reservation_expired'].includes(p.kind);
}

function normalize(input, ctx) {
    const env = { ...input };
    if (env.trace_id === undefined) env.trace_id = ctx.traceId;
    if (env.priority === undefined) env.priority = 'important';
    if (env.visibility === undefined) env.visibility = 'internal';
    return env;
}

function publishRouter({ config, store, auth, worker, realtime, limits, fabric = null }) {
    const router = express.Router();

    // Per-actor limits (server/actor-limits.js), in requests; a request carries up to 100 events.
    // First-party outboxes flush about once a second each and page through a backlog in batches, and
    // a 429 is retried by them (never lost): 600 a minute leaves a restart's backlog room to drain.
    // A developer app also meets its project's event quota (EVENTS_APP_[SANDBOX_]PUBLISH_PER_MINUTE);
    // 60 requests a minute stops a loop of refused or tiny requests before any validation runs.
    // Network is not counted: its publishes carry app revocations, sign-out cutoffs and account
    // deletions, which must never wait behind a limit.
    const servicePublish = limits('events.event.publish', { minute: 600, hour: 20000 });
    const appPublish = limits('events.app.publish', { minute: 60, hour: 1200 });
    function publishLimit(req, res, next) {
        if (req.principal.kind === 'app') return appPublish(req, res, next);
        if (req.principal.service === 'network') return next();
        return servicePublish(req, res, next);
    }

    function checkOne(input, principal, ctx) {
        if (!input || typeof input !== 'object' || Array.isArray(input)) {
            return { status: 422, code: 'events.invalid_envelope', detail: 'an event envelope must be a JSON object' };
        }
        const env = normalize(input, ctx);
        const v = validate('events.event-envelope@1', env);
        if (!v.valid) {
            return { status: 422, code: 'events.invalid_envelope', detail: 'envelope does not match events.event-envelope@1', errors: v.errors };
        }
        if (Buffer.byteLength(JSON.stringify(env.payload)) > config.maxPayloadBytes) {
            return { status: 413, code: 'events.payload_too_large', detail: `payload is larger than ${config.maxPayloadBytes} bytes` };
        }
        const directive = parseDirective(env.payload);
        if (directive && directive.error) return { status: 422, code: 'events.invalid_redaction', detail: directive.error };
        if (principal.kind === 'app') return checkApp(env, principal);
        if (env.source !== principal.service) {
            return { status: 403, code: 'events.source_mismatch', detail: `source "${env.source}" is not the calling service "${principal.service}"` };
        }
        const prefixes = config.sourcePrefixes[env.source];
        const exact = (config.sourceExactTypes || {})[env.source] || [];
        // An explicit policy may omit a source from the prefix map entirely: its declared exact
        // types still stand (config restores them), it just owns no namespace prefixes.
        if (!prefixes && !exact.length) return { status: 403, code: 'events.unknown_source', detail: `source "${env.source}" may not publish events` };
        // A source owns its own namespace; a network-wide prefix (server/config sharedPrefixes, e.g.
        // provider.* for storage provider telemetry) may be published by any first-party service.
        // A declared foreign type (Contracts manifest) is granted as that EXACT type only — prefix
        // matching is reserved for namespaces, so a declaration never opens the owner's whole space.
        const allowed = [...(prefixes || []), ...(config.sharedPrefixes || [])];
        if (!allowed.some(p => env.event_type.startsWith(p)) && !exact.includes(env.event_type)) {
            return { status: 403, code: 'events.type_not_allowed', detail: `${env.source} may publish ${allowed.map(p => `${p}*`).join(', ')} only, not ${env.event_type}` };
        }
        // ai.activity is the shared rollup feed, enforced before any grant is relied on: raw events
        // are internal only, must match the pinned ai.activity@1 payload, and the claimed site must
        // be the authenticated producer's own site (config.activitySites).
        if (env.event_type === 'ai.activity') {
            // A trace independent of identifying sibling events in the same batch/request: neither
            // the batch header trace nor a producer-preset value links this row to its neighbours
            // in reads, replay or delivery. (Producers preset one too; Events guarantees it.)
            env.trace_id = crypto.randomBytes(16).toString('hex');
            if (env.visibility !== 'internal') {
                return { status: 403, code: 'events.activity_visibility', detail: 'ai.activity raw events are internal only' };
            }
            if (env.version !== 1) {
                return { status: 422, code: 'events.invalid_activity', detail: 'ai.activity envelopes are version 1' };
            }
            // Service-only metadata: neither actor nor subject may identify a person, a run, a post
            // or anything smaller than the publishing service itself — identifiers there are carried
            // into internal reads, replay and delivery, outside the rollup's anonymity.
            const actor = env.actor || {};
            const subject = env.subject || {};
            if (actor.type !== 'service' || actor.id !== env.source || subject.type !== 'service' || subject.id !== env.source) {
                return { status: 403, code: 'events.activity_metadata', detail: 'ai.activity actor and subject must be the publishing service itself' };
            }
            // Anonymous until both tiers support export and erasure of consented identities: a
            // payload naming a person would survive account erasure in the envelope scans. Checked
            // before schema validation so a named payload is refused as an identity, not a shape error.
            if (env.payload && env.payload.actor != null) {
                return { status: 403, code: 'events.activity_identity', detail: 'ai.activity stays anonymous: payload.actor must be null' };
            }
            const av = validate('ai.activity@1', env.payload);
            if (!av.valid) {
                return { status: 422, code: 'events.invalid_activity', detail: 'payload does not match ai.activity@1', errors: av.errors };
            }
            const site = (config.activitySites || {})[env.source];
            if (!site || env.payload.site !== site) {
                return { status: 403, code: 'events.activity_site', detail: `${env.source} may not publish ai.activity for site "${env.payload && env.payload.site}"` };
            }
        }
        const publication = checkPublicPublication(env);
        if (publication) return publication;
        if (env.event_type === USERNAME_CHANGE || env.event_type === 'network.user.updated') {
            if (principal.service !== 'network' || env.visibility !== 'internal') {
                return { status: 403, code: 'events.identity_visibility', detail: 'Network user snapshots are internal only' };
            }
            if (env.event_type === USERNAME_CHANGE && !validUsernameEvent(env)) {
                return { status: 422, code: 'events.invalid_envelope', detail: 'invalid Network username snapshot' };
            }
        }
        return { env };
    }

    function checkApp(env, app) {
        if (env.source !== app.source) {
            return { status: 403, code: 'events.source_mismatch', detail: `source must be your app's "${app.source}", not "${env.source}"` };
        }
        if (!env.event_type.startsWith(app.prefix)) {
            return { status: 403, code: 'events.type_not_allowed', detail: `an app may publish ${app.prefix}<name> only, not ${env.event_type}` };
        }
        const a = env.actor || {};
        const actorOk = (a.type === 'app' && a.id === app.appId) || (app.onBehalfOf && a.type === 'user' && a.id === app.onBehalfOf);
        if (!actorOk) {
            return { status: 403, code: 'events.actor_mismatch', detail: `actor must be { type: 'app', id: '${app.appId}' }${app.onBehalfOf ? ' or the user the token acts for' : ''}` };
        }
        return { env };
    }

    router.post('/api/v1/events', auth.appOrService(CAPS.publish, CAPS.appPublish, { requireService: true }), publishLimit, async (req, res) => {
        const ctx = req.ov;
        const body = req.body;
        const p = req.principal;
        // Every refusal of an app's publish is one error in its project's usage.
        const refuse = async (status, code, o = {}, ref = null) => {
            if (p.kind === 'app') {
                try {
                    await store.usage.record({ projectId: p.projectId, env: p.env, capability: 'events.app.publish', unit: 'events', error: { code, status, traceId: ctx.traceId, ref } });
                } catch (err) { console.error(`[usage] refusal not counted: ${err.message}`); }
            }
            return http.sendProblem(res, status, code, { ...o, ctx });
        };
        const isBatch = body && typeof body === 'object' && !Array.isArray(body) && Array.isArray(body.events) && body.event_id === undefined;
        const items = isBatch ? body.events : [body];
        if (isBatch && !items.length) return await refuse(400, 'events.bad_request', { detail: 'events must not be empty' });
        if (items.length > config.maxBatch) {
            return await refuse(413, 'events.batch_too_large', { detail: `at most ${config.maxBatch} events per request` });
        }

        const envelopes = [];
        const seen = new Set();
        for (let i = 0; i < items.length; i++) {
            const r = checkOne(items[i], req.principal, ctx);
            const ref = items[i] && typeof items[i] === 'object' ? items[i].event_id : null;
            if (r.env && seen.has(r.env.event_id)) {
                return await refuse(422, 'events.invalid_envelope', { detail: `events[${i}]: event_id repeated within the batch`, extra: { index: i } }, ref);
            }
            if (!r.env) {
                return await refuse(r.status, r.code, {
                    detail: isBatch ? `events[${i}]: ${r.detail}` : r.detail, errors: r.errors, extra: isBatch ? { index: i } : undefined,
                }, ref);
            }
            seen.add(r.env.event_id);
            envelopes.push(r.env);
        }

        let out;
        try {
            const project = p.kind === 'app' ? { projectId: p.projectId, env: p.env, ...config.apps.quotas[p.env] } : null;
            out = await store.insertBatch(envelopes, { publisher: p.sub, requestId: ctx.requestId, project });
        } catch (err) {
            if (err instanceof StoreError) {
                if (err.status === 429 && err.extra && err.extra.retry_after) res.setHeader('Retry-After', String(err.extra.retry_after));
                return await refuse(err.status, err.code, { detail: err.message, extra: err.extra }, err.extra && err.extra.event_id);
            }
            throw err;
        }
        if (out.inserted.length) {
            realtime.publish(out.inserted);
            // A push carrier (ADR-042 decision 5) is signalled after the commit; a lost signal changes latency only —
            // the worker's poll below is the floor. The local kick() keeps this process's own deliveries fast.
            if (fabric) await fabric.signalPublish(out.inserted, out.deliveries);
            worker.kick();
        }
        const status = out.inserted.length ? 201 : 200;
        return res.status(status).json(isBatch ? { results: out.results } : out.results[0]);
    });

    return router;
}

module.exports = { publishRouter };
