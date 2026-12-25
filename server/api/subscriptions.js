'use strict';
/**
 * Subscriptions (service token with events.subscription.manage; the consumer is always the calling service).
 *
 *   POST /api/v1/subscriptions               { topic_pattern, endpoint, secret?, retry_policy? }
 *                                            -> 201 subscription + secret (shown once)
 *   GET  /api/v1/subscriptions               -> { subscriptions: [...] } (own only, no secrets)
 *   GET  /api/v1/subscriptions/:id
 *   POST /api/v1/subscriptions/:id/disable | /enable { missed? }  (a pause's missed events: see the enable route)
 *
 * The endpoint must be http(s) on the allow-list (127.0.0.1, *.openvibe.*), and a path under /internal/ only on
 * 127.0.0.1 (public sites answer it with 404): server/endpoints.js.
 *
 * Developer apps (events.app.subscribe) use the same routes with an app token. The consumer is the
 * app (app:app_<ULID>); the subscription records the token's project_id and env, and delivers only
 * what events.app.read would show that app (server/apps.js). Topic patterns follow the same scope
 * rule. The endpoint must be https and resolve only to public addresses (server/egress.js), checked
 * here and again on every delivery. At most EVENTS_APP_[SANDBOX_]MAX_SUBSCRIPTIONS per project and env.
 */
const crypto = require('crypto');
const express = require('express');
const { ids, http } = require('openvibe-contracts');
const topics = require('../topics');
const { checkEndpoint } = require('../endpoints');
const { subscriptionView, StoreError } = require('../store');
const { CAPS } = require('../auth');
const apps = require('../apps');
const { checkAppEndpoint } = require('../egress');

function checkRetryPolicy(p) {
    if (p == null) return { ok: true, value: null };
    if (typeof p !== 'object' || Array.isArray(p)) return { ok: false, reason: 'retry_policy must be an object' };
    const out = {};
    for (const k of Object.keys(p)) if (!['max_attempts', 'backoff_ms'].includes(k)) return { ok: false, reason: `unknown retry_policy field ${k}` };
    if (p.max_attempts !== undefined) {
        if (!Number.isInteger(p.max_attempts) || p.max_attempts < 1 || p.max_attempts > 20) return { ok: false, reason: 'max_attempts must be 1..20' };
        out.max_attempts = p.max_attempts;
    }
    if (p.backoff_ms !== undefined) {
        if (!Array.isArray(p.backoff_ms) || !p.backoff_ms.length || p.backoff_ms.length > 20
            || !p.backoff_ms.every(n => Number.isInteger(n) && n >= 0 && n <= 86400000)) {
            return { ok: false, reason: 'backoff_ms must be 1..20 integers between 0 and 86400000' };
        }
        out.backoff_ms = p.backoff_ms;
    }
    return { ok: true, value: out };
}

function subscriptionsRouter({ config, store, auth, dnsLookup, limits, worker = null }) {
    const router = express.Router();
    // Creation and rotation answer with the signing secret (shown once): nothing here may be cached.
    router.use('/api/v1/subscriptions', (req, res, next) => { res.set('Cache-Control', 'no-store'); next(); });
    const guard = auth.appOrService(CAPS.subscribe, CAPS.appSubscribe, { requireService: true });
    const consumerOf = (req) => (req.principal.kind === 'app' ? req.principal.sub : req.principal.service);
    // Per-actor limits (server/actor-limits.js); reads take the defaults. A service ensures its handful of
    // subscriptions at boot and an app holds at most EVENTS_APP_MAX_SUBSCRIPTIONS, so creating (a DNS
    // check of the endpoint and a row), enabling and disabling allow 30 a minute; rotating a secret 10.
    const change = { minute: 30, hour: 300 };

    /** The app's events.app.subscribe grant was withdrawn after this token was issued. */
    async function subscribeRevoked(req, res) {
        const p = req.principal;
        if (p.kind !== 'app') return false;
        const at = await store.revokedAt(p.sub, CAPS.appSubscribe);
        if (at && p.iat * 1000 <= at) {
            http.sendProblem(res, 403, 'capability.denied', { detail: `${CAPS.appSubscribe} was revoked after this token was issued`, ctx: req.ov });
            return true;
        }
        return false;
    }

    /** An app's subscriptions are those of its token's project and environment too (never across sandbox/production). */
    const inScope = (req, sub) => req.principal.kind !== 'app' || (sub.project_id === req.principal.projectId && (sub.env || 'production') === req.principal.env);

    async function own(req, res) {
        const sub = await store.getSubscription(String(req.params.id));
        if (!sub || sub.consumer !== consumerOf(req) || !inScope(req, sub)) {
            http.sendProblem(res, 404, 'events.not_found', { detail: 'no such subscription', ctx: req.ov });
            return null;
        }
        return sub;
    }

    router.post('/api/v1/subscriptions', guard, limits('events.subscription.create', change), async (req, res, next) => {
        try {
            await create(req, res);
        } catch (err) {
            next(err);
        }
    });

    async function create(req, res) {
        const ctx = req.ov;
        const b = req.body && typeof req.body === 'object' ? req.body : {};
        const pattern = b.topic_pattern ?? b.topic;
        if (!topics.isValidPattern(pattern)) {
            return http.sendProblem(res, 422, 'events.bad_topic', { detail: 'topic_pattern must be dot-separated segments of [a-z0-9_] or *', ctx });
        }
        const app = req.principal.kind === 'app' ? req.principal : null;
        if (await subscribeRevoked(req, res)) return undefined;
        if (app) {
            const err = apps.patternScopeError(pattern, app);
            if (err) return http.sendProblem(res, 403, 'events.topic_not_allowed', { detail: err, ctx });
        }
        const ep = app ? await checkAppEndpoint(b.endpoint, { lookup: dnsLookup }) : checkEndpoint(b.endpoint, config.endpointHosts);
        if (!ep.ok) return http.sendProblem(res, 422, 'events.endpoint_not_allowed', { detail: ep.reason, ctx });
        if (b.secret !== undefined && (typeof b.secret !== 'string' || b.secret.length < 32 || b.secret.length > 256)) {
            return http.sendProblem(res, 422, 'events.bad_request', { detail: 'secret must be a string of 32..256 characters', ctx });
        }
        const rp = checkRetryPolicy(b.retry_policy);
        if (!rp.ok) return http.sendProblem(res, 422, 'events.bad_request', { detail: rp.reason, ctx });

        const consumer = consumerOf(req);
        const endpoint = ep.url.toString();
        const dup = (await store.listSubscriptions(consumer)).find(s => s.topic_pattern === pattern && s.endpoint === endpoint);
        if (dup) {
            return http.sendProblem(res, 409, 'events.subscription_exists', { detail: 'this consumer already subscribes that endpoint to that topic', ctx, extra: { subscription_id: dup.id } });
        }
        if (await store.countSubscriptions(consumer) >= config.maxSubscriptionsPerConsumer) {
            return http.sendProblem(res, 409, 'events.subscription_limit', { detail: `at most ${config.maxSubscriptionsPerConsumer} subscriptions per consumer`, ctx });
        }
        if (app) {
            const max = config.apps.quotas[app.env].maxSubscriptions;
            if (max && await store.countProjectSubscriptions(app.projectId, app.env) >= max) {
                return http.sendProblem(res, 429, 'events.quota_exceeded', {
                    detail: `at most ${max} subscriptions per project in ${app.env}`, ctx, extra: { quota: 'subscriptions', limit: max },
                });
            }
        }
        const row = await store.createSubscription({
            id: `sub_${ids.ulid()}`,
            consumer,
            topicPattern: pattern,
            endpoint,
            secret: b.secret || `whsec_${crypto.randomBytes(32).toString('hex')}`,
            retryPolicy: rp.value && Object.keys(rp.value).length ? rp.value : null,
            projectId: app ? app.projectId : null,
            env: app ? app.env : 'production',
        });
        return res.status(201).json(subscriptionView(row, { withSecret: true }));
    }

    router.get('/api/v1/subscriptions', guard, limits('events.subscription.list'), async (req, res) => {
        res.json({ subscriptions: (await store.listSubscriptions(consumerOf(req))).filter(s => inScope(req, s)).map(s => subscriptionView(s)) });
    });

    router.get('/api/v1/subscriptions/:id', guard, limits('events.subscription.read'), async (req, res) => {
        const sub = await own(req, res);
        if (sub) res.json(subscriptionView(sub));
    });

    // POST /api/v1/subscriptions/:id/rotate-secret { secret?, overlap_s? } -> the new secret (shown once). The old
    // secret keeps signing next to it for overlap_s (default 1 day, at most 7), so the consumer can switch without
    // missing a delivery.
    router.post('/api/v1/subscriptions/:id/rotate-secret', guard, limits('events.subscription.rotate', { minute: 10, hour: 100 }), express.json({ limit: '4kb' }), async (req, res) => {
        const sub = await own(req, res);
        if (!sub) return;
        const b = req.body || {};
        if (b.secret !== undefined && (typeof b.secret !== 'string' || b.secret.length < 32 || b.secret.length > 256)) {
            return http.sendProblem(res, 422, 'events.bad_request', { detail: 'secret must be a string of 32..256 characters', ctx: req.ov });
        }
        const overlapS = b.overlap_s === undefined ? 86400 : Number(b.overlap_s);
        if (!Number.isFinite(overlapS) || overlapS < 0 || overlapS > 7 * 86400) {
            return http.sendProblem(res, 422, 'events.bad_request', { detail: 'overlap_s is 0..604800', ctx: req.ov });
        }
        const secret = b.secret || `whsec_${crypto.randomBytes(32).toString('hex')}`;
        const out = await store.rotateSubscriptionSecret(sub.id, secret, overlapS * 1000);
        res.json({ ...subscriptionView(out), secret, previous_secret_valid_until: new Date(out.previous_secret_until).toISOString() });
    });

    // enable { missed?: 'keep' | 'deliver' | 'discard' }: the events published while it was paused had no delivery for it.
    // 'keep' (the default) only counts them, 'deliver' queues them (at most 1000 a call; `complete: false` with events
    // left means call again), 'discard' drops them on purpose; `expired`/`pruned` are the ones retention took first, which
    // keep the gap open until a discard. `missed` is null when no gap is known. The resume and the choice are one
    // transaction (store.resumeSubscription): a failure leaves the subscription paused and its gap intact, answered as a
    // 500 problem, never a hung request. The checks above answer early; the ownership and the app's revocation are decided
    // again inside that transaction (store.authorizeResume), so a revocation committing after them is never followed by
    // an enable. Never logs an event or a person.
    const MISSED = ['keep', 'deliver', 'discard'];
    const toggle = limits('events.subscription.toggle', change);
    for (const [action, enabled] of [['disable', false], ['enable', true]]) {
        router.post(`/api/v1/subscriptions/:id/${action}`, guard, toggle, async (req, res, next) => {
            try {
                if (enabled && await subscribeRevoked(req, res)) return;
                const missed = enabled && req.body && req.body.missed !== undefined ? req.body.missed : 'keep';
                if (!MISSED.includes(missed)) {
                    return http.sendProblem(res, 422, 'events.bad_request', { detail: 'missed is keep, deliver or discard', ctx: req.ov });
                }
                const sub = await own(req, res);
                if (!sub) return;
                if (!enabled) return res.json(subscriptionView(await store.setSubscriptionEnabled(sub.id, false)));
                const p = req.principal;
                const principal = p.kind === 'app'
                    ? { kind: 'app', consumer: p.sub, projectId: p.projectId, env: p.env, issuedAt: p.iat * 1000 }
                    : { kind: 'service', consumer: consumerOf(req) };
                let out;
                try {
                    out = await store.resumeSubscription(sub.id, missed, { principal });
                } catch (err) {
                    if (err instanceof StoreError) return http.sendProblem(res, err.status, err.code, { detail: err.message, ctx: req.ov });
                    throw err;
                }
                if (out.missed && out.missed.action === 'queued' && out.missed.events) worker?.kick();
                res.json({ ...subscriptionView(out.subscription), missed: out.missed });
            } catch (err) {
                next(err);
            }
        });
    }

    return router;
}

module.exports = { subscriptionsRouter, checkRetryPolicy };
