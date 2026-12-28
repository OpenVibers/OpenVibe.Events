'use strict';
/** Express app: request context, the v1 API, the realtime gateway, health/readiness, metrics. */
const path = require('path');
const express = require('express');
const { instrument } = require('openvibe-shared/metrics');
const { createReadiness } = require('openvibe-shared/ready');
const { createRelease } = require('openvibe-shared/release');
const { http } = require('openvibe-contracts');
const { publishRouter } = require('./api/publish');
const { subscriptionsRouter } = require('./api/subscriptions');
const { readRouter } = require('./api/read');
const { policiesRouter } = require('./api/policies');
const { placementRouter } = require('./api/placement');
const { resourcesRouter } = require('./api/resources');
const { resourceControlRouter } = require('./api/resource-control');
const { mountLimits } = require('./limits');
const { createLimits } = require('./actor-limits');
const { renderHome, renderUpdates, renderNotFound, HOME_CSP } = require('./home');
const { createHomeStats } = require('./home-stats');
const appIcon = require('openvibe-shared/app-icon');
const { createDiscoveryRoutes } = require('./discovery');
const { linkHeaderTags } = require('openvibe-shared/agent-layer');
const openapi = require('./openapi');
const ovServe = require('openvibe-shared/serve');
const pkg = require('../package.json');

function createApp({ config, store, auth, keys, worker, realtime, metrics, dnsLookup, clock, log = console, valkey = null, policies = null, planner = null, carriers = null, indexnow = null, accountData = null, accountSend = null, analyticsCollect = null }) {
    const app = express();
    // Analytics P1: one bounded event per finished request (off without ANALYTICS_INGEST_URL). First, before the SSO
    // router: a request /auth answers (/auth/navbar-token's 401 or 200, the sign-in redirects) never reaches a later mount.
    if (analyticsCollect) app.use(analyticsCollect.middleware);
    app.use('/auth', require('./web-sso').webSso({ config, log }));
    app.disable('x-powered-by');
    app.set('trust proxy', 'loopback');
    const release = createRelease({ service: 'events', root: path.join(__dirname, '..') });
    // HTTP golden signals by route template + GET /metrics (direct loopback callers only). An SSE
    // connection is a session, not a request, so it is counted by events_realtime_connections instead.
    const instrumented = instrument(app, { service: 'events', release: release.release, registry: metrics && metrics.registry, skip: (req) => req.path === '/realtime/stream' });
    app.use(require('openvibe-sdk/service').telemetryMiddleware);   // request telemetry: a no-op until server/index.js calls telemetry.init()
    app.use(http.middleware());
    // GET /release.json (ADR-016) and POST /release-metrics (open tabs' update reports into /metrics).
    release.mount(app, { registry: instrumented.registry });
    // GET /limits.json: the developer limits enforced here, from config (WS-N task 7; Codes renders them).
    mountLimits(app, config, { rateLimits: () => (limits && limits.registered ? limits.registered() : []) });
    app.use((req, res, next) => {
        res.setHeader('X-Content-Type-Options', 'nosniff');
        next();
    });

    // The product home's own browser files (the OpenVibe Frame, openvibe-shared/serve) under
    // content-addressed /shared/* URLs, from this repo's pinned openvibe-shared. Mounted before the
    // routers and outside the per-actor limiter: it is static and unauthenticated.
    app.use('/shared', ovServe.handler());
    // Terms, Privacy and DMCA in this site's own words (openvibe-shared/legal, profile 'service'; 11-03: the footer's
    // legal links answered 404 here). The facts must match the code: change both together.
    const legal = require('openvibe-shared/legal');
    // Shared's legal template starts the navbar without links, so /terms and /privacy showed its fallback
    // (Home, My Account, Themes) instead of Events' own pages. Add Events' list to that init call.
    const navLinks = JSON.stringify(require('./home').NAV_LINKS);
    app.get(legal.PATHS, (req, res, next) => {
        const send = res.send.bind(res);
        res.send = (body) => send(String(body).replace('try{OpenVibeNavbar.init({service:', `try{OpenVibeNavbar.init({links:${navLinks},service:`));
        next();
    }, legal.handler({
        "host": "openvibe.events",
        "name": "OpenVibe.Events",
        "id": "events",
        "service": "events",
        "profile": "service",
        "what": "Publish an event once: signed webhooks for subscribers, a cursor pull API for services and apps with the read grant, dead letters, and authorized realtime streams for browsers.",
        "makes": [
                "your topics, subscriptions and webhook endpoints",
                "the events you publish, kept so subscribers can replay them"
        ],
        "fetches": true
    }));

    // The account export/deletion consumer (ADR-033, ./account-data.js): the two account topics, signed and loopback
    // only. No body parser before it: the v2 signature covers the raw body.
    if (accountData) app.post('/internal/events', accountData.consumer({ secrets: [config.accountData.secret].filter((s) => s.length >= 32), send: accountSend }));

    // Realtime first: it answers CORS preflights and must not go through the JSON body parser.
    app.options('/realtime/stream', realtime.cors);
    app.get('/realtime/stream', realtime.cors, realtime.handler);

    // GitHub webhooks in (AL5: server/github.js): raw body (the HMAC covers it), mounted before the JSON
    // parser. Off (404) without EVENTS_GITHUB_WEBHOOK_SECRET.
    {
        const { createGithubIngress } = require('./github');
        const ingress = createGithubIngress({ config, store, log });
        app.post('/api/v1/in/github', ingress.raw, ingress.handler);
    }

    // The agent task bridge (server/agents-bridge.js, agent plan section 19): MCP worker tools at
    // /mcp/agents (its own JSON parser; stateless POSTs, so a pull needs no session) and the
    // orchestrator's enqueue side under /internal/agent-tasks. Mounted before the /api parser.
    {
        const { createAgentsBridge } = require('./agents-bridge');
        const agentsBridge = createAgentsBridge({ config, store, auth, clock, log });
        app.get('/.well-known/oauth-protected-resource', agentsBridge.resourceMetadata);
        app.get('/.well-known/oauth-protected-resource/mcp/agents', agentsBridge.resourceMetadata);
        app.use('/mcp/agents', agentsBridge.mcpRouter);
        app.use('/internal/agent-tasks', agentsBridge.enqueueRouter);
    }

    app.use('/api', express.json({ limit: '2mb', type: ['application/json', 'application/*+json'] }));

    app.get('/api/health', (_req, res) => {
        res.json({ status: 'ok', service: 'openvibe-events', version: pkg.version });
    });

    // Readiness (openvibe-shared/ready): 503 only when a required check fails. A DLQ past
    // EVENTS_DLQ_DEGRADED_AT degrades the service (still ready: new events are accepted and delivered).
    const checks = [
        // A real round trip that names the store (postgresql / pglite).
        { name: 'db', required: true, check: async () => { const r = await store.db.ready(); return r.ok ? { ok: true, detail: r.detail } : r.error; } },
        { name: 'valkey', required: false, check: async () => (valkey ? valkey.ready() : { skipped: 'VALKEY_URL not set: per-actor limits count in this process only' }) },
        { name: 'network_jwks', required: true, check: () => keys.loaded() || 'Network signing key not loaded yet' },
    ];
    if (config.worker.enabled) checks.push({ name: 'delivery_worker', required: true, check: () => worker.running() || 'delivery worker is not running' });
    checks.push({
        name: 'dlq', required: false, check: async () => {
            const depth = (await store.deliveryCounts()).dead;
            return depth > config.dlqDegradedAt
                ? { ok: false, error: `${depth} dead deliveries (threshold ${config.dlqDegradedAt})`, detail: { depth, threshold: config.dlqDegradedAt } }
                : { ok: true, detail: { depth, threshold: config.dlqDegradedAt } };
        },
    });
    checks.push({
        name: 'service_subscriptions', required: false, check: async () => {
            const subscriptions = await store.failingServiceSubscriptions();
            if (!subscriptions.length) return { ok: true, detail: { subscriptions: [] } };
            const listed = subscriptions.map((s) => `${s.id} (owner ${s.owner}, last status ${s.last_status})`).join('; ');
            const n = subscriptions.length;
            return {
                ok: false,
                error: `${n} service subscription${n === 1 ? '' : 's'} with only 4xx deliveries for 24h: ${listed}`,
                detail: { subscriptions },
            };
        },
    });
    const readiness = createReadiness({
        service: 'events', release: release.release, checks,
        details: async (body) => {
            const dbOk = body.checks.db.status === 'ok';
            const snapshot = dbOk ? await store.deliveryCountSnapshot() : null;
            return {
                latest_seq: dbOk ? await store.lastSeq() : null,
                deliveries: snapshot?.counts ?? null,
                deliveries_approximate: snapshot ? (snapshot.deliveredApproximate ? ['delivered'] : []) : null,
                worker: { enabled: config.worker.enabled, ...worker.stats() },
                realtime_connections: realtime.count(),
            };
        },
    });
    app.get('/api/ready', readiness.handler);
    // GET /openapi.json: the public OpenAPI 3.1 document (server/openapi.js); /api/v1/openapi.json redirects here.
    openapi.mount(app);

    // One per-actor limiter for the capability routes below (server/actor-limits.js); health, ready,
    // release.json, limits.json, metrics and the realtime stream above are never limited.
    const limits = createLimits({ config, clock, metrics, log, valkey });
    app.use(publishRouter({ config, store, auth, worker, realtime, limits, fabric: carriers }));
    app.use(subscriptionsRouter({ config, store, auth, dnsLookup, limits, worker }));
    app.use(readRouter({ store, auth, worker, limits }));
    if (policies) app.use(policiesRouter({ policies, auth, limits }));
    if (planner) app.use(placementRouter({ planner, policies, auth, limits, store }));
    // The authority resource index (ADR-048, capability events.resource.read): the subscriptions Events owns,
    // for OpenVibe.Services' fan-out. First-party like the routes above; no per-actor limit of its own.
    app.use(resourcesRouter({ store, auth }));
    // The control API (ADR-048, plan T13 step 10): OpenVibe.Services suspends or resumes a person's subscription.
    app.use(resourceControlRouter({ store, auth, now: () => (clock ? clock.now() : Date.now()) }));

    // Discovery for the product domain (openvibe.events): robots.txt, sitemap.xml, llms.txt, llms-full.txt.
    app.use(createDiscoveryRoutes({ config, releaseLastmod: release.full().released_at === release.full().booted_at ? undefined : release.full().released_at }));

    // GET /<key>.txt — the IndexNow key file, mounted only when a key is configured (openvibe-shared/indexnow,
    // from INDEXNOW_KEY in server/index.js). It answers its own path and passes everything else on.
    if (indexnow && indexnow.enabled) app.use(indexnow.keyFile);

    // GET / on the product domain: the server-rendered home page (server/home.js, openvibe.events) for browsers,
    // crawlers and plain fetchers (`*/*`, no Accept, or any non-text Accept); the text/plain API index only when
    // the caller asks for it (`Accept: text/plain` or ?format=text). Vary: Accept so a shared cache never serves
    // one to the other. The home carries its own CSP (HOME_CSP); the only global security header is
    // X-Content-Type-Options above, kept on every route.
    // GET /updates: what shipped on this site (the shared update log), for browsers; the vhost passes GET through.
    app.get('/updates', (req, res) => {
        res.type('html').set('Content-Security-Policy', HOME_CSP).set('Cache-Control', 'public, max-age=300')
            .set('Link', linkHeaderTags(`${config.siteUrl}/updates`, '/llms.txt').header)
            .send(renderUpdates({ siteUrl: config.siteUrl }));
    });

    // The home's live sections: counts and names from this service's own tables, kept five minutes (server/home-stats.js).
    const homeStats = createHomeStats({ store, now: () => (clock ? clock.now() : Date.now()), log });
    // The agent layer (openvibe-shared/agent-layer): /.well-known/agent.json and mcp.json, and the Markdown twins
    // of the two public pages. Entered only for the manifest/MCP paths exactly (the rest of /.well-known/ belongs
    // to the app) and a twin request — a `.md` path, ?format=markdown or an explicit text/markdown preference —
    // because the layer renders pages signed out and /updates already answers browsers itself. It sits in front
    // of the home route so /index.md is not read as a missing page, and the pages name their own twins in the
    // head (server/home.js).
    {
        const agentRouter = express.Router();
        require('openvibe-shared/agent-layer').mount(agentRouter, {
            descriptor: require('./agent-descriptor')(config),
            render: require('./agent-pages').createAgentPages({ config, homeStats }).renderPublicPage,
        });
        app.use((req, res, next) => {
            const p = String(req.path || '');
            const agentPath = p === '/.well-known/agent.json' || p === '/.well-known/mcp.json' || p === '/.well-known/mcp';
            if (agentPath) return agentRouter(req, res, next);
            if (p.endsWith('.md') || (req.query && req.query.format === 'markdown')
                || req.accepts(['html', 'text/markdown']) === 'text/markdown') return agentRouter(req, res, next);
            return next();
        });
    }
    app.get('/', async (req, res, next) => {
        res.vary('Accept');
        const wantsText = req.query.format === 'text' || req.accepts(['text/html', 'text/plain']) === 'text/plain';
        if (!wantsText) {
            try {
                const stats = await homeStats.read();
                return res.type('html')
                    .set('Content-Security-Policy', HOME_CSP)
                    // private: Cloudflare caches by URL and ignores Vary: Accept, so a shared copy could reach an API client.
                    .set('Cache-Control', 'private, max-age=300')
                    .set('Link', linkHeaderTags(`${config.siteUrl}/`, '/llms.txt').header)
                    .send(renderHome({ siteUrl: config.siteUrl, apiUrl: config.baseUrl, stats }));
            } catch (e) { return next(e); }
        }
        // The explicit text variant is never shared-cached either (Cloudflare ignores Vary): HTML is the cached page.
        res.type('text/plain').set('Cache-Control', 'private, no-store').send([
            'OpenVibe.Events: durable events, subscriptions, signed delivery, dead letters and replay.',
            '',
            'POST /api/v1/events              publish (service token, events.event.publish; app token, events.app.publish)',
            'GET  /api/v1/events              pull with a cursor (events.event.read; app token, events.app.read)',
            '     /api/v1/subscriptions       webhook subscriptions (events.subscription.manage; app token, events.app.subscribe)',
            '     /api/v1/deliveries          DLQ inspect and replay (events.delivery.admin)',
            'GET  /realtime/stream?topics=... server-sent events for browsers',
            'GET  /api/health, /api/ready, /release.json, /limits.json',
            '',
            'Source: https://github.com/OpenVibers/OpenVibe.Events',
            '',
        ].join('\n'));
    });

    // Browsers ask for /favicon.ico on their own: the app icon, as SVG.
    app.get('/favicon.ico', (req, res) => res.type('image/svg+xml').set('Cache-Control', 'public, max-age=86400').send(appIcon.favicon({ site: 'events' })));

    // A browser asking for a page that is not here gets a page; an API client the problem document.
    app.use((req, res) => {
        if (req.method === 'GET' && !req.path.startsWith('/api/') && req.accepts(['application/json', 'text/html']) === 'text/html') {
            return res.status(404).type('html').set('Content-Security-Policy', HOME_CSP).set('Cache-Control', 'no-store')
                .set('X-Robots-Tag', 'noindex').send(renderNotFound({ siteUrl: config.siteUrl }));
        }
        return http.sendProblem(res, 404, 'events.not_found', { detail: `no route ${req.method} ${req.path}`, ctx: req.ov });
    });

    // eslint-disable-next-line no-unused-vars
    app.use((err, req, res, _next) => {
        if (err.type === 'entity.parse.failed') return http.sendProblem(res, 400, 'events.bad_json', { detail: 'request body is not valid JSON', ctx: req.ov });
        if (err.type === 'entity.too.large') return http.sendProblem(res, 413, 'events.batch_too_large', { detail: 'request body too large', ctx: req.ov });
        log.error(`[app] ${req.method} ${req.path}: ${err.stack || err}`);
        if (res.headersSent) return res.end();
        return http.sendProblem(res, 500, 'events.internal', { detail: 'internal error', ctx: req.ov });
    });

    return app;
}

module.exports = { createApp };
