'use strict';
/**
 * Analytics P1 collector (plan-analytics-1219, module 1): one bounded event per finished request, posted
 * to Network's ingest (`network.analytics.ingest`) through the SDK collector. Off unless
 * ANALYTICS_INGEST_URL is set; a missing visitor key or service client disables it with a warning, never
 * the service (the IndexNow pattern in server/index.js). The collector hashes visitor identity itself
 * (daily-rotating salted HMAC); no raw IP or user agent enters the queue. The realtime SSE stream is
 * skipped, as the metrics instrument skips it: one event per long-lived connection says nothing.
 */
const { collect } = require('openvibe-sdk/analytics');
const { createServiceTokenClient } = require('openvibe-sdk/auth');

const SITE = 'openvibe.events';
const INGEST_SCOPE = 'network.analytics.ingest';
const SKIP_PATH = '/realtime/stream';
// Express matches routes case-insensitively with an optional trailing slash by default; normalise the
// skip set the same way so /Realtime/Stream/ cannot slip through to the collector.
const skipKey = (path) => {
    const raw = String(path || '').toLowerCase().replace(/\/+$/, '');
    return raw || '/';
};
const SKIP_PATHS = new Set([SKIP_PATH, '/metrics', '/api/health', '/api/ready'].map(skipKey));

// The analytics route is the complete Express template, not req.route.path alone when a router is
// mounted below a static prefix. Never echo a resolved baseUrl that may contain identifiers or
// user input: only combine plain static segments, otherwise keep the route's own template.
function describeRequest(req) {
    const route = req && req.route && req.route.path;
    if (typeof route !== 'string' || !route.startsWith('/') || route.length > 240) return null;
    const base = req && typeof req.baseUrl === 'string' ? req.baseUrl.replace(/\/+$/, '') : '';
    if (!base) return { route };
    if (!/^(\/[A-Za-z][A-Za-z0-9_-]{0,31})+$/.test(base) || /\d{4,}/.test(base)) return { route: null };
    return { route: route.startsWith(base + '/') || route === base ? route : `${base}${route.startsWith('/') ? '' : '/'}${route}` };
}

function disabled(log, why) {
    if (why) log.warn(`[Analytics] disabled: ${why}`);
    return {
        middleware: (_req, _res, next) => next(), enabled: false, collector: null,
        flush: async () => {}, stop: async () => {},
        stats: () => ({ captured: 0, delivered: 0, dropped: 0, failedBatches: 0, buffered: 0 }),
    };
}

function createAnalyticsCollect({ config, fetchImpl = globalThis.fetch, log = console, tokens = null } = {}) {
    const a = (config && config.analytics) || {};
    if (!a.ingestUrl) return disabled(log, null);
    const tokenClient = tokens || (config.oauth && config.oauth.clientSecret
        ? createServiceTokenClient({ network: config.networkInternalUrl, clientId: config.oauth.clientId, clientSecret: config.oauth.clientSecret, fetch: fetchImpl })
        : null);
    if (!tokenClient) return disabled(log, 'ANALYTICS_INGEST_URL is set but OV_OAUTH_CLIENT_SECRET is not');
    if (!a.visitorKey) return disabled(log, 'ANALYTICS_INGEST_URL is set but ANALYTICS_VISITOR_KEY is not');
    let collector;
    try {
        collector = collect({
            site: SITE, ingestUrl: a.ingestUrl, visitorKey: a.visitorKey, fetch: fetchImpl,
            // Behind nginx the socket peer is always loopback; Events trusts its loopback proxy and
            // app.js sets trust proxy loopback, so req.ip is the forwarded client address.
            clientIp: (req) => req && req.ip,
            describeRequest,
            getServiceToken: () => tokenClient.getToken({ audience: 'openvibe.network', scope: INGEST_SCOPE }),
        });
    } catch (err) {
        return disabled(log, err.message);
    }
    const middleware = (req, res, next) => (SKIP_PATHS.has(skipKey(req.path)) ? next() : collector(req, res, next));
    return {
        middleware, enabled: true, collector,
        flush: () => collector.flush(), stop: () => collector.stop(), stats: () => collector.stats(),
    };
}

module.exports = { createAnalyticsCollect, SITE, INGEST_SCOPE, SKIP_PATH, SKIP_PATHS, describeRequest };
