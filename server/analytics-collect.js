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
            getServiceToken: () => tokenClient.getToken({ audience: 'openvibe.network', scope: INGEST_SCOPE }),
        });
    } catch (err) {
        return disabled(log, err.message);
    }
    const middleware = (req, res, next) => (req.path === SKIP_PATH ? next() : collector(req, res, next));
    return {
        middleware, enabled: true, collector,
        flush: () => collector.flush(), stop: () => collector.stop(), stats: () => collector.stats(),
    };
}

module.exports = { createAnalyticsCollect, SITE, INGEST_SCOPE, SKIP_PATH };
