'use strict';
/**
 * Analytics P1 collector wrapper (server/analytics-collect.js, plan-analytics-1219 module 1):
 * - enabled with ingest URL + visitor key + token client: a finished request becomes one bounded event
 *   posted to the ingest endpoint with the network.analytics.ingest service token; the visitor is a
 *   salted hash (never the raw address), the account is null without an identify hook;
 * - the realtime SSE stream is skipped, like the metrics instrument;
 * - unset ingest URL: inert pass-through, nothing sent; set-but-misconfigured: warned and inert,
 *   requests still served.
 */
const assert = require('assert');
const express = require('express');
const { createAnalyticsCollect, SITE, INGEST_SCOPE, describeRequest } = require('../server/analytics-collect');
const { boot } = require('./helpers');

const KEY = Buffer.alloc(32, 7).toString('base64url');
const INGEST = 'http://127.0.0.1:9/api/v1/analytics/ingest';
const pause = (ms) => new Promise((ok) => setTimeout(ok, ms));

async function serve(collector) {
    const app = express();
    app.set('trust proxy', 'loopback');
    app.use(collector.middleware);
    app.get('/ping', (_req, res) => res.json({ ok: true }));
    app.get('/realtime/stream', (_req, res) => res.json({ stream: true }));
    app.get('/metrics', (_req, res) => res.type('text/plain').send('ok'));
    app.get('/api/health', (_req, res) => res.json({ ok: true }));
    app.get('/api/ready', (_req, res) => res.json({ ready: true }));
    const server = app.listen(0, '127.0.0.1');
    await new Promise((ok) => server.once('listening', ok));
    return { server, base: `http://127.0.0.1:${server.address().port}` };
}

(async () => {
    const sent = [];
    const tokenCalls = [];
    const tokens = { getToken: async ({ audience, scope }) => { tokenCalls.push({ audience, scope }); return 'test-token'; } };
    const fetchImpl = async (url, init) => { sent.push({ url: String(url), init }); return new Response(null, { status: 202 }); };
    const config = { analytics: { ingestUrl: INGEST, visitorKey: KEY }, oauth: { clientId: 'events', clientSecret: 'x' }, networkInternalUrl: 'http://127.0.0.1:9' };

    const live = createAnalyticsCollect({ config, tokens, fetchImpl, log: console });
    assert.strictEqual(live.enabled, true, 'collector enabled with url + key + tokens');
    const a = await serve(live);
    const ping = await fetch(`${a.base}/ping`);
    assert.strictEqual(ping.status, 200);
    await ping.text();
    await pause(50);
    await live.flush();
    assert.strictEqual(sent.length, 1, `one ingest POST, got ${sent.length}`);
    assert.strictEqual(sent[0].url, INGEST, 'posted to the configured ingest endpoint');
    assert.match(new Headers(sent[0].init.headers).get('authorization') || '', /^Bearer test-token$/, 'service token presented');
    assert.deepStrictEqual(tokenCalls, [{ audience: 'openvibe.network', scope: INGEST_SCOPE }], 'token minted for the ingest scope');
    const events = JSON.parse(sent[0].init.body).events;
    assert.strictEqual(events.length, 1);
    const ev = events[0];
    assert.strictEqual(ev.site, SITE);
    assert.strictEqual(ev.route, '/ping');
    assert.strictEqual(ev.method, 'GET');
    assert.strictEqual(ev.status, 200);
    assert.match(ev.visitor, /^[0-9a-f]{64}$/, 'visitor is a salted hash');
    assert.strictEqual(ev.account, null, 'no account without an identify hook');
    assert.ok(!JSON.stringify(ev).includes('127.0.0.1'), 'no raw address in the event');
    assert.deepStrictEqual([live.stats().captured, live.stats().delivered], [1, 1]);

    for (const skipped of ['/realtime/stream', '/realtime/stream/', '/Realtime/Stream', '/Realtime/Stream/',
        '/metrics', '/metrics/', '/METRICS', '/api/health', '/API/Health/', '/api/ready', '/api/READY/']) {
        const res = await fetch(`${a.base}${skipped}`);
        await res.text();
    }
    await pause(50);
    await live.flush();
    assert.strictEqual(sent.length, 1, 'realtime stream, metrics and health/ready probes produce no events, regardless of case or trailing slash');
    assert.strictEqual(live.stats().captured, 1, 'skipped paths not captured');
    await live.stop();
    a.server.close();

    // Behind nginx's loopback peer, the collector uses Express's verified forwarded client address,
    // so two people with the same user agent are distinct visitors and no raw address leaves.
    const forwardedSent = [];
    const forwardFetch = async (url, init) => { forwardedSent.push({ url: String(url), init }); return new Response(null, { status: 202 }); };
    const forward = createAnalyticsCollect({
        config: { analytics: { ingestUrl: INGEST, visitorKey: KEY }, oauth: { clientId: 'events', clientSecret: 'x' }, networkInternalUrl: 'http://127.0.0.1:9' },
        tokens, fetchImpl: forwardFetch, log: console,
    });
    const e = await serve(forward);
    for (const ip of ['198.51.100.10', '198.51.100.11']) {
        const r = await fetch(`${e.base}/ping`, { headers: { 'user-agent': 'SameBrowser/1.0', 'x-forwarded-for': ip } });
        await r.text();
    }
    await pause(50);
    await forward.flush();
    const forwardEvents = JSON.parse(forwardedSent[0].init.body).events;
    assert.strictEqual(forwardEvents.length, 2, 'both forwarded requests captured');
    assert.notStrictEqual(forwardEvents[0].visitor, forwardEvents[1].visitor, 'forwarded client IPs are distinct visitors behind loopback nginx');
    assert.ok(!JSON.stringify(forwardEvents).includes('198.51.100.'), 'no raw forwarded address in events');
    assert.ok(!JSON.stringify(forwardEvents).includes('127.0.0.1'), 'no socket peer address in events');
    await forward.stop();
    e.server.close();

    // Complete route template for a sub-router mounted under a static prefix; unsafe/resolved mounts and
    // non-string routes never leak user input.
    assert.deepStrictEqual(describeRequest({ route: { path: '/v1/items/:id' }, baseUrl: '/api' }), { route: '/api/v1/items/:id' });
    assert.deepStrictEqual(describeRequest({ route: { path: '/api/v1/events' }, baseUrl: '' }), { route: '/api/v1/events' });
    assert.deepStrictEqual(describeRequest({ route: { path: '/v1/items/:id' }, baseUrl: '/users/123456' }), { route: null });
    assert.strictEqual(describeRequest({ route: { path: /regex/ }, baseUrl: '' }), null);
    assert.strictEqual(describeRequest({}), null);

    const off = createAnalyticsCollect({ config: { analytics: { ingestUrl: '', visitorKey: KEY } }, tokens, fetchImpl, log: console });
    assert.strictEqual(off.enabled, false, 'unset ingest URL disables');
    const b = await serve(off);
    assert.strictEqual((await fetch(`${b.base}/ping`)).status, 200, 'inert collector still serves');
    await off.flush();
    assert.strictEqual(sent.length, 1, 'inert collector sends nothing');
    b.server.close();

    const warns = [];
    const broken = createAnalyticsCollect({
        config: { analytics: { ingestUrl: INGEST, visitorKey: '' }, oauth: { clientId: 'events', clientSecret: 'x' }, networkInternalUrl: 'http://127.0.0.1:9' },
        fetchImpl, log: { warn: (m) => warns.push(m) },
    });
    assert.strictEqual(broken.enabled, false, 'missing visitor key disables');
    assert.match(warns.join('\n'), /ANALYTICS_VISITOR_KEY/, 'disable reason is warned');
    const c = await serve(broken);
    assert.strictEqual((await fetch(`${c.base}/ping`)).status, 200, 'misconfigured collector still serves');
    c.server.close();

    const noOauthWarns = [];
    const noOauth = createAnalyticsCollect({
        config: { analytics: { ingestUrl: INGEST, visitorKey: KEY }, oauth: { clientId: 'events', clientSecret: '' }, networkInternalUrl: 'http://127.0.0.1:9' },
        fetchImpl, log: { warn: (m) => noOauthWarns.push(m) },
    });
    assert.strictEqual(noOauth.enabled, false, 'missing OAuth client secret disables the collector');
    assert.match(noOauthWarns.join('\n'), /OV_OAUTH_CLIENT_SECRET/, 'missing OAuth credentials are warned before mounting');
    const d = await serve(noOauth);
    assert.strictEqual((await fetch(`${d.base}/ping`)).status, 200, 'no-OAuth collector stays inert and serves');
    await noOauth.flush();
    assert.strictEqual(sent.length, 1, 'no-OAuth collector posts nothing');
    d.server.close();
    // Server wiring: createApp mounts the collector, probes stay skipped, and handles.close() stops it.
    const ingestCalls = [];
    const bootFetch = async (url, init = {}) => {
        const u = new URL(String(url));
        if (u.pathname === '/api/v1/analytics/ingest') {
            ingestCalls.push(JSON.parse(init.body));
            return new Response(null, { status: 202 });
        }
        if (u.pathname === '/oauth/token') {
            return new Response(JSON.stringify({ access_token: 'boot-token', token_type: 'Bearer', expires_in: 300 }), { status: 200, headers: { 'content-type': 'application/json' } });
        }
        return new Response(null, { status: 204 });
    };
    const h = await boot({
        env: {
            OV_NETWORK_INTERNAL_URL: 'http://127.0.0.1:9',
            OV_OAUTH_CLIENT_ID: 'events', OV_OAUTH_CLIENT_SECRET: 'boot-secret',
            ANALYTICS_INGEST_URL: INGEST, ANALYTICS_VISITOR_KEY: KEY,
        },
        fetchImpl: bootFetch,
    });
    try {
        assert.strictEqual(h.analyticsCollect.enabled, true, 'server start creates and mounts the enabled collector');
        const probe = await fetch(`${h.base}/api/health`);
        await probe.text();
        const page = await fetch(`${h.base}/limits.json`, { headers: { 'user-agent': 'BootTest/1.0', 'x-forwarded-for': '203.0.113.9' } });
        await page.text();
        await pause(50);
        await h.analyticsCollect.flush();
        assert.strictEqual(ingestCalls.length, 1, 'one ingest batch from the mounted collector');
        assert.strictEqual(ingestCalls[0].events.length, 1, 'health probe skipped, limits.json recorded');
        assert.strictEqual(ingestCalls[0].events[0].route, '/limits.json');
        assert.ok(!JSON.stringify(ingestCalls[0]).includes('203.0.113.9'), 'no raw forwarded IP in sent event');
        let stopped = 0;
        const origStop = h.analyticsCollect.stop;
        h.analyticsCollect.stop = async () => { stopped++; return origStop(); };
        await h.stop();
        assert.strictEqual(stopped, 1, 'handles.close() stops the analytics collector');
        h.stop = async () => {};
    } finally { await h.stop().catch(() => {}); }
    console.log('analytics-collect: enabled posts one hashed event with the ingest token; forwarded client IPs; realtime/health/metrics skipped; unset, missing key, missing OAuth stay inert; app mount and close stop tested');
})().catch((err) => { console.error(err); process.exit(1); });
