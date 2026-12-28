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
const { boot, userToken, serviceToken } = require('./helpers');

const KEY = Buffer.alloc(32, 7).toString('base64url');
const INGEST = 'http://127.0.0.1:9/api/v1/analytics/ingest';

/**
 * The number of responses `server` has finished, and a wait for the n-th. Its 'finish' listener is added after
 * Express's own request handler, so the collector's listener (installed synchronously as the request enters the
 * stack) has always captured the request before this resolves: no sleep, no polling.
 */
function finishes(server) {
    let done = 0;
    const waiting = [];
    server.on('request', (_req, res) => res.once('finish', () => {
        done++;
        for (let i = waiting.length - 1; i >= 0; i--) if (done >= waiting[i].n) waiting.splice(i, 1)[0].ok();
    }));
    return (n) => (done >= n ? Promise.resolve() : new Promise((ok) => waiting.push({ n, ok })));
}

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
    return { server, finished: finishes(server), base: `http://127.0.0.1:${server.address().port}` };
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
    await a.finished(1);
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
    await a.finished(12);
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
    await e.finished(2);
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
    // Server wiring (the real createApp from server/index.js): the collector is mounted before the SSO router, so the
    // requests /auth finishes itself are counted like any other: /auth/navbar-token's 401 for a signed-out visitor,
    // its 200 for a signed-in one, its 403 for another site. Refused API calls count too. No credential (the cookie,
    // the token the 200 hands back, a caller's bearer), raw address or resolved id reaches the ingest body; DNT/GPC
    // clears visitor, session and referrer; account stays null (no identify hook). A failed upload is counted as
    // dropped and changes no response; a request after stop is still served and not captured.
    const ingestCalls = [];
    let ingestStatus = 202;
    const bootFetch = async (url, init = {}) => {
        const u = new URL(String(url));
        if (u.pathname === '/api/v1/analytics/ingest') {
            ingestCalls.push({ body: JSON.parse(init.body), authorization: new Headers(init.headers).get('authorization') });
            return new Response(null, { status: ingestStatus });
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
    const finished = finishes(h.server);
    const get = async (path, headers = {}) => {
        const res = await fetch(`${h.base}${path}`, { headers: { 'user-agent': 'BootTest/1.0', ...headers } });
        return { status: res.status, text: await res.text() };
    };
    try {
        assert.strictEqual(h.analyticsCollect.enabled, true, 'server start creates and mounts the enabled collector');
        const at = userToken();
        const bearer = serviceToken('live', ['events.read'], { aud: 'openvibe.live' });
        assert.strictEqual((await get('/api/health')).status, 200);
        assert.strictEqual((await get('/limits.json', { 'x-forwarded-for': '203.0.113.9' })).status, 200);
        const signedOut = await get('/auth/navbar-token', { 'sec-fetch-site': 'same-origin', 'x-forwarded-for': '203.0.113.10' });
        assert.strictEqual(signedOut.status, 401, 'signed-out navbar-token is refused');
        const signedIn = await get('/auth/navbar-token', {
            cookie: `ov_token=${at}`, 'sec-fetch-site': 'same-origin', 'x-forwarded-for': '203.0.113.11', referer: 'https://ref.example/page?q=1',
        });
        assert.strictEqual(signedIn.status, 200, 'signed-in navbar-token answers');
        assert.ok(signedIn.text.includes(at), 'the 200 hands the access token back to the page');
        assert.strictEqual((await get('/auth/navbar-token', { cookie: `ov_token=${at}`, 'sec-fetch-site': 'cross-site' })).status, 403);
        const dnt = await get('/auth/navbar-token', { cookie: `ov_token=${at}`, 'sec-fetch-site': 'same-origin', dnt: '1', referer: 'https://ref.example/' });
        assert.strictEqual(dnt.status, 200);
        assert.strictEqual((await get('/api/v1/events/evt_resolvedid42', { authorization: `Bearer ${bearer}` })).status, 401, 'a wrong-audience service bearer is refused');
        await finished(7);
        await h.analyticsCollect.flush();
        assert.strictEqual(ingestCalls.length, 1, 'one ingest batch from the mounted collector');
        assert.strictEqual(ingestCalls[0].authorization, 'Bearer boot-token', "only Events' own service token submits the batch");
        const evs = ingestCalls[0].body.events;
        assert.deepStrictEqual(evs.map((ev) => [ev.route, ev.status]), [
            ['/limits.json', 200],
            ['/auth/navbar-token', 401],
            ['/auth/navbar-token', 200],
            ['/auth/navbar-token', 403],
            ['/auth/navbar-token', 200],
            ['/api/v1/events/:id', 401],
        ], 'health probe skipped; every finished /auth request and the refused API call counted with route template and status');
        assert.ok(evs.every((ev) => ev.site === SITE && ev.account === null), 'site is events, account null without an identify hook');
        assert.strictEqual(evs[2].referrer_host, 'ref.example', 'referrer kept as a host only');
        assert.match(evs[2].visitor, /^[0-9a-f]{64}$/, 'signed-in visitor is a salted hash');
        assert.deepStrictEqual([evs[4].anonymous, evs[4].visitor, evs[4].session, evs[4].referrer_host], [true, null, null, null], 'DNT clears visitor, session and referrer');
        const body = JSON.stringify(ingestCalls[0].body);
        for (const secret of [at, bearer, 'ov_token', 'boot-secret', '203.0.113.', '127.0.0.1', 'evt_resolvedid42']) {
            assert.ok(!body.includes(secret), `no credential, raw address or resolved id in the ingest body (${secret.slice(0, 12)})`);
        }
        assert.deepStrictEqual([h.analyticsCollect.stats().captured, h.analyticsCollect.stats().delivered], [6, 6]);

        // A failed upload is counted as dropped and a failed batch; the person's response does not change.
        ingestStatus = 500;
        assert.strictEqual((await get('/auth/navbar-token', { 'sec-fetch-site': 'same-origin' })).status, 401, 'a failing ingest changes no response');
        await finished(8);
        await h.analyticsCollect.flush();
        assert.strictEqual(ingestCalls.length, 2, 'the failing batch was attempted once');
        const failed = h.analyticsCollect.stats();
        assert.deepStrictEqual([failed.captured, failed.delivered, failed.dropped, failed.failedBatches, failed.buffered], [7, 6, 1, 1, 0], 'the failed upload is dropped, not delivered');

        // After stop, a request is still served and is not captured or sent.
        ingestStatus = 202;
        await h.analyticsCollect.stop();
        assert.strictEqual((await get('/auth/navbar-token', { 'sec-fetch-site': 'same-origin' })).status, 401, 'served after stop');
        await finished(9);
        await h.analyticsCollect.flush();
        assert.strictEqual(h.analyticsCollect.stats().captured, 7, 'a request finished after stop is ignored');
        assert.strictEqual(ingestCalls.length, 2, 'nothing sent after stop');

        let stopped = 0;
        const origStop = h.analyticsCollect.stop;
        h.analyticsCollect.stop = async () => { stopped++; return origStop(); };
        await h.stop();
        assert.strictEqual(stopped, 1, 'handles.close() stops the analytics collector');
        h.stop = async () => {};
    } finally { await h.stop().catch(() => {}); }
    console.log('analytics-collect: enabled posts one hashed event with the ingest token; forwarded client IPs; realtime/health/metrics skipped; unset, missing key, missing OAuth stay inert; mounted before /auth so SSO responses count without credentials; refused calls, DNT, failed upload and stop tested');
})().catch((err) => { console.error(err); process.exit(1); });
