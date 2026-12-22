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
const { createAnalyticsCollect, SITE, INGEST_SCOPE } = require('../server/analytics-collect');

const KEY = Buffer.alloc(32, 7).toString('base64url');
const INGEST = 'http://127.0.0.1:9/api/v1/analytics/ingest';
const pause = (ms) => new Promise((ok) => setTimeout(ok, ms));

async function serve(collector) {
    const app = express();
    app.use(collector.middleware);
    app.get('/ping', (_req, res) => res.json({ ok: true }));
    app.get('/realtime/stream', (_req, res) => res.json({ stream: true }));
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

    const sse = await fetch(`${a.base}/realtime/stream`);
    await sse.text();
    await pause(50);
    await live.flush();
    assert.strictEqual(sent.length, 1, 'realtime stream produces no event');
    assert.strictEqual(live.stats().captured, 1, 'realtime stream not captured');
    await live.stop();
    a.server.close();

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
    console.log('analytics-collect: enabled posts one hashed event with the ingest token; realtime skipped; unset, missing key, missing OAuth stay inert');
})().catch((err) => { console.error(err); process.exit(1); });
