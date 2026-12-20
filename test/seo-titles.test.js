'use strict';
/**
 * Searched description (M6-1): the site description leads with the words people search for an event bus
 * (webhook delivery, signed, retried, replayable) instead of the bare network-internal phrasing, in the
 * home meta description, JSON-LD, llms.txt summary and llms-full alike; the llms-full home title matches
 * the served HTML title. The home title itself is unchanged and stays within budget with its suffix logic.
 */
delete process.env.NODE_USE_ENV_PROXY;
process.env.NO_PROXY = '127.0.0.1,localhost';
const assert = require('assert');
const http = require('http');
const express = require('express');
const { renderHome, DESCRIPTION } = require('../server/home');
const { createDiscoveryRoutes } = require('../server/discovery');

const decode = (s) => s.replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'");
const titleOf = (html) => decode((html.match(/<title>([^<]*)<\/title>/) || [])[1] || '');
const metaOf = (html, name) => decode((html.match(new RegExp(`<meta (?:name|property)="${name}" content="([^"]*)"`)) || [])[1] || '');

function get(server, path) {
    return new Promise((resolve, reject) => {
        http.get({ host: '127.0.0.1', port: server.address().port, path, agent: false }, (res) => {
            let body = '';
            res.setEncoding('utf8');
            res.on('data', (d) => { body += d; });
            res.on('end', () => resolve({ status: res.statusCode, body }));
        }).on('error', reject);
    });
}

function assertBrowserReplay(copy) {
    assert.match(copy, /Signed-out browsers need no ticket and only get public events/);
    assert.match(copy, /public replay window applies to every browser/);
    assert.match(copy, /matching personal events across retention, up to the replay limit/);
    assert.match(copy, /new signed-in EventSource with a fresh one-use ticket from OpenVibe\.Network and pass the last event ID in \?last_event_id=/);
    assert.match(copy, /On a gap, refetch current state from the owning service/);
}

(async () => {
    let failed = 0;
    const check = async (name, fn) => {
        try { await fn(); console.log(`  ✓ ${name}`); }
        catch (e) { failed++; console.log(`  ✗ ${name}\n      ${e.message}`); }
    };

    await check('the home title stays searched and within budget', () => {
        const html = String(renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats: null }));
        assert.strictEqual(titleOf(html), 'OpenVibe.Events: durable events, signed webhooks and replay');
        assert.ok(titleOf(html).length <= 60, `home title too long (${titleOf(html).length})`);
        assert.strictEqual(metaOf(html, 'og:title'), titleOf(html));
        assert.strictEqual(metaOf(html, 'twitter:title'), titleOf(html));
    });

    await check('the description leads with the searched event-bus words everywhere it is carried', async () => {
        assert.ok(DESCRIPTION.startsWith('An event bus and webhook delivery service'), DESCRIPTION.slice(0, 80));
        const html = String(renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats: null }));
        // One complete description under the cap, identical in every served copy (no clipped tail anywhere).
        assert.ok(DESCRIPTION.length <= 160, `DESCRIPTION exceeds the meta cap (${DESCRIPTION.length})`);
        assert.strictEqual(metaOf(html, 'description'), DESCRIPTION);
        assert.strictEqual(metaOf(html, 'og:description'), DESCRIPTION);
        assert.strictEqual(metaOf(html, 'twitter:description'), DESCRIPTION);
        const jsonLdDesc = (html.match(/"description":"((?:[^"\\]|\\.)*)"/) || [])[1];
        assert.ok(jsonLdDesc && JSON.parse(`"${jsonLdDesc}"`) === DESCRIPTION, `JSON-LD description equals the meta description: ${jsonLdDesc}`);

        const app = express();
        app.use(createDiscoveryRoutes({ config: { siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', baseUrl: 'https://openvibe.events' } }));
        const server = app.listen(0, '127.0.0.1');
        await new Promise((r) => server.once('listening', r));
        try {
            const llms = await get(server, '/llms.txt');
            assert.strictEqual(llms.status, 200);
            assert.ok(llms.body.includes(`> ${DESCRIPTION}`), 'llms summary is the home description verbatim');
            const full = await get(server, '/llms-full.txt');
            assert.strictEqual(full.status, 200);
            assert.ok(full.body.includes('OpenVibe.Events: durable events, signed webhooks and replay'), 'llms-full home title matches the served HTML title');
            assert.ok(full.body.includes(DESCRIPTION), 'llms-full carries the complete description');
            assert.ok(llms.body.includes('realtime stream.'), 'llms summary keeps the full final word');
            assert.ok(!full.body.includes('OpenVibe.Events home\n'), 'no bare home label remains in llms-full');
            for (const artifact of [llms, full]) {
                assertBrowserReplay(artifact.body);
                assert.match(artifact.body, /Last-Event-ID/);
                assert.match(artifact.body, /with the read grant can also pull/);
                assert.match(artifact.body, /a permanent failure is dead at once/);
                assert.match(artifact.body, /an at-most-once event type is never retried/);
            }
        } finally { server.close(); }
    });

    await check('the summary separates the three delivery modes and their gates', () => {
        assert.ok(DESCRIPTION.includes('signed webhooks for subscribers'), 'webhooks are named for subscribers');
        assert.ok(DESCRIPTION.includes('grant-gated cursor pulls'), 'pull is grant-gated, not anyone-can-pull');
        assert.ok(!DESCRIPTION.includes('anyone can pull'), 'summary does not promise open pull');
        assert.ok(DESCRIPTION.includes('replay on the realtime stream'), 'realtime replay is described separately');
    });

    await check('the FAQ and per-event JSON-LD say signed, retried webhooks and separate pull/replay', () => {
        const last = Date.parse('2026-10-29T09:41:00Z');
        const stats = {
            day: 1, week: 1, types: 1, services: [{ ns: 'live', n: 1 }], subscriptions: 0, consumers: 0,
            delivered: 0, dead: 0, measuredAt: last,
            public: [{ type: 'live.stream.started', n: 1, last }],
        };
        const html = String(renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats }));
        assert.ok(html.includes('Services and apps with the read grant can also pull'), 'FAQ gates pull by the read grant');
        assert.ok(!html.includes('anyone can also pull'), 'FAQ no longer promises open pull');
        assert.ok(!html.includes('any reader can'), 'no copy claims any reader can pull');
        assert.ok(html.includes('permanent failure'), 'FAQ names permanent failures');
        assert.ok(html.includes('never retried'), 'FAQ says permanent/at-most-once failures are never retried');
        const document = require('linkedom').parseHTML(html).document;
        assertBrowserReplay(document.querySelector('#faq').textContent);
        assertBrowserReplay(document.querySelector('#h-features').closest('section').textContent);
        const graph = JSON.parse(document.querySelector('script[type="application/ld+json"]').textContent)['@graph'];
        const faq = graph.find(node => node['@type'] === 'FAQPage').mainEntity;
        assertBrowserReplay(faq.find(item => item.name === 'Can a browser listen?').acceptedAnswer.text);
        assert.match(document.querySelector('#howto').textContent, /retried under the default policy[^.]*a permanent failure is dead at once/);
        assert.ok(html.includes('authorized service or app can pull'), 'per-event JSON-LD gates pull by authorization');
    });

    await check('descriptor and legal copy separate webhook, pull and SSE modes', () => {
        const fs = require('fs');
        const path = require('path');
        const descriptor = require('../server/agent-descriptor')({ siteUrl: 'https://openvibe.events', baseUrl: 'https://openvibe.events' });
        assert.ok(descriptor.purpose.includes('read grant'), 'descriptor gates pull by the read grant');
        assert.ok(descriptor.purpose.includes('permanent failures are not retried'), 'descriptor qualifies retries by policy');
        assert.ok(!descriptor.purpose.includes('every subscriber gets it signed, retried and replayable'), 'descriptor no longer conflates the modes');
        const appSrc = fs.readFileSync(path.join(__dirname, '..', 'server', 'app.js'), 'utf8');
        assert.ok(appSrc.includes('with the read grant'), 'legal what gates pull by the read grant');
        assert.ok(!appSrc.includes('every subscriber gets it, signed, retried and replayable'), 'legal what no longer conflates the modes');
    });

    if (failed) { console.log(`\n${failed} failed`); process.exit(1); }
    console.log('\nall passed');
})().catch((e) => { console.error(e); process.exit(1); });
