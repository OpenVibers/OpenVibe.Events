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
        const desc = metaOf(html, 'description');
        assert.ok(desc.startsWith('An event bus and webhook delivery service'), desc);
        assert.ok(desc.length <= 160, `home description too long (${desc.length})`);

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
            assert.ok(!full.body.includes('OpenVibe.Events home\n'), 'no bare home label remains in llms-full');
        } finally { server.close(); }
    });

    if (failed) { console.log(`\n${failed} failed`); process.exit(1); }
    console.log('\nall passed');
})().catch((e) => { console.error(e); process.exit(1); });
