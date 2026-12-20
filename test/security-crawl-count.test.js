'use strict';
/**
 * The crawler counts the requests it made and the ones that never reached the app, and the test that uses it
 * says every path was asked as every person and every request got an answer that could be read. This file
 * proves the second half on its own: a request that never reached the app is not coverage, so a dead port
 * cannot pass the security suite as if the app had answered - and an answer that could not be read is not
 * coverage either.
 *
 * The cases are told apart on a server of its own: an ordinary answer, a stream the crawler cuts on purpose
 * (the sampling it does every time), a stream whose reader fails at once, an answer that never comes, a
 * refused write, and the one public redirect (308) this service answers - whose status and headers must be
 * readable, or the crawler cannot see it and the leak check cannot read it.
 *
 *   node test/security-crawl-count.test.js
 */
const assert = require('assert');
const nodeHttp = require('http');
const { suite } = require('./helpers');
const crawler = require('./security-crawl');

const t = suite('security-crawl-count');

/** A server that answers in every way the crawler must tell apart. */
async function startServer() {
    const server = nodeHttp.createServer((req, res) => {
        const p = String(req.url).split('?')[0];
        if (p === '/ok') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ordinary answer'); return; }
        if (p === '/open-stream') {
            res.writeHead(200, { 'content-type': 'text/event-stream' });
            res.write('data: one\n\n');                 // it never ends: the crawler cuts it
            return;
        }
        if (p === '/unreadable') {
            // the length promises more than the body carries, and the connection dies: the reader fails
            res.writeHead(200, { 'content-type': 'text/event-stream', 'content-length': '100' });
            res.write('data: one\n\n');
            setTimeout(() => res.socket.destroy(), 20);  // the reader fails before any cut of ours
            return;
        }
        if (p === '/redirect') { res.writeHead(308, { location: '/ok' }); res.end('moved'); return; }
        if (p === '/redirect-nowhere') { res.writeHead(302, { 'content-type': 'text/plain' }); res.end('moved'); return; }
        if (p === '/headers-only') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end(); return; }
        if (p === '/no-content') { res.writeHead(204); res.end(); return; }
        if (p === '/status-only') { res.writeHead(200); res.end(); return; }   // the release metrics collector's own answer
        if (p === '/empty-stream') { res.writeHead(200, { 'content-type': 'text/event-stream' }); res.end(); return; }
        if (p === '/hang-stream') { res.writeHead(200, { 'content-type': 'text/event-stream' }); res.flushHeaders(); return; }
        if (p === '/quiet-stream') { res.writeHead(200, { 'content-type': 'text/event-stream' }); res.flushHeaders(); return; }   // headers only, no event
        if (p === '/hang') return;                        // it never answers
        res.writeHead(404, { 'content-type': 'text/plain' }); res.end('no');
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    return server;
}

const stopServer = (server) => new Promise((r) => { server.closeAllConnections?.(); server.close(r); });

t('a request that never reached the app is not coverage', async () => {
    const r = await crawler.crawl('http://127.0.0.1:1', ['/api/v1/thing'], { anonymous: {} }, () => ({}));
    assert.equal(r.asked, 1, 'the request was asked');
    assert.equal(r.answered, 0, 'nothing came back');
    assert.equal(r.missed.length, 1, 'it is listed as missed');
});

t('a refused write is not coverage either', async () => {
    const r = await crawler.crawl('http://127.0.0.1:1', ['/api/v1/thing'], { anonymous: {} }, () => ({}), { method: 'POST', body: '{}' });
    assert.equal(r.asked, 1, 'the write was asked');
    assert.equal(r.answered, 0, 'nothing came back');
    assert.deepStrictEqual(r.missed, ['anonymous POST /api/v1/thing'], 'it is listed as missed');
    const one = await crawler.hit('http://127.0.0.1:1', 'POST', '/api/v1/thing', { body: '{}' });
    assert.equal(one.how, 'refused', 'the request never reached the app');
    assert.equal(one.status, 0);
});

t('only an answer that was read is coverage', async () => {
    const server = await startServer();
    const base = `http://127.0.0.1:${server.address().port}`;
    try {
        const paths = ['/ok', '/open-stream', '/unreadable', '/redirect', '/headers-only', '/empty-stream', '/redirect-nowhere'];
        const r = await crawler.crawl(base, paths, { anonymous: {} }, () => ({}), { streamMs: 300, timeoutMs: 5000 });
        assert.equal(r.asked, paths.length, 'every path was asked');
        assert.equal(r.answered, 3, 'the ordinary answer, the stream we cut and the redirect were read');
        assert.deepStrictEqual([...r.missed].sort(), ['anonymous GET /unreadable', 'anonymous GET /headers-only', 'anonymous GET /empty-stream', 'anonymous GET /redirect-nowhere'].sort(),
            'every answer that could not be read is missed');
        assert.equal(r.redirects['anonymous GET /redirect'], '/ok', 'the crawler saw where the redirect points');
        assert.equal(r.byPath['anonymous GET /ok'], 200);
        assert.equal(r.byPath['anonymous GET /redirect'], 308, 'the redirect is an answer');
        // The answer that never comes: asked, never answered, listed as missed.
        const late = await crawler.crawl(base, ['/hang'], { anonymous: {} }, () => ({}), { timeoutMs: 500 });
        assert.equal(late.asked, 1, 'the request was asked');
        assert.equal(late.answered, 0, 'nothing came back in time');
        assert.deepStrictEqual(late.missed, ['anonymous GET /hang'], 'it is listed as missed');
    } finally {
        await stopServer(server);
    }
});

t('an answer the crawler cannot read is not an answer', async () => {
    const server = await startServer();
    const base = `http://127.0.0.1:${server.address().port}`;
    try {
        const headersOnly = await crawler.hit(base, 'GET', '/headers-only');
        assert.equal(headersOnly.how, 'unreadable', 'headers only: there was no body to read');
        const noContent = await crawler.hit(base, 'GET', '/no-content');
        assert.equal(noContent.how, 'read', 'a 204 says there is no body to read');
        const statusOnly = await crawler.hit(base, 'GET', '/status-only');
        assert.equal(statusOnly.how, 'read', 'a route that answers with its status only announces no body');
        const emptyStream = await crawler.hit(base, 'GET', '/empty-stream');
        assert.equal(emptyStream.how, 'unreadable', 'an empty stream is not a sampled one');
        const noTarget = await crawler.hit(base, 'GET', '/redirect-nowhere');
        assert.equal(noTarget.how, 'unreadable', 'a redirect without a location cannot be followed');
        const slow = await crawler.hit(base, 'GET', '/hang-stream', { streamMs: 5000, timeoutMs: 300 });
        assert.equal(slow.how, 'timeout', 'a stream that runs out of time is a timeout, not a sample');
        const quiet = await crawler.hit(base, 'GET', '/quiet-stream', { streamMs: 300 });
        assert.equal(quiet.how, 'unreadable', 'a stream with headers only carried nothing, so there was nothing to sample');
    } finally {
        await stopServer(server);
    }
});

t('the crawler tells a sampled stream from an unreadable one', async () => {
    const server = await startServer();
    const base = `http://127.0.0.1:${server.address().port}`;
    try {
        const ok = await crawler.hit(base, 'GET', '/ok');
        assert.equal(ok.how, 'read');
        assert.equal(ok.status, 200);
        assert.equal(ok.text, 'ordinary answer');

        const sampled = await crawler.hit(base, 'GET', '/open-stream', { streamMs: 300 });
        assert.equal(sampled.how, 'sampled', 'we cut it on purpose');
        assert.equal(sampled.status, 200);

        const broken = await crawler.hit(base, 'GET', '/unreadable', { streamMs: 900 });
        assert.equal(broken.how, 'unreadable', 'the reader failed before we chose to stop');
        assert.equal(broken.status, 200, 'the app answered, but the answer could not be read');

        const late = await crawler.hit(base, 'GET', '/hang', { timeoutMs: 200 });
        assert.equal(late.how, 'timeout', 'the answer did not come back in time');
        assert.equal(late.status, 0);

        const moved = await crawler.hit(base, 'GET', '/redirect');
        assert.equal(moved.how, 'read', 'a redirect is an answer that can be read');
        assert.equal(moved.status, 308);
        assert.equal(moved.headers.get('location'), '/ok', 'the crawler can see where it points');
    } finally {
        await stopServer(server);
    }
});

t('a Location that points off-site is not ours, however it is written', async () => {
    const net = 'https://openvibe.network';
    assert.ok(crawler.localLocation('/openapi.json', net), 'our own path is ours');
    assert.ok(crawler.localLocation('https://openvibe.network/x', net), 'the network address is ours');
    assert.ok(crawler.localLocation('https://openvibe.network', net), 'and the network itself');
    // The case the guard used to accept: a protocol-relative Location is another host, and a browser follows it.
    assert.ok(!crawler.localLocation('//external.example/x', net), 'a protocol-relative Location is not ours');
    assert.ok(!crawler.localLocation('/\\external.example', net), 'and one with a backslash is not either');
    assert.ok(!crawler.localLocation('https://external.example/x', net), 'an outside address is not ours');
    assert.ok(!crawler.localLocation('http://openvibe.network/x', net), 'and the same host over another scheme is not');
});

t.run();
