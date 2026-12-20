'use strict';
/**
 * The crawler behind the security suite asks a fixed number of requests at a time, and that number is
 * written next to the code that runs it (CRAWL_CONCURRENCY in test/security-crawl.js). This file measures
 * the requests really in flight and says they are the ones the code claims: a claim that drifts from the
 * code now fails a test instead of waiting for a review.
 *
 *   node test/security-crawl-concurrency.test.js
 */
const assert = require('assert');
const crawler = require('./security-crawl');

(async () => {
    const state = { inFlight: 0, most: 0, calls: 0 };
    const realFetch = globalThis.fetch;
    globalThis.fetch = async () => {
        state.calls++;
        state.inFlight++;
        if (state.inFlight > state.most) state.most = state.inFlight;
        await new Promise((r) => setTimeout(r, 2));
        state.inFlight--;
        // A real answer carries a body: a 200 with nothing in it is headers only, and the crawler says so
        // instead of counting it as an answer.
        return { status: 200, headers: { get: () => 'application/json' }, text: async () => '{"ok":true}' };
    };
    try {
        const paths = Array.from({ length: crawler.CRAWL_CONCURRENCY * 3 }, (_, i) => '/api/v1/thing/' + i);
        const r = await crawler.crawl('http://crawl.test', paths, { anonymous: {}, dev: {} }, () => ({}));
        assert.equal(state.most, crawler.CRAWL_CONCURRENCY, 'the most requests in flight at once was ' + state.most + ', the code claims ' + crawler.CRAWL_CONCURRENCY);
        assert.equal(r.asked, paths.length * 2, 'every path was asked as every caller');
        assert.equal(r.answered, paths.length * 2, 'every request got an answer');
    } finally {
        globalThis.fetch = realFetch;
    }
    console.log('security-crawl-concurrency: 1 check passed');
})().catch((e) => { console.error(e); process.exit(1); });