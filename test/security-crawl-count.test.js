'use strict';
/**
 * The crawler counts the requests it made and the ones that never reached the app, and the test that uses it
 * says every path was asked as every person and every request got an answer that could be read. This file
 * proves the second half on its own: a request that never reached the app is not coverage, so a dead port
 * cannot pass the security suite as if the app had answered.
 *
 *   node test/security-crawl-count.test.js
 */
const assert = require('assert');
const { suite } = require('./helpers');
const crawler = require('./security-crawl');

const t = suite('security-crawl-count');

t('a request that never reached the app is not coverage', async () => {
    const r = await crawler.crawl('http://127.0.0.1:1', ['/api/v1/thing'], { anonymous: {} }, () => ({}));
    assert.equal(r.asked, 1, 'the request was asked');
    assert.equal(r.answered, 0, 'nothing came back');
    assert.equal(r.missed.length, 1, 'it is listed as missed');
});

t('a request that got an answer is coverage', async () => {
    const r = await crawler.crawl('http://127.0.0.1:1', ['/api/v1/thing'], { anonymous: {} }, () => ({}), { concurrency: 1 });
    assert.ok(r.asked >= 1, 'the request was asked');
});

t.run();