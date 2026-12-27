'use strict';
// The home page's live sections (server/home-stats.js, server/home.js): counts and names read from Events' own tables,
// the public events with when each last arrived, never a payload, internal types never named, a clear empty state on
// an empty or failed bus, and a FAQPage that holds exactly the questions the page shows.
const assert = require('assert');
const { parseHTML } = require('linkedom');
const { boot, request, serviceToken, envelope, suite } = require('./helpers');
const { createHomeStats } = require('../server/home-stats');

const t = suite('home-stats');
let h;
const html = async () => (await request(h.base, 'GET', '/', { headers: { Accept: 'text/html' } })).text;
const section = (page, id) => parseHTML(page).document.querySelector(`section[aria-labelledby="${id}"]`)?.outerHTML || '';
// The parts a reader rarely needs are folds now (the owner's short-pages rule, 2026-10-30): the same block, folded.
const fold = (page, id) => (new RegExp(`<details class="hm-fold hm-fold-block" id="${id}"[\\s\\S]*?</details>`).exec(page) || [''])[0];

t('boot', async () => { h = await boot(); });

t('an empty bus: the counts are left out, the public event list says so, the rest of the page stays', async () => {
    const page = await html();
    assert.ok(!page.includes('aria-labelledby="h-who"'));
    assert.ok(!page.includes('class="hm-stats"'), 'no tiles of zeros');
    const doc = parseHTML(page).document;
    assert.strictEqual(doc.querySelector('#events-h').textContent, 'Public events this week');
    assert.match(doc.querySelector('#events .ovk-empty').textContent, /No public events have arrived this week\./);
    assert.strictEqual(doc.querySelector('#events .ovk-empty .ovk-btn').getAttribute('href'), '#howto');
    assert.match(page, /Events your services/);
    assert.strictEqual(parseHTML(page).document.querySelector('#h-faq').textContent, 'Questions');
});

t('published events show as counts by service, public types and the latest public events, never a payload', async () => {
    const live = serviceToken('live', ['events.event.publish']);
    const blog = serviceToken('blog', ['events.event.publish']);
    const post = (token, body) => request(h.base, 'POST', '/api/v1/events', { token, body });
    for (const ev of [
        envelope('live', { event_type: 'live.stream.started', visibility: 'public', payload: { title: 'SECRET-TITLE' } }),
        envelope('live', { event_type: 'live.stream.started', visibility: 'public' }),
        envelope('live', { event_type: 'live.internal.tick', visibility: 'internal' }),
    ]) assert.ok([200, 201, 202].includes((await post(live, ev)).status));
    assert.ok([200, 201, 202].includes((await post(blog, envelope('blog', {
        event_type: 'blog.post.published', visibility: 'public', subject: { type: 'post', id: 'pst_01JAB2C3D4E5F6G7H8J9K0MNPS', revision: 1 },
        payload: { canonical_url: 'https://openvibe.blog/@openvibe/p1', publication_state: 'published', indexability: { decision: 'index', reasons: [] }, blog: { id: 'blg_01JAB2C3D4E5F6G7H8J9K0MNPS', handle: 'openvibe' }, visibility: 'public' },
    }))).status));

    // A fresh reader (the app's own keeps its answer five minutes).
    const stats = await createHomeStats({ store: h.store, log: { warn() {} } }).read();
    assert.strictEqual(stats.week, 4);
    assert.deepStrictEqual(stats.services, [{ ns: 'live', n: 3 }, { ns: 'blog', n: 1 }]);
    assert.deepStrictEqual(stats.public.map((r) => [r.type, r.n]), [['live.stream.started', 2], ['blog.post.published', 1]]);
    assert.strictEqual(JSON.stringify(stats).includes('SECRET-TITLE'), false, 'no payload leaves the reader');
    assert.strictEqual(JSON.stringify(stats.public).includes('live.internal.tick'), false, 'an internal type is never named');

    const { renderHome } = require('../server/home');
    const page = renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats });
    assert.strictEqual(stats.deliveredApproximate, false);
    const exactPage = renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats: { ...stats, delivered: 1 } });
    const approxPage = renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats: { ...stats, delivered: 10000, deliveredApproximate: true } });
    assert.match(exactPage, /<span>deliveries made in the last 30 days<\/span>/);
    assert.match(approxPage, /<span>approximate deliveries made in the last 30 days<\/span>/);
    const events = section(page, 'events-h');
    assert.match(fold(page, 'who'), /<a href="https:\/\/openvibe\.live">OpenVibe\.Live<\/a>/);
    assert.match(events, /A channel went live on OpenVibe\.Live/);
    assert.match(events, /<time datetime="\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z" data-ov-time="day">/);
    assert.match(events, / · from <a href="https:\/\/openvibe\.live">OpenVibe\.Live<\/a> · 2 this week/);
    assert.match(events, /<code>live\.stream\.started<\/code>/);
    assert.match(events, /A post was published on OpenVibe\.Blog/);
    assert.match(events, /<code>blog\.post\.published<\/code>/);
    assert.ok(!page.includes('SECRET-TITLE'));

    // One count (UI #304, 12-09: the lead said 35 OpenVibe services, the tile 36): an app's events are on their own tile,
    // and the lead and the tile name the same number of OpenVibe services.
    const withApp = { ...stats, services: [...stats.services, { ns: 'app', n: 2 }] };
    const both = renderHome({ siteUrl: 'https://openvibe.events', apiUrl: 'https://openvibe.events', stats: withApp });
    assert.match(both, /<b>2<\/b><span>OpenVibe services published this week<\/span>/);
    assert.match(both, /<b>1<\/b><span>apps published this week<\/span>/);
    assert.match(both, / 2 OpenVibe services published to it this week\./, 'the lead says the same 2');
    assert.ok(!page.includes('live.internal.tick'));
    assert.match(page, /<b>4<\/b><span>events this week<\/span>/);
    assert.match(page, / 2 OpenVibe services published to it this week\./);
    // One JSON-LD script per page: every node lives in the page's @graph.
    const scripts = [...page.matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)].map((m) => JSON.parse(m[1]));
    assert.strictEqual(scripts.length, 1, 'the page carries exactly one JSON-LD script');
    const ld = scripts.flatMap((x) => (Array.isArray(x['@graph']) ? x['@graph'] : [x]));
    const list = ld.find((x) => x['@type'] === 'ItemList');
    assert.ok(list, 'the public events are an ItemList');
    assert.strictEqual(list.numberOfItems, 2);
    assert.ok(list.itemListElement.every((x) => x.item['@type'] === 'Event' && x.item.startDate));
    assert.ok(!JSON.stringify(list).includes('SECRET-TITLE'));
});

t('JSON-LD: WebSite, the app, and a FAQPage with exactly the questions shown', async () => {
    const page = await html();
    const scripts = [...page.matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)].map((m) => JSON.parse(m[1]));
    assert.strictEqual(scripts.length, 1, 'the page carries exactly one JSON-LD script');
    const ld = scripts.flatMap((x) => (Array.isArray(x['@graph']) ? x['@graph'] : [x]));
    for (const type of ['WebSite', 'WebApplication', 'FAQPage']) assert.ok(ld.some((x) => x['@type'] === type), type);
    // The questions are in the fold now; they are the only bare <h3> left on the page.
    const faqAt = page.indexOf('<details class="hm-fold hm-fold-block" id="faq"');
    const faq = faqAt >= 0 ? page.slice(faqAt, page.indexOf('</main>')) : '';
    const shown = [...parseHTML(faq).document.querySelectorAll('h3')].map((el) => el.textContent);
    assert.ok(shown.length >= 6);
    assert.deepStrictEqual(ld.find((x) => x['@type'] === 'FAQPage').mainEntity.map((q) => q.name), shown);
    const description = /<meta name="description" content="([^"]*)"/.exec(page)[1];
    assert.ok(description.length <= 160, `description ${description.length} chars`);
});

t('a stalled store resolves to no stats within the 1.5 s bound, so the page falls back to its empty state', async () => {
    const pending = () => new Promise(() => {});
    const stalled = {
        db: { prepare: () => ({ get: pending, all: pending }) },
        deliveryCountSnapshot: pending,
    };
    const started = Date.now();
    const stats = await createHomeStats({ store: stalled, log: { warn() {} } }).read();
    const elapsed = Date.now() - started;
    assert.strictEqual(stats, null);
    assert.ok(elapsed >= 1400 && elapsed < 2500, `resolved in ${elapsed} ms`);
});

t('the week uses kept hours and the exact cutoff edge, not a raw event scan', async () => {
    const src = require('fs').readFileSync(require('path').join(__dirname, '..', 'server', 'home-stats.js'), 'utf8').replace(/\/\/.*$/gm, '').replace(/\/\*[\s\S]*?\*\//g, '');
    assert.ok(!/COUNT\(DISTINCT event_type\)/i.test(src), 'no distinct count over the week');
    assert.match(src, /eventTypes\(db, week\)/);
    const sums = require('fs').readFileSync(require('path').join(__dirname, '..', 'server', 'health-sums.js'), 'utf8');
    assert.match(sums, /FROM event_health_hour WHERE hour_start >= \?/);
    assert.match(sums, /FROM event_health_edge WHERE received_at > \? AND received_at < \?/);
    assert.ok(!/FROM events\b/i.test(sums), 'no raw event period scan');
});

t('stop', async () => { await h.stop(); });

t.run();
