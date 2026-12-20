'use strict';
const kit = require('openvibe-shared/kit');
const sectionIcon = (name) => kit.icon(name, { cls: 'ovk-heading-icon' });

/**
 * The product home of OpenVibe.Events (openvibe.events, plan T7: the API origin is the product origin too).
 * The OpenVibe Frame (openvibe-shared/shell) around openvibe-shared/showcase sections
 * for developers. Every claim restates the README (Publishing, Subscriptions and delivery, Developer apps,
 * Realtime) and the code. The bus at work comes from server/home-stats.js (counts and names only, never a payload):
 * the numbers, who published this week and the public event types with when each last arrived. Count and publisher
 * sections are left out when empty; the public event list always renders, with a clear empty state when the store
 * has no public events or does not answer within its 1.5 s bound.
 *
 *   renderHome({ siteUrl, apiUrl, stats })   the whole document (siteUrl: the canonical product origin; apiUrl: the API
 *                                            origin; stats: home-stats read(), or null)
 *   HOME_CSP                          its Content-Security-Policy (the Frame's scripts and calls to the Network)
 */
const shell = require('openvibe-shared/shell');
const frame = require('openvibe-shared/frame');
const showcase = require('openvibe-shared/showcase');
const ovServe = require('openvibe-shared/serve');
const appIcon = require('openvibe-shared/app-icon');
const seo = require('openvibe-shared/seo');
const ovIcons = require('openvibe-shared/ov-icons');

const SITE_NAME = 'OpenVibe.Events';
const NETWORK_URL = 'https://openvibe.network';
const SOURCE = 'https://github.com/OpenVibers/OpenVibe.Events';
// The site's own places, the same on every page. The guide lives on GitHub, so its row is named for where it goes.
const NAV_LINKS = [{ label: 'Events', href: '/' }, { label: 'GitHub', href: `${SOURCE}#readme` }];
const DESCRIPTION = 'An event bus and webhook delivery service: publish once — signed webhooks for subscribers, grant-gated cursor pulls, events replay on the realtime stream.';

/**
 * The page's JSON-LD in one script: every node in one @graph, so a page carries exactly one JSON-LD script.
 * The nodes keep their own fields; only their own @context goes, because the graph carries it once.
 */
const oneGraph = (nodes) => {
    const graph = nodes.filter(Boolean).map((n) => { const c = { ...n }; delete c['@context']; return c; });
    return [{ '@context': 'https://schema.org', '@graph': graph }];
};

const HOME_CSP = [
    "default-src 'self'",
    // Cloudflare Web Analytics: Cloudflare injects its beacon at the edge on this zone; script-src loads it and connect-src
    // is where it reports (performance timing only, no cookies).
    "script-src 'self' 'unsafe-inline' https://openvibe.network https://static.cloudflareinsights.com",
    "style-src 'self' 'unsafe-inline' https://openvibe.network https://fonts.googleapis.com https://cdnjs.cloudflare.com",
    "font-src 'self' data: https://fonts.gstatic.com https://cdnjs.cloudflare.com",
    "img-src 'self' data: https:",
    // The navbar's Messages count asks Chat (openvibe-shared 4.130.0).
    "connect-src 'self' https://openvibe.chat https://openvibe.network https://openvibe.media https://openvibe.events https://cloudflareinsights.com",
    "frame-src 'self' https://openvibe.network https://openvibe.chat",
    "frame-ancestors 'none'",
    "object-src 'none'",
    "base-uri 'self'",
    "form-action 'self' https://openvibe.network",
].join('; ');

const esc = showcase.esc;
const fmt = (n) => Number(n).toLocaleString('en-US');
// Where each publishing service lives (the first segment of its event types). One not listed is shown by name only.
const SERVICES = {
    live: ['OpenVibe.Live', 'https://openvibe.live'], search: ['OpenVibe.Search', 'https://search.openvibe.network'], sources: ['OpenVibe.Sources', null],
    reviews: ['OpenVibe.Reviews', 'https://openvibe.reviews'], ai: ['OpenVibe AI', 'https://ai.openvibe.services'], work: ['OpenVibe.Work', 'https://openvibe.work'],
    trade: ['OpenVibe.Trade', 'https://openvibe.trade'], media: ['OpenVibe.Media', 'https://openvibe.media'], deals: ['OpenVibe.Deals', 'https://openvibe.deals'],
    community: ['OpenVibe.Community', 'https://openvibe.community'], help: ['OpenVibe.Help', 'https://openvibe.help'], chat: ['OpenVibe.Chat', 'https://openvibe.chat'],
    rent: ['OpenVibe.Rent', 'https://openvibe.rent'], host: ['OpenVibe.Host', 'https://openvibe.host'], network: ['OpenVibe.Network', 'https://openvibe.network'],
    news: ['OpenVibe.News', 'https://openvibe.news'], coupons: ['OpenVibe.Coupons', 'https://openvibe.coupons'], games: ['OpenVibe.Games', 'https://openvibe.games'],
    tools: ['OpenVibe.Tools', 'https://openvibe.tools'], wiki: ['OpenVibe.Wiki', 'https://openvibe.wiki'], blog: ['OpenVibe.Blog', 'https://openvibe.blog'],
    quest: ['OpenVibe.Quest', 'https://openvibe.quest'], inventory: ['OpenVibe.Inventory', 'https://inventory.openvibe.network'],
    services: ['OpenVibe.Services', 'https://openvibe.services'], events: ['OpenVibe.Events', 'https://openvibe.events'], bot: ['OpenVibe.Bot', 'https://openvibe.bot'],
    actor: ['OpenVibe.Actor', 'https://openvibe.actor'], watch: ['OpenVibe.Watch', 'https://openvibe.watch'], codes: ['OpenVibe.Codes', 'https://openvibe.codes'],
    space: ['OpenVibe.Space', 'https://openvibe.space'], run: ['OpenVibe.Run', 'https://openvibe.run'], zone: ['OpenVibe.Zone', 'https://openvibe.zone'],
    food: ['OpenVibe.Food', 'https://openvibe.food'], download: ['OpenVibe.Download', 'https://openvibe.download'], mediahub: ['OpenVibe.Video', 'https://openvibe.video'],
    openre: ['OpenRe.Stream', 'https://openre.stream'], play: ['OpenVibe Play', 'https://play.openvibe.network'], billing: ['OpenVibe.Billing', null],
    app: ['Developer apps', null],
};
// Plain words for the public event types people meet most; any other type is shown by its name alone.
const TYPE_WORDS = {
    'live.stream.started': 'A channel went live on OpenVibe.Live', 'live.stream.ended': 'A stream ended on OpenVibe.Live',
    'blog.post.published': 'A post was published on OpenVibe.Blog', 'wiki.page.published': 'A page was published on OpenVibe.Wiki',
    'chat.message.created': 'A message in a public chat room', 'community.paste.created': 'A paste was shared on OpenVibe.Community',
    'community.paste.updated': 'A paste was edited on OpenVibe.Community', 'community.thread.created': 'A new forum thread on OpenVibe.Community',
    'coupons.coupon.created': 'A coupon was added on OpenVibe.Coupons', 'deals.offer.created': 'A deal was added on OpenVibe.Deals',
    'deals.offer.updated': 'A deal changed on OpenVibe.Deals', 'games.world.published': 'A creator world was published on OpenVibe.Games',
    'services.app.published': 'A developer app was published', 'reviews.signal.added': 'A review signal was added on OpenVibe.Reviews',
    'trade.observation.created': 'A market observation on OpenVibe.Trade',
};

const serviceName = (ns) => (SERVICES[ns] || [ns])[0];
const serviceLink = (ns) => { const [name, url] = SERVICES[ns] || [ns, null]; return url ? `<a href="${esc(url)}">${esc(name)}</a>` : esc(name); };
const serviceUrl = (ns) => (SERVICES[ns] || [])[1] || null;
// The hero's picture is this site's own (2026-11-01): it drew the generic aura, the same on six homes.
// The bus itself: the services that published this week circle the core, the busiest on the inner ring. With fewer than
// four (a quiet week, or the numbers are late) the hero keeps the aura.
const RING_ICONS = new Set((({ names }) => (typeof names === 'function' ? names() : names || []))(require('openvibe-shared/ov-icons')));
/**
 * The home's picture, drawn from the bus's own counts (home-stats.js): the services that published most this week,
 * each with a bar as long as its share of the largest; the bus they all publish to, with the week's total; and the
 * subscriptions that received them. Three dots travel from the publishers to the bus once when the page opens (CSS,
 * HOME_STYLE .ev-scene) and are simply not drawn under reduced motion. No sample numbers: null with fewer than two
 * publishers, and the subscriptions line only when there are some.
 */
function busScene(stats) {
    const svc = ((stats && stats.services) || []).filter((r) => r.ns !== 'app' && Number(r.n) > 0);
    if (svc.length < 2) return null;
    const top = svc.slice(0, 4);
    const max = Math.max(...top.map((r) => Number(r.n)));
    const rows = top.map((r) => `<li><span>${esc(serviceName(r.ns).replace(/^OpenVibe\./, ''))}</span><i style="--w:${Math.max(6, Math.round((Number(r.n) / max) * 100))}%"></i><b>${esc(fmt(r.n))}</b></li>`).join('');
    const more = svc.length - top.length;
    const subs = Number(stats.subscriptions) || 0;
    return `<figure class="ev-scene" aria-label="Who published events this week, and who received them">`
        + `<ol class="ev-scene-pubs">${rows}</ol>${more > 0 ? `<p class="ev-scene-more">and ${esc(fmt(more))} more ${more === 1 ? 'service' : 'services'}</p>` : ''}`
        + '<div class="ev-scene-flow" aria-hidden="true"><i></i><i></i><i></i></div>'
        + `<p class="ev-scene-bus"><b>The bus</b><span>${esc(fmt(stats.week))} ${Number(stats.week) === 1 ? 'event' : 'events'} this week</span></p>`
        + (subs ? `<p class="ev-scene-subs"><b>${esc(fmt(subs))}</b> ${subs === 1 ? 'subscription receives' : 'subscriptions receive'} them, signed, retried under the default policy</p>` : '')
        + '<figcaption>This week, from the bus\'s own counts.</figcaption></figure>';
}
const nsOf = (type) => String(type).split('.')[0];
const slug = (s) => String(s).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
// A type with no words of its own reads as its publisher and what happened ("OpenVibe.Host: release published"), not
// "An event of type host.release.published" over the same name again.
const eventTitle = (type) => TYPE_WORDS[type] || `${serviceName(nsOf(type))}: ${String(type).split('.').slice(1).join(' ').replace(/_/g, ' ')}`;
const eventDescription = (type) => `Published by ${serviceName(nsOf(type))} as ${type}. Every subscriber receives it as a signed webhook, retried under the default delivery policy; an authorized service or app can pull it with a cursor.`;
const isoDate = (ms) => { const n = Number(ms); return Number.isFinite(n) && n > 0 ? new Date(n).toISOString() : null; };
const humanDate = (ms) => {
    const d = new Date(Number(ms));
    if (!Number.isFinite(d.getTime())) return '';
    return `${d.toLocaleString('en-GB', { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', timeZone: 'UTC', hour12: false })} UTC`;
};

/**
 * A pick block: several blocks of the same kind, every one shown; on a phone a row of chips jumps to one (the owner,
 * 2026-10-31: never hide content to shorten). A wider screen shows them all and no chips.
 *
 *   pickBlock({ key, label, panes })   the markup; panes: [{ id, label, head, html }]
 */
function pickBlock({ key, label, panes, bodyClass = '' }) {
    if (!panes.length) return '';
    const chips = panes.map((p) => `<a class="pick-chip" href="#pp-${esc(key)}-${esc(p.id)}">${esc(p.label)}</a>`).join('');
    const body = panes.map((p) => `<div class="pick-pane" id="pp-${esc(key)}-${esc(p.id)}">${p.head ? `<div class="pick-h"><h3 class="ovk-titled">${sectionIcon('grid')}${esc(p.head)}</h3></div>` : ''}${p.html}</div>`).join('');
    return `<div class="pick" id="pick-${esc(key)}"><nav class="pick-row" data-ovk-scroll aria-label="${esc(label)}">${chips}</nav><div class="pick-body${bodyClass ? ` ${bodyClass}` : ''}">${body}</div></div>`;
}


/**
 * What a fold holds, counted, for its title row (the owner, 2026-10-31: a fold that shortens a page shows its count):
 * "6 questions", "12 items", "latest 5" for the shipped list, or nothing when there is nothing to count. Replaces the
 * hint the fold used to show instead.
 */
function foldMeta(body, cls = '') {
    const s = typeof body === 'string' ? body : String((body && (body.s || body.html || body.value)) || body || '');
    const n = (re) => (s.match(re) || []).length;
    const shipped = /data-ov-shipped="list"[^>]*?data-limit="(\d+)"|data-limit="(\d+)"[^>]*?data-ov-shipped="list"/.exec(s);
    const q = n(/<details[\s>]/g), li = n(/<li[\s>]/g), a = n(/<a\s/g);
    const text = shipped ? `latest ${shipped[1] || shipped[2]}` : q > 1 ? `${q} questions` : li > 1 ? `${li} items` : a > 1 ? `${a} links` : '';
    return text ? `<span${cls ? ` class="${cls}"` : ''}>${text}</span>` : '';
}

/**
 * A fold: a part of the page a reader rarely needs, closed on a phone and open where there is room (the owner's
 * short-pages rule, 2026-10-30). The page's own markup keeps the block open, so a browser without the script (or
 * with scripts off) shows it as before; the script closes it on a narrow screen and remembers the reader's choice.
 *
 *   foldBlock({ id, head, html })   the markup, with the small script that closes it on a phone
 */
function foldBlock({ id, head, html }) {
    return `<details class="hm-fold hm-fold-block" id="${esc(id)}" open><summary>${head}${foldMeta(html)}</summary>${html}</details>${foldScript(id)}`;
}

/** The script a fold carries: closed on a phone unless the reader opened it before, and it remembers that. */
function foldScript(id) {
    return `<script>(function(){var d=document.getElementById(${JSON.stringify(id)});if(!d)return;var k='ov_fold_'+${JSON.stringify(id)};var s=null;try{s=localStorage.getItem(k)}catch(e){}if(s==='open'){d.open=true;return}if(s==='closed'){d.open=false;return}var t=0;if(window.matchMedia&&window.matchMedia('(max-width:640px)').matches){t=Date.now();d.open=false}d.addEventListener('toggle',function(){if(Date.now()-t<300)return;try{localStorage.setItem(k,d.open?'open':'closed')}catch(e){}})})();</script>`;
}

/** One public event type as a search-readable card: title, real arrival time, place and publisher, description, count. */
function eventCard(r, cat) {
    const type = String(r.type);
    const ns = nsOf(type);
    const iso = isoDate(r.last);
    const url = serviceUrl(ns);
    const category = url ? `<a href="${esc(url)}">${esc(ns)}</a>` : esc(ns);
    // data-ov-time: Shared's theme loader says it in the reader's own zone and clock; the UTC words are the fallback for
    // crawlers and no-script (plan item 13: the home printed UTC to everyone).
    const when = iso ? `<time datetime="${iso}" data-ov-time="day">${esc(humanDate(r.last))}</time>` : '<span class="hm-event-undated">date not recorded</span>';
    // What every public event is (a signed webhook to each subscriber, a cursor for services and apps with the read grant) is said once, above the
    // list; each card says only its own: what happened, when it last arrived, who published it, how often, its name.
    void category;
    return `<li class="hm-event" id="event-${esc(slug(type))}" data-cat="${esc(cat)}">
<h3 class="ovk-titled hm-event-title">${sectionIcon('live')}${esc(eventTitle(type))}</h3>
<p class="hm-event-meta">${when} · from ${serviceLink(ns)} · ${esc(fmt(r.n))} this week</p>
<p class="hm-event-type"><code>${esc(type)}</code></p>
</li>`;
}

/**
 * The public event types anyone may read, newest arrival first. The first page (24 types) is rendered here, on the
 * server, so a crawler reads it without running any JavaScript; there is no client-side list to duplicate it. Each
 * card carries a real <time datetime> from the last arrival the store recorded, never a guessed date. A slow or failed
 * stats read leaves a clear empty state instead of an empty page.
 *
 * Every card is shown; on a phone a row of chips jumps to each category's first card (the owner, 2026-10-31: never hide
 * content to shorten).
 */
function eventsSection(stats) {
    const publicTypes = (stats && stats.public) || [];
    const list = publicTypes.slice().sort((a, b) => Number(b.last) - Number(a.last)).slice(0, 24);
    let inner;
    if (!stats) {
        inner = '<p class="sc-lede">The live bus figures are unavailable right now, so this page is showing the product shell. The API, webhooks and the realtime stream described below keep running.</p>';
    } else if (!list.length) {
        inner = kit.empty({ icon: 'live', text: 'No public events have arrived this week. The bus is running; public event types appear here as they arrive.', action: { href: '#howto', label: 'Set up a webhook', icon: 'code' } });
    } else {
        // The categories, the one with the newest arrival first: one chip each.
        const cats = [];
        for (const r of list) { const ns = nsOf(r.type); if (!cats.includes(ns)) cats.push(ns); }
        // A chip per category jumps to its first card (the newest arrival of that category).
        const firstOf = (ns) => list.find((r) => nsOf(r.type) === ns);
        const chips = cats.map((ns) => `<a class="pick-chip" href="#event-${esc(slug(String(firstOf(ns).type)))}">${esc(serviceName(ns))}</a>`).join('');
        const cards = list.map((r) => eventCard(r, String(cats.indexOf(nsOf(r.type))))).join('');
        inner = `<p class="sc-lede">The public event types anyone may read, newest arrival first: when each last arrived, who published it and what it means. Subscribe to a pattern such as <code>live.stream.*</code> to get them as signed webhooks; a service or app with the read grant can also pull them with a cursor.</p>
<div class="pick pick-events" id="pick-events"><nav class="pick-row" data-ovk-scroll aria-label="Public events this week">${chips}</nav>
<ul class="hm-events">${cards}</ul></div>
${publicTypes.length > list.length ? `<p class="hm-note">And ${esc(fmt(publicTypes.length - list.length))} more public event types this week.</p>` : ''}`;
    }
    return kit.section({ id: 'events', cls: 'sc-sec', title: 'Public events this week', icon: 'live', actions: [kit.button({ href: '#howto', label: 'Set up a webhook', icon: 'code', kind: 'quiet' })], body: inner });
}




/** The ItemList of public events, each with a real startDate only where the store recorded an arrival. */
function eventsJsonLd({ siteUrl, stats }) {
    const publicTypes = (stats && stats.public) || [];
    const list = publicTypes.slice().sort((a, b) => Number(b.last) - Number(a.last)).slice(0, 24);
    if (!list.length) return null;
    return {
        '@context': 'https://schema.org',
        '@type': 'ItemList',
        name: 'Public events on the OpenVibe.Events bus this week',
        url: `${siteUrl}/#events`,
        numberOfItems: list.length,
        itemListElement: list.map((r, i) => {
            const type = String(r.type);
            const ns = nsOf(type);
            const iso = isoDate(r.last);
            const url = serviceUrl(ns);
            return {
                '@type': 'ListItem',
                position: i + 1,
                item: {
                    '@type': 'Event',
                    name: eventTitle(type),
                    description: eventDescription(type),
                    url: `${siteUrl}/#event-${slug(type)}`,
                    // The last recorded arrival of this public event type: real data, never an invented schedule.
                    ...(iso ? { startDate: iso } : {}),
                    eventAttendanceMode: 'https://schema.org/OnlineEventAttendanceMode',
                    location: { '@type': 'VirtualLocation', url: url || siteUrl },
                    organizer: { '@type': 'Organization', name: serviceName(ns), ...(url ? { url } : {}) },
                    isAccessibleForFree: true,
                },
            };
        }),
    };
}

/** The numbers, who published and the public events (the events section always renders, with its empty state). */
function activity(stats) {
    const events = eventsSection(stats);
    if (!stats) return { statRow: '', who: '', events };
    const tiles = [
        // One count with the lead's (UI #304, 12-09: the lead said 35 OpenVibe services, this tile 36): OpenVibe's own
        // services here, people's apps on their own tile.
        [stats.day, 'events in the last 24 hours'], [stats.week, 'events this week'],
        [stats.services.filter((r) => r.ns !== 'app').length, 'OpenVibe services published this week'],
        [stats.services.filter((r) => r.ns === 'app').length, 'apps published this week'],
        [stats.types, 'event types this week'], [stats.subscriptions, `active subscriptions${stats.consumers ? ` from ${fmt(stats.consumers)} consumers` : ''}`],
        [stats.delivered, 'deliveries made in the last 30 days'],
    ].filter(([n]) => n > 0);
    const statRow = tiles.length ? `<section class="sc-sec hm-stats-sec" aria-label="The bus right now"><ul class="hm-stats">${tiles.map(([n, label]) => `<li><b>${esc(fmt(n))}</b><span>${esc(label)}</span></li>`).join('')}</ul>${stats.dead === 0 && stats.delivered ? '<p class="hm-note">No deliveries are waiting in the dead-letter queue.</p>' : ''}</section>` : '';
    const top = stats.services.slice(0, 16);
    const max = top.length ? top[0].n : 1;
    // Who published is a fold on a phone (the owner's short-pages rule): a chart of sixteen bars is a screen of its
    // own, and a reader on a phone is here for the events.
    const who = top.length ? foldBlock({
        id: 'who',
        head: `<h2 id="h-who" class="ovk-titled">${sectionIcon('live')}Who published this week</h2>`,
        html: `<p class="sc-lede">Events by the service that published them over the last seven days. Every one was stored before any subscriber saw it.</p>
<ul class="hm-bars">${top.map((r) => `<li><span class="hm-bar-name">${serviceLink(r.ns)}</span><span class="hm-bar" aria-hidden="true"><i style="width:${Math.max(2, Math.round((r.n / max) * 100))}%"></i></span><span class="hm-bar-n">${esc(fmt(r.n))}</span></li>`).join('')}</ul>
${stats.services.length > top.length ? `<p class="hm-note">And ${esc(stats.services.length - top.length)} more.</p>` : ''}`,
    }) : '';
    return { statRow, who, events };
}

/** Questions people ask first, answered from the README and the code. */
const FAQ = [
    ['What is OpenVibe.Events?', 'The event bus of the OpenVibe network. A service publishes an event once; Events stores it, then delivers it to every subscriber as a signed webhook. Services and apps with the read grant can also pull events with a cursor, and public ones replay on the realtime stream to browsers within the public replay window.'],
    ['Who can publish?', 'OpenVibe services with the events.event.publish capability, and developer apps under their own project\'s names (app.<project_key>.*) with an app token from OpenVibe.Network.'],
    ['How do I know a webhook really came from Events?', 'Every delivery is signed over its timestamp and raw body (X-OpenVibe-Signature-V2). Check it with verifyDeliveryV2 from openvibe-sdk/events and refuse anything more than five minutes old.'],
    ['What if my endpoint is down?', 'Under the default at-least-once policy the delivery is retried with backoff up to the subscription limit, then waits in the dead-letter queue, where it can be replayed. A permanent failure (an endpoint that may not be called) is dead at once, and an at-most-once event type is never retried. A new subscription can catch up from a point in history.'],
    ['How long are events kept?', 'Thirty days in the hot store for delivery, pulls and replay, then a year in the replay tier for pulls and stream resumes.'],
    ['Can a browser listen?', 'Yes. Server-sent events at /realtime/stream. Signed out, a browser follows public events only, replayed within the public replay window. Signed in, the page opens the stream with a one-use ticket from OpenVibe.Network and also receives the events about that person, replayed across the full retention. Every reconnect mints a fresh ticket and resumes from its Last-Event-ID cursor; anything older arrives as a gap event naming what was skipped.'],
    ['Are sandbox and production separate?', 'Yes. A developer app\'s sandbox events never reach production apps or subscriptions, and are pruned after seven days.'],
];

/** What the bus gives a service: the six things a reader can read the cards of. */
const FEATURES = [
    { icon: 'ov:upload', title: 'Publish once', text: 'One event or up to a hundred at a time, stored atomically and numbered in order. Sending the same event id twice never stores it twice.' },
    { icon: 'ov:bell', title: 'Signed webhooks', text: 'Subscribe with a topic pattern such as media.vod.*. Every delivery is HMAC-signed with its timestamp and retried with backoff under the default at-least-once policy; permanent failures are not retried.' },
    { icon: 'ov:history', title: 'Dead letters and replay', text: 'Deliveries that keep failing — and permanent failures at once — wait in a dead-letter queue. Replay them, or catch a new subscription up from a point in its history.' },
    { icon: 'ov:download', title: 'Pull with a cursor', text: 'Services and apps with the read grant read events in order with an opaque cursor when they would rather pull than receive webhooks.' },
    { icon: 'ov:live', title: 'Realtime for browsers', text: 'Server-sent events, authorized per topic. Signed out, public events only within the public replay window; signed in, your own events replay across the full retention. Reconnects take a fresh one-use ticket and resume from the last cursor.' },
    { icon: 'ov:code', title: 'Developer apps', text: 'An app publishes under its own project\'s names and keeps sandbox and production apart: sandbox events never reach production.' },
];

/** One feature card, in the shared showcase's own card markup: a ring icon in a 40 px tile beside the words. */
function featureCard(f) {
    const name = String(f.icon || '').replace(/^ov:/, '');
    return `<div class="sc-card"><span class="sc-ic sc-ic-ov"><span class="ov-icon sc-ovi" data-icon="${esc(name)}" style="--ovi-size:40px" aria-hidden="true">${ovIcons.svg(name)}</span></span><span><b>${esc(f.title)}</b><small>${esc(f.text)}</small></span></div>`;
}

function sections({ apiUrl, stats = null }) {
    const live = activity(stats);
    const publish = [
        `curl -X POST ${apiUrl}/api/v1/events \\`,
        '  -H "Authorization: Bearer $TOKEN" -H \'Content-Type: application/json\' \\',
        '  -d \'{ "event_id": "evt_01JAB2C3D4E5F6G7H8J9K0MNPQ", "event_type": "app.<project_key>.order.created",',
        '        "version": 1, "source": "app-<app id>", "actor": { "type": "app", "id": "app_<ULID>" },',
        '        "timestamp": "2026-10-07T12:00:00Z", "subject": { "type": "order", "id": "42" },',
        '        "payload": { "total": 3 } }\'',
    ].join('\n');
    const subscribe = [
        `curl -X POST ${apiUrl}/api/v1/subscriptions \\`,
        '  -H "Authorization: Bearer $TOKEN" -H \'Content-Type: application/json\' \\',
        '  -d \'{ "topic_pattern": "app.<project_key>.*", "endpoint": "https://hooks.example.com/openvibe" }\'',
        '# returns { "id": "sub_…", "secret": "whsec_…" }  the secret is shown once',
    ].join('\n');
    const pull = [
        `curl "${apiUrl}/api/v1/events?topic=app.<project_key>.*&limit=100" -H "Authorization: Bearer $TOKEN"`,
        '# then the same with &after=<next_cursor> from the previous page',
    ].join('\n');
    const publishers = stats && stats.services.filter((r) => r.ns !== 'app').length;
    // What you get: every card shown; on a phone a row of chips jumps to one. The cards keep the shared showcase's
    // own markup, so a wider screen shows the same grid of six.
    const features = `<section class="sc-sec" aria-labelledby="h-features"><h2 id="h-features" class="ovk-titled">${sectionIcon('grid')}What you get</h2>
${pickBlock({
        key: 'features',
        label: 'What you get',
        bodyClass: 'sc-grid',
        panes: FEATURES.map((f, i) => ({ id: String(i), label: f.title, html: featureCard(f) })),
    })}</section>`;
    return showcase.hero({ pageHead: { icon: 'live' },
        eyebrow: 'OpenVibe.Events · part of OpenVibe Services · alpha',
        title: 'Events your services', accent: 'can count on.',
        lede: 'The event backbone of the OpenVibe network. Publish an event once and every subscriber gets it: stored durably, signed, '
            + `retried with backoff under the default policy, and replayable after a failure.${publishers ? ` ${publishers} OpenVibe services published to it this week.` : ''}`,
        actions: [{ label: 'Read the guide', href: `${SOURCE}#readme`, primary: true }, { label: 'See an example', href: '#examples' }],
        // The hero's picture is the bus's own week (2026-11-10; the owner: no more "generic circled" homes): who
        // published, how much, and how many subscriptions received it. Real counts only: with fewer than two
        // publishers there is no picture.
        ...(busScene(stats) ? { aside: { html: busScene(stats) } } : {}),
        note: `Alpha. The API is at ${apiUrl}; developer apps sign in through OpenVibe.Network.`,
    }) + '<section class="sc-sec sc-part-of"><p class="sc-note">Part of <a href="https://openvibe.services/">OpenVibe Services</a>: the building blocks every OpenVibe product runs on, with one console, one account and one SDK.</p></section>' + live.statRow + live.events + live.who + features + '<details class="hm-fold"><summary>Publish, subscribe, pull<span>curl examples</span></summary>' + showcase.code({
        id: 'examples',
        title: 'Publish, subscribe, pull',
        lede: 'With an app token from OpenVibe.Network (client credentials, audience openvibe.events).',
        samples: [
            { label: 'Publish', lang: 'bash', code: publish },
            { label: 'Subscribe', lang: 'bash', code: subscribe },
            { label: 'Pull', lang: 'bash', code: pull },
        ],
    }) + '</details>' + foldBlock({
        id: 'howto',
        head: `<h2 id="h-howto" class="ovk-titled">${sectionIcon('grid')}Receive a webhook safely</h2>`,
        html: showcase.steps({
            items: [
                { title: 'Keep the secret', text: 'The subscription\'s secret is shown once, when you create it or rotate it.' },
                { title: 'Check the signature', text: 'Verify X-OpenVibe-Signature-V2 over the timestamp and the raw body, and refuse anything older than five minutes.' },
                { title: 'Answer quickly', text: 'Reply 2xx once the event is safely stored; anything else is retried under the default policy (a permanent failure is dead at once), then dead-lettered.' },
                { title: 'Expect repeats', text: 'A retry can bring the same event again: keep its event id and handle it once.' },
            ],
        }),
    }) + foldBlock({
        id: 'faq',
        head: `<h2 id="h-faq" class="ovk-titled">${sectionIcon('help')}Questions</h2>`,
        html: `<div class="hm-faq">${FAQ.map(([q, a], i) => `<details class="hm-qa"${i === 0 ? ' open' : ''}><summary><h3 class="ovk-titled">${sectionIcon('help')}${esc(q)}</h3></summary><p>${esc(a)}</p></details>`).join('')}</div>`,
    });
}

// The page's own few rules (it has no stylesheet beyond the showcase's): no browser margin around the body, so the Frame's
// footer meets the edges; each curl sample on its own full-width row (three columns cut every command off); the four
// webhook steps two by two instead of three and one alone, each title level with its number.
// The data sections' rules follow: the stat tiles, the per-service bars, the public event cards and the questions, in theme tokens (accent-light is drawn for dark themes, so text in it is mixed toward the text colour).
const HOME_STYLE = () => '<style>body{margin:0}/* The hero\'s aura is drawn 54px past its right edge (shared showcase, sc-hero-vis at right:-54px); without a clip the phone scrolls sideways by ~43px (2026-10-29). */.page{overflow-x:clip}.page .sc-code{grid-template-columns:minmax(0,1fr)}.page .sc-steps{grid-template-columns:repeat(auto-fit,minmax(min(100%,420px),1fr))}.page .sc-steps li{align-items:start;align-content:start}.page .sc-steps b{line-height:30px}'
    + '.page{--hm-accent-text:color-mix(in srgb,var(--accent-light,#60a5fa) 45%,var(--text-primary,#e6edf7))}.sc-eyebrow{color:var(--hm-accent-text)}'
    + '.hm-stats-sec{margin-top:40px}.hm-stats{list-style:none;margin:0;padding:0;display:grid;gap:10px;grid-template-columns:repeat(auto-fit,minmax(min(130px,100%),1fr))}'
    + '.hm-stats li{display:grid;gap:2px;padding:14px 16px;border-radius:14px;border:1px solid var(--border,rgba(255,255,255,.08));background:var(--bg-secondary,#101828)}'
    + '.hm-stats b{font-size:28px;line-height:1.1;letter-spacing:-.02em}.hm-stats span{font-size:13.5px;color:var(--text-secondary,#96a7c2)}'
    + '.hm-note{margin:10px 0 0;font-size:14px;color:var(--text-secondary,#96a7c2)}'
    + '.hm-bars{list-style:none;margin:0;padding:0;display:grid;gap:8px 28px;grid-template-columns:repeat(auto-fill,minmax(min(100%,460px),1fr))}'
    + '.hm-bars li{display:grid;grid-template-columns:minmax(0,11em) minmax(0,1fr) auto;align-items:center;gap:12px;font-size:14.5px}'
    + '.hm-bar-name{overflow-wrap:anywhere}.hm-bar-name a{color:var(--hm-accent-text);text-decoration:none}.hm-bar-name a:hover{text-decoration:underline}.hm-bar{height:10px;border-radius:999px;background:var(--bg-tertiary,#172238);overflow:hidden}'
    + '.hm-bar i{display:block;height:100%;border-radius:999px;background:linear-gradient(90deg,var(--accent,#3b82f6),var(--accent-light,#60a5fa))}.hm-bar-n{font-variant-numeric:tabular-nums;color:var(--text-secondary,#96a7c2);text-align:right;min-width:4.5em}'
    + '.hm-cats{display:flex;flex-wrap:wrap;gap:8px;margin:14px 0 20px}.hm-cats a,.hm-cats span{display:inline-block;padding:4px 11px;border:1px solid var(--border,rgba(255,255,255,.08));border-radius:999px;font-size:13px;color:var(--hm-accent-text);text-decoration:none}'
    + '.hm-cats span{color:var(--text-secondary,#96a7c2)}.hm-cats a:hover{text-decoration:underline}'
    + '.hm-events{list-style:none;margin:0;padding:0;display:grid;gap:12px 28px;grid-template-columns:repeat(auto-fill,minmax(min(100%,440px),1fr))}'
    + '.hm-event{padding:4px 0 16px;border-bottom:1px solid var(--border,rgba(255,255,255,.08))}.hm-event-cat{margin:0;font-size:12.5px;letter-spacing:.04em;text-transform:uppercase;color:var(--text-secondary,#96a7c2)}'
    // Links in an event's lines are underlined (softly): colour alone was 1.2:1 against the line's text on Daylight.
    + '.hm-event-cat a,.hm-event-meta a{color:var(--hm-accent-text);text-decoration:underline;text-decoration-color:color-mix(in srgb,currentColor 40%,transparent);text-underline-offset:2px}.hm-event-cat a:hover,.hm-event-meta a:hover{text-decoration-color:currentColor}'
    + '.hm-event-title{margin:4px 0 6px;font-size:17px}.hm-event-meta{margin:0 0 6px;font-size:13.5px;line-height:1.5;color:var(--text-secondary,#96a7c2)}'
    + '.hm-event-desc{margin:0 0 6px;font-size:14.5px;line-height:1.6;color:var(--text-secondary,#96a7c2)}.hm-event-type{margin:0}.hm-event-type code{font-size:12.5px;overflow-wrap:anywhere;color:var(--text-secondary,#96a7c2)}'
    + '.hm-fold{box-sizing:border-box;max-width:1080px;margin:20px max(16px,calc((100% - 1080px) / 2)) 0;font-family:var(--ov-font,\'Inter\',-apple-system,BlinkMacSystemFont,\'Segoe UI\',Roboto,sans-serif);border:1px solid var(--border,rgba(255,255,255,.1));border-radius:14px;background:var(--bg-card,#131c2e)}.hm-fold>summary{display:flex;align-items:center;justify-content:space-between;gap:10px;min-height:48px;padding:0 16px;cursor:pointer;font-weight:700;list-style:none}.hm-fold>summary::-webkit-details-marker{display:none}.hm-fold>summary span{color:var(--text-muted,#7386a3);font-weight:600;font-size:.86rem}.hm-fold .sc-sec{margin:0;padding:0 16px 14px}.hm-qa>summary{list-style:none;cursor:pointer}.hm-qa>summary::-webkit-details-marker{display:none}.hm-qa>summary h3{margin:0}'
    // Pick: every block is shown; on a phone the chips are a row of links that jump to one (the owner, 2026-10-31:
    // never hide content to shorten). A wider screen shows no chips.
    + '.pick-row{display:none}'
    + '@media (max-width:640px){'
    + '.pick-row{display:flex;gap:8px;overflow-x:auto;margin:10px -16px 0;padding:2px 16px 4px;scrollbar-width:none;overscroll-behavior-x:contain}'
    + '.pick-row::-webkit-scrollbar{display:none}'
    + '.pick-chip{display:inline-flex;align-items:center;flex:none;min-height:44px;padding:0 15px;border-radius:999px;border:1px solid var(--border,rgba(255,255,255,.1));color:var(--text-secondary,#a8b3c4);font-size:13.5px;font-weight:650;white-space:nowrap;text-decoration:none}'
    + '.pick-chip:hover,.pick-chip:focus-visible{color:var(--text-primary,#e6edf7);border-color:var(--accent,#3b82f6)}'
    + '.pick-chip:focus-visible{outline:2px solid var(--accent,#3b82f6);outline-offset:2px}'
    + '.pick-pane,.hm-event{scroll-margin-top:72px}'
    + '}'
    // The fold (the owner's short-pages rule): closed on a phone, and where there is room it looks like the section
    // it replaces: a heading and its content, with no card around it.
    + '.hm-fold-block{margin-top:56px}.hm-fold-block>summary h2{margin:0;font-size:clamp(19px,2.2vw,26px);letter-spacing:-.01em}'
    + '@media (min-width:641px){.hm-fold-block{border:0;background:none;border-radius:0;padding:0 24px}'
    + '.hm-fold-block>summary{display:block;min-height:0;padding:0}.hm-fold-block>summary h2{margin:0 0 6px;font-size:clamp(22px,2.6vw,30px);letter-spacing:-.02em}'
    + '.hm-fold-block>summary span{display:none}.hm-fold-block .sc-sec{padding:0}.hm-fold-block .hm-faq,.hm-fold-block .hm-bars{padding:0}}'
    + '@media (max-width:640px){.hm-fold-block{margin-top:32px}}'
    + '.hm-faq{display:grid;gap:12px 28px;grid-template-columns:repeat(auto-fill,minmax(min(380px,100%),1fr))}.hm-qa{padding:4px 0 14px;border-bottom:1px solid var(--border,rgba(255,255,255,.08))}'
    + '.hm-qa h3{margin:0 0 6px;font-size:16px}.hm-qa p{margin:0;font-size:14.5px;line-height:1.6;color:var(--text-secondary,#96a7c2)}'
    + '@media (max-width:520px){.page .sc-code pre{white-space:pre-wrap;overflow-wrap:anywhere}.hm-bars li{grid-template-columns:minmax(0,10.5em) minmax(0,1fr) auto;font-size:13.5px;gap:8px}.hm-bar-n{min-width:3.5em}'
    // On a phone each public event is a full-width card: the category, the title, then the date, place and count.
    + '.hm-events{grid-template-columns:minmax(0,1fr)}.hm-event-title{font-size:16px}}'
    + '@media (max-width:420px){.sc-hero,.sc-sec,.sc-cta{padding-left:16px;padding-right:16px}}'
    // Touch targets on phones (fleet audit, 2026-10-29): touch pointers only.
    + '@media (pointer: coarse){.hm-cats a{min-height:44px;display:inline-flex;align-items:center}.hm-bar-name a{min-height:44px;display:inline-flex;align-items:center}.hm-qa>summary{min-height:44px}}'
    // The hero's picture (busScene): publishers and their bars, the flow, the bus, the subscriptions.
    + '.ev-scene{width:min(100%,400px);margin:0 auto;display:grid;gap:10px}'
    + '.ev-scene-pubs{list-style:none;margin:0;padding:12px 14px;display:grid;gap:8px;border:1px solid var(--border,#1f2d47);border-radius:16px;background:var(--bg-secondary,#101828)}'
    + '.ev-scene-pubs li{display:grid;grid-template-columns:minmax(0,6.75em) minmax(0,1fr) auto;align-items:center;gap:10px;font-size:.9rem;color:var(--text-secondary,#96a7c2)}'
    + '.ev-scene-pubs span{overflow-wrap:anywhere;white-space:normal;color:var(--text-primary,#e6edf7);font-weight:650}'
    + '.ev-scene-pubs i{height:8px;width:var(--w);border-radius:999px;background:linear-gradient(90deg,var(--accent,#3b82f6),var(--accent-light,#60a5fa));transform-origin:left center;animation:evSceneBar .9s var(--ov-ease-out,ease-out) .3s both}'
    + '.ev-scene-pubs b{font-variant-numeric:tabular-nums;color:var(--text-primary,#e6edf7)}'
    + '.ev-scene-more{margin:-4px 0 0;text-align:center;color:var(--text-muted,#7386a3);font-size:.8rem}'
    + '.ev-scene-flow{position:relative;height:34px;justify-self:center;width:2px;border-radius:2px;background:color-mix(in srgb,var(--accent,#3b82f6) 35%,transparent)}'
    + '.ev-scene-flow i{position:absolute;left:-3px;top:0;width:8px;height:8px;border-radius:50%;background:var(--accent-light,#60a5fa);opacity:0;animation:evSceneDot 1.1s var(--ov-ease-in-out,ease-in-out) 1 both}'
    + '.ev-scene-flow i:nth-child(1){animation-delay:.9s}.ev-scene-flow i:nth-child(2){animation-delay:1.25s}.ev-scene-flow i:nth-child(3){animation-delay:1.6s}'
    + '.ev-scene-bus{display:grid;gap:1px;justify-items:center;margin:0;padding:12px 14px;border-radius:16px;border:1px solid color-mix(in srgb,var(--accent,#3b82f6) 50%,transparent);background:color-mix(in srgb,var(--accent,#3b82f6) 12%,var(--bg-secondary,#101828))}'
    + '.ev-scene-bus b{font-size:1.05rem;color:var(--text-primary,#e6edf7)}.ev-scene-bus span{color:var(--text-secondary,#96a7c2);font-size:.9rem;font-variant-numeric:tabular-nums}'
    + '.ev-scene-subs{margin:0;text-align:center;color:var(--text-secondary,#96a7c2);font-size:.9rem}.ev-scene-subs b{color:var(--text-primary,#e6edf7)}'
    + '.ev-scene figcaption{text-align:center;color:var(--text-muted,#7386a3);font-size:.8rem}'
    + '@keyframes evSceneBar{from{transform:scaleX(.2)}to{transform:none}}@keyframes evSceneDot{0%{opacity:0;transform:translateY(0)}20%{opacity:1}80%{opacity:1}100%{opacity:0;transform:translateY(26px)}}'
    + 'html[data-ov-motion=off] .ev-scene-flow i{display:none}'
    + '</style>';

const FOOTER = { service: 'events', variant: 'full', mount: '#ov-footer', brandName: SITE_NAME, updates: '/updates' };

// The page's type: shell.page sets no font and showcase.css styles only its own sections, so without these rules
// /updates fell back to the browser's Times New Roman (domain sweep, 2026-11-01). Zero specificity: any site rule wins.
const UPDATES_FONT = "<style>:where(body){font-family:var(--ov-font,'Inter',-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,'Helvetica Neue',Arial,sans-serif)}:where(main.page){display:block;max-width:880px;margin:0 auto;padding:24px max(16px,env(safe-area-inset-right,0px)) 56px max(16px,env(safe-area-inset-left,0px))}:where(.ov-updates h1){font-size:clamp(1.6rem,5.4vw,2.2rem);line-height:1.15;margin:0 0 10px;text-wrap:balance}</style>";

/** /updates: what shipped on this site, the network's shared update log (openvibe-shared/frame updatesBody). */
function renderUpdates({ siteUrl }) {
    const links = NAV_LINKS;
    return shell.page({
        name: SITE_NAME, service: 'events', lang: 'en',
        title: `What shipped on ${SITE_NAME}`,
        siteName: SITE_NAME,
        description: `Every change deployed to ${SITE_NAME}, newest first.`,
        canonical: `${siteUrl}/updates`,
        // A public page names its Markdown twin (openvibe-shared/agent-layer).
        agentLayer: true,
        llms: '/llms.txt',
        robots: 'index, follow',
        navbar: { service: 'events', apiBase: NETWORK_URL, sessionUrl: '/auth/me', tokenUrl: '/auth/navbar-token', loginUrl: '/auth/login?next={path}', logoutUrl: '/auth/logout?next={url}', silentLogin: '/auth/login?silent=1&next={url}', links, history: { type: 'page', title: SITE_NAME } },
        footer: FOOTER, home: '/', navLinks: links,
        head: [appIcon.headTags({ site: 'events' }), UPDATES_FONT].join('\n'),
        body: `<div id="navbar-mount"></div>
<main id="main" class="page">
${frame.updatesBody({ service: 'events', siteName: SITE_NAME })}
</main>
<script src="${ovServe.url('shipped.js')}" defer></script>`,
    });
}

function renderHome({ siteUrl, apiUrl, stats = null }) {
    const nav = {
        service: 'events',
        apiBase: NETWORK_URL, sessionUrl: '/auth/me', tokenUrl: '/auth/navbar-token', loginUrl: '/auth/login?next={path}', logoutUrl: '/auth/logout?next={url}', silentLogin: '/auth/login?silent=1&next={url}',
        links: NAV_LINKS,
        history: { type: 'page', title: SITE_NAME },
    };
    const footer = FOOTER;
    return shell.page({
        name: SITE_NAME, service: 'events', lang: 'en',
        title: `${SITE_NAME}: durable events, signed webhooks and replay`,
        siteName: SITE_NAME,
        description: DESCRIPTION,
        canonical: `${siteUrl}/`,
        // A public page names its Markdown twin (openvibe-shared/agent-layer).
        agentLayer: true,
        llms: '/llms.txt',
        robots: 'index, follow',
        jsonLd: oneGraph([
            seo.jsonLd.website({ name: SITE_NAME, url: siteUrl, description: DESCRIPTION }),
            seo.jsonLd.softwareApp({ name: SITE_NAME, url: `${siteUrl}/`, description: DESCRIPTION, category: 'DeveloperApplication', keywords: ['event bus', 'webhooks', 'server-sent events', 'replay', 'dead-letter queue'] }),
            // The page itself, in the same graph: `summary` would make shell.js emit it as a second script.
            { ...seo.jsonLd.webPage({ name: SITE_NAME, url: `${siteUrl}/`, description: DESCRIPTION, siteUrl }), abstract: DESCRIPTION },
            seo.jsonLd.faq(FAQ.map(([q, a]) => ({ q, a }))),
            eventsJsonLd({ siteUrl, stats }),
            // The publisher the site's own WebSite node names by @id, so the reference resolves on the page.
            seo.jsonLd.organization(),
        ]),
        navbar: nav, footer, home: '/', navLinks: NAV_LINKS,
        head: [
            appIcon.headTags({ site: 'events' }),
            `<link rel="stylesheet" href="${ovServe.url('kit.css')}"><script src="${ovServe.url('kit-web.js')}" defer></script>`,
            `<link rel="stylesheet" href="${ovServe.url(showcase.STYLESHEET)}">`,
            HOME_STYLE(),
        ].join('\n'),
        body: `<div id="navbar-mount"></div>
<main id="main" class="page">
${sections({ apiUrl, stats })}
</main>`,
    });
}

/**
 * The page a browser gets for a path nothing serves: the site's own Frame, one way back, and no clue
 * about what was asked for. An API client keeps the problem document (server/app.js).
 */
function renderNotFound({ siteUrl = 'https://openvibe.events' } = {}) {
    const host = String(siteUrl).replace(/^https?:\/\//, '').replace(/\/.*$/, '');
    const links = NAV_LINKS;
    return shell.page({
        name: SITE_NAME, service: 'events', lang: 'en',
        title: `Page not found · ${SITE_NAME}`,
        siteName: SITE_NAME,
        description: `There is no page at this address on ${host}.`,
        robots: 'noindex, follow',
        navbar: { service: 'events', apiBase: NETWORK_URL, sessionUrl: '/auth/me', tokenUrl: '/auth/navbar-token', loginUrl: '/auth/login?next={path}', logoutUrl: '/auth/logout?next={url}', silentLogin: '/auth/login?silent=1&next={url}', links, history: { type: 'page', title: SITE_NAME } },
        footer: FOOTER, home: '/', navLinks: links,
        head: [
            appIcon.headTags({ site: 'events' }),
            `<link rel="stylesheet" href="${ovServe.url('kit.css')}"><script src="${ovServe.url('kit-web.js')}" defer></script>`,
            `<link rel="stylesheet" href="${ovServe.url(showcase.STYLESHEET)}">`,
        ].join('\n'),
        body: `<div id="navbar-mount"></div>
<main id="main" class="page">
${kit.pageHead({ title: `Page not found`, icon: 'live', back: { href: '/', label: 'Home' } })}
<p>There is no page at this address on ${esc(host)}. The link may be old or mistyped.</p>
<div class="sc-actions">
<a class="sc-btn sc-primary" href="/">${SITE_NAME} home</a>
<a class="sc-btn" href="${SOURCE}#readme">Developer guide</a>
</div>
</main>`,
    });
}

module.exports = { renderHome, renderUpdates, renderNotFound, HOME_CSP, DESCRIPTION, sections, NAV_LINKS };
