'use strict';
/**
 * The crawler behind the security suites (roadmap WS-R task 5): lists every route of the booted
 * Events app (walking Express's router stack, so a route added later is crawled without anyone
 * listing it), fills route parameters with seeded values, and requests each path as several
 * callers, reporting any response whose body or headers carry a value that caller must never see.
 * The realtime stream is read for a moment and then closed. Not a test itself (no .test.js).
 */

/** The path an Express 4 layer is mounted at ('' for app-level middleware), or null when it is a pattern. */
function mountPath(layer) {
    if (!layer.regexp || layer.regexp.fast_slash) return '';
    let src = layer.regexp.source.replace(/^\^/, '').replace(/\\\/\?\(\?=\\\/\|\$\)$/i, '').replace(/\/\?\(\?=\/\|\$\)$/i, '');
    let i = 0;
    src = src.replace(/\(\?:\(\[\^\\\/\]\+\?\)\)/g, () => `:${(layer.keys[i++] || {}).name || 'param'}`);
    src = src.replace(/\\\//g, '/').replace(/\\\./g, '.').replace(/\\-/g, '-');
    return /[\\^$()|[\]*+?]/.test(src) ? null : src;
}

/** Every route of the Express app behind `server` (an http.Server): [{ path, methods }]. */
function listRoutes(server) {
    const app = server.listeners('request').find((fn) => fn && fn._router);
    if (!app) throw new Error('no Express app on this server');
    const out = [];
    const walk = (stack, prefix) => {
        for (const layer of stack) {
            if (layer.route) {
                const methods = Object.keys(layer.route.methods).filter((m) => layer.route.methods[m]);
                for (const p of [].concat(layer.route.path)) if (typeof p === 'string') out.push({ path: prefix + p, methods });
            } else if (layer.handle && Array.isArray(layer.handle.stack)) {
                const mp = mountPath(layer);
                if (mp !== null) walk(layer.handle.stack, prefix + mp);
            } else {
                const mp = mountPath(layer);
                if (mp) out.push({ path: prefix + mp, methods: ['_all'] });
            }
        }
    };
    walk(app._router.stack, '');
    const seen = new Set();
    return out.filter((r) => { const k = `${r.methods.join(',')} ${r.path}`; if (seen.has(k)) return false; seen.add(k); return true; });
}

/** Concrete paths for a template: candidate i of every parameter, for each i (no cross product). */
function expand(template, values) {
    const names = [];
    const t = `/${template.replace(/^\/+/, '')}`.replace(/\*/g, 'x').replace(/:([A-Za-z0-9_]+)\??(\([^)]*\))?/g, (m, n) => { names.push(n); return `:${n}`; });
    if (!names.length) return [t];
    const lists = names.map((n) => values(n));
    const width = Math.max(...lists.map((l) => l.length));
    const paths = new Set();
    for (let i = 0; i < width; i++) {
        let j = 0;
        paths.add(t.replace(/:([A-Za-z0-9_]+)/g, () => { const l = lists[j++]; return encodeURIComponent(String(l[Math.min(i, l.length - 1)])); }));
    }
    return [...paths];
}

/** Every path for `method`: each route expanded, also with each of `queries` appended, plus `extra`. */
function pathsFor(routes, values, { method = 'get', queries = [], extra = [] } = {}) {
    const paths = new Set();
    for (const r of routes) {
        if (!r.methods.includes(method) && !r.methods.includes('_all')) continue;
        for (const p of expand(r.path, values)) {
            paths.add(p);
            for (const q of queries) if (!p.includes('?')) paths.add(`${p}?${q}`);
        }
    }
    for (const p of extra) paths.add(p);
    return [...paths];
}

/** The forms of a secret worth looking for: as is, URL-encoded, base64 and base64url. */
function forms(value) {
    const v = String(value);
    const out = new Set([v, encodeURIComponent(v)]);
    if (v.length >= 12) {
        out.add(Buffer.from(v).toString('base64').replace(/=+$/, ''));
        out.add(Buffer.from(v).toString('base64url'));
    }
    return [...out];
}

/** Which of `needles` ({ label: value }) a response ({ text, headers }) carries: [{ label, where }]. */
function leaks(res, needles) {
    const found = [];
    const h = res.headers;
    const headerText = [...(h && typeof h.entries === 'function' ? h.entries() : Object.entries(h || {}))].map(([k, v]) => `${k}: ${v}`).join('\n');
    for (const [label, value] of Object.entries(needles)) {
        if (!value) continue;
        for (const f of forms(value)) {
            if (res.text && res.text.includes(f)) { found.push({ label, where: 'body' }); break; }
            if (headerText.includes(f)) { found.push({ label, where: 'headers' }); break; }
        }
    }
    return found;
}

/**
 * Whether a Location points at this service: our own path, or the network's own address. A Location that
 * starts with a slash is our own path - unless it is protocol-relative ('//host' or '/\host'): a browser
 * follows those to another host, so a redirect to one is an outside target and the guard must not accept it.
 */
function localLocation(loc, network) {
    const l = String(loc || '');
    if (/^[/\\]{2}/.test(l)) return false;       // protocol-relative: another host
    if (l.startsWith('/')) return true;          // our own path
    const net = String(network || '').replace(/\/+$/, '');
    return l.startsWith(net + '/') || l === net;
}

/**
 * One request. The answer is told apart from a failure to read one:
 *   'read'       the body was read (an ordinary answer, a redirect, or a stream that ended on its own)
 *   'sampled'    a live stream we stopped reading on purpose after `streamMs`
 *   'unreadable' the reader failed before we chose to stop: the answer could not be read
 *   'timeout'    the answer did not come back in time
 *   'refused'    the request never reached the app
 * Only 'read' and 'sampled' are answers; the other three are not coverage.
 */
async function hit(base, method, p, { headers = {}, body, streamMs = 250, timeoutMs = 15000 } = {}) {
    const ac = new AbortController();
    const h = { ...headers };
    let b;
    const payload = typeof body === 'function' ? body(p) : body;   // a body per path, when the caller wants one
    if (payload !== undefined) { if (typeof payload === 'string') b = payload; else b = JSON.stringify(payload); h['content-type'] = h['content-type'] || 'application/json'; }
    let timedOut = false;
    let sampled = false;
    const deadline = setTimeout(() => { timedOut = true; ac.abort(); }, timeoutMs);
    let res;
    try {
        res = await fetch(base + p, { method, headers: h, body: b, redirect: 'manual', signal: ac.signal });
    } catch {
        clearTimeout(deadline);
        return { status: 0, headers: {}, text: '', how: timedOut ? 'timeout' : 'refused' };
    }
    let text = '';
    let how = 'read';
    try {
        if (String(res.headers.get('content-type') || '').includes('text/event-stream')) {
            const reader = res.body.getReader();
            const dec = new TextDecoder();
            const stop = setTimeout(() => { sampled = true; ac.abort(); }, streamMs);
            try {
                for (;;) { const { done, value } = await reader.read(); if (done) break; text += dec.decode(value, { stream: true }); }
            } catch {
                // A stream we cut on purpose is a sample; one that broke is unreadable; one that ran out of
                // time is a timeout. The three are not the same thing, and the crawler says which it was.
                how = sampled ? 'sampled' : (timedOut ? 'timeout' : 'unreadable');
            } finally {
                clearTimeout(stop);
            }
        } else {
            text = await res.text();
        }
    } catch {
        how = timedOut ? 'timeout' : 'unreadable';
    }
    clearTimeout(deadline);
    const location = res.headers.get('location');
    // A stream we cut that carried nothing: there was nothing to sample, so there was no answer.
    if (how === 'sampled' && !text) how = 'unreadable';
    // A success that announces a body and carries none: the body never came. A route that answers with its
    // status only (the release metrics collector) announces no body, so its answer stands; a status that says
    // there is no body (204, 304) is the route's own answer; a refusal with no body is the route's own refusal.
    if (how === 'read' && !text && res.status >= 200 && res.status < 300 && res.status !== 204 && res.status !== 304
        && res.headers.get('content-type')) how = 'unreadable';
    // A redirect that does not say where it points: the crawler cannot follow it, so it is not an answer.
    if (how === 'read' && res.status >= 300 && res.status < 400 && !location) how = 'unreadable';
    return { status: res.status, headers: res.headers, text, how, location: location || null };
}

/**
 * The number of requests this repo's crawler asks at a time. The crawler asks CRAWL_CONCURRENCY
 * requests at a time - the GET half and the write half go through the same crawler with the same
 * number in flight. This number is this repo's own measurement - the PR body of the change that
 * added this file carries the measurement behind them - and test/security-crawl-concurrency.test.js
 * measures the requests really in flight against it, so the claim cannot drift from the code again.
 */
const CRAWL_CONCURRENCY = 8;

/**
 * Requests every path as every caller ({ who: headers }). `needlesFor(who)` names what that caller
 * must never see. Resolves { found, answered, asked, missed, statuses, byPath, codes }.
 * An answer that could not be read - an unreadable body, a timeout, a refused request - is not an
 * answer: it is listed as missed. `codes` carries the problem code of every refusal, so the caller
 * of the crawler can tell the common parser's refusal from a route's own one.
 */
async function crawl(base, paths, people, needlesFor, { method = 'GET', body, headers: extra = {}, concurrency = CRAWL_CONCURRENCY, streamMs = 250, timeoutMs = 15000 } = {}) {
    const found = [];
    const statuses = {};
    const byPath = {};
    const codes = {};
    const redirects = {};          // every redirect and where it points: the sweep checks the target
    const howByPath = {};          // how every answer came: read, sampled, unreadable, timeout or refused
    let answered = 0;
    let asked = 0;
    const missed = [];
    for (const [who, headers] of Object.entries(people)) {
        const needles = needlesFor(who);
        const queue = [...paths];
        await Promise.all(Array.from({ length: concurrency }, async () => {
            while (queue.length) {
                const p = queue.shift();
                asked++;
                let r;
                try { r = await hit(base, method, p, { headers: { ...headers, ...extra }, body, streamMs, timeoutMs }); } catch { r = { status: 0, text: '', headers: {}, how: 'refused', location: null }; }
                const key = `${who} ${method} ${p}`;
                if (r.how === 'read' || r.how === 'sampled') answered++;
                else missed.push(key);
                howByPath[key] = r.how;
                if (r.location) redirects[key] = r.location;
                const cls = r.status ? `${String(r.status)[0]}xx` : 'none';
                statuses[cls] = (statuses[cls] || 0) + 1;
                byPath[key] = r.status;
                if (r.status >= 400) {
                    let code = null;
                    try { const j = JSON.parse(r.text); code = (j && typeof j.code === 'string') ? j.code : null; } catch { code = null; }
                    codes[key] = code;
                }
                for (const l of leaks(r, needles)) found.push(`${who}: ${method} ${p} → ${r.status} carries ${l.label} in its ${l.where}`);
            }
        }));
    }
    return { found, answered, asked, missed, statuses, byPath, codes, redirects, howByPath };
}

module.exports = { CRAWL_CONCURRENCY, mountPath, listRoutes, expand, pathsFor, forms, leaks, localLocation, hit, crawl };
