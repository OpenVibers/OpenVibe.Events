'use strict';
/**
 * Realtime gateway (SSE), inside this service until ADR-005 decides where Realtime lives.
 *
 *   GET /realtime/stream?topics=live.stream.*,network.notification.*
 *
 * Who is asking (server/auth.js realtimeViewer): a realtime ticket (?ticket=, two minutes, single use,
 * minted by Network for the signed-in person: how pages on every OpenVibe site open a stream without a
 * third-party cookie), a Bearer user or service token, the ov_token cookie, or nobody.
 *
 * Every message is `id: <cursor>` (ADR-042 decision 7) + `data: {"event":<envelope>}`; there is no sequence
 * number (a client dedupes on event.event_id). Visibility decides who sees an event:
 *   public    anyone subscribed to a matching topic (signed-out visitors too, unless disabled)
 *   subject   only the user whose subject id is the event's actor.id or its subject.id (subject
 *             type user); a guessed topic yields nothing for anyone else. A person's topic is an
 *             event type with this visibility (network.notification.*, ADR-005 amendment 2), never
 *             a `user:<id>` name (not a valid pattern)
 *   internal  service principals (token with events.event.read) only, never a browser
 * Developer-app events (app.<project_key>.*, events.app.publish) are never streamed here, to anyone.
 *
 * Resume: `Last-Event-ID` (or ?last_event_id=) is an opaque cursor; anything else (a bare number included) is not a
 * position and is ignored, so the stream starts at the head. Missed
 * events are replayed first, from the replay tier and then the hot store (ADR-042 decision 8); when the
 * cursor is older than both — or belongs to another retention epoch — an `event: gap` message comes
 * first, so the client knows to refetch state.
 * Heartbeat comment every 25 s.
 *
 * Public replay window: a browser (signed out or signed in) is replayed `public` events received in
 * the last REALTIME_PUBLIC_REPLAY_SECONDS (300) only, enough to ride out a reconnect. Anything
 * older comes as `event: gap` with reason `public_window`, so the stream cannot be used to page
 * through a month of public history (chat lines among it). `subject` events addressed to the viewer,
 * and service viewers, keep the whole retention. Redacted events (server/redaction.js) are
 * replayed as their tombstones.
 */
const { http } = require('openvibe-contracts');
const topics = require('./topics');
const cursor = require('./cursor');
const { rowToEnvelope } = require('./store');

const ORIGIN_RE = /^https:\/\/(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*openvibe\.[a-z]{2,63}$/;
// Every first-party origin the service manifests declare (openvibe-contracts manifests/services/*.json `domains`),
// exact https origins only: the sites not named openvibe.* (open.shoes, openre.stream, …) get the live release feed
// too. 11-02: open.shoes's footer was refused ("No 'Access-Control-Allow-Origin'"). As Network's first-party-origins.js.
const HOST_RE = /^(?=.{1,253}$)([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;
let manifestOriginSet = null;
function manifestOrigins() {
    if (manifestOriginSet) return manifestOriginSet;
    const out = new Set();
    const manifests = (require('openvibe-contracts').services || {}).manifests || [];
    for (const m of manifests) {
        for (const d of m.domains || []) {
            const host = String(d || '').trim().toLowerCase();
            if (HOST_RE.test(host)) out.add(`https://${host}`);
        }
    }
    manifestOriginSet = out;
    return out;
}
const MAX_BUFFERED = 1024 * 1024; // a client this far behind is dropped; it resumes with Last-Event-ID

function createRealtime({ store, auth, config, clock = { now: () => Date.now() }, log = console }) {
    const opts = config.realtime;
    const conns = new Set();
    let heartbeat = null;

    function originAllowed(origin) {
        return typeof origin === 'string' && (ORIGIN_RE.test(origin) || manifestOrigins().has(origin) || opts.extraOrigins.includes(origin));
    }

    /** CORS for browser EventSource({ withCredentials: true }) from https://*.openvibe.* and the manifests' domains only. */
    function cors(req, res, next) {
        const origin = req.headers.origin;
        res.setHeader('Vary', 'Origin');
        if (origin && originAllowed(origin)) {
            res.setHeader('Access-Control-Allow-Origin', origin);
            res.setHeader('Access-Control-Allow-Credentials', 'true');
            if (req.method === 'OPTIONS') {
                res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
                res.setHeader('Access-Control-Allow-Headers', 'Authorization, Last-Event-ID, Cache-Control');
                res.setHeader('Access-Control-Max-Age', '600');
                return res.status(204).end();
            }
        } else if (req.method === 'OPTIONS') {
            return res.status(204).end();
        }
        return next();
    }

    function visibleTo(viewer, row) {
        // Developer-app events (and anything sandbox) never reach realtime: apps pull or subscribe.
        if (row.project_id || (row.env && row.env !== 'production')) return false;
        if (row.visibility === 'public') return true;
        if (viewer.kind === 'service') return true;
        if (row.visibility !== 'subject' || viewer.kind !== 'user' || !viewer.subjectId) return false;
        let actor = null;
        try { actor = JSON.parse(row.actor); } catch { actor = null; }
        if (actor && actor.type === 'user' && actor.id === viewer.subjectId) return true;
        return row.subject_type === 'user' && row.subject_id === viewer.subjectId;
    }

    function write(conn, chunk) {
        if (conn.closed) return;
        conn.res.write(chunk);
        if (conn.res.writableLength > MAX_BUFFERED) {
            log.warn('[realtime] dropping a slow client');
            close(conn);
        }
    }

    function sendEvent(conn, row) {
        conn.lastSeq = row.seq;
        write(conn, `id: ${cursor.encode(row.seq, conn.epoch)}\ndata: ${JSON.stringify({ event: rowToEnvelope(row) })}\n\n`);
    }

    function sendGap(conn, gap) {
        write(conn, `event: gap\ndata: ${JSON.stringify(gap)}\n\n`);
    }

    function close(conn) {
        if (conn.closed) return;
        conn.closed = true;
        conns.delete(conn);
        try { conn.res.end(); } catch { /* already gone */ }
    }

    function parseTopics(raw) {
        const list = String(raw || '').split(',').map(s => s.trim()).filter(Boolean);
        return [...new Set(list)];
    }

    async function handler(req, res) {
        const ctx = req.ov;
        const wanted = parseTopics(req.query.topics);
        if (!wanted.length) return http.sendProblem(res, 400, 'realtime.bad_request', { detail: 'topics=<pattern>[,<pattern>] is required', ctx });
        if (wanted.length > opts.maxTopics) {
            return http.sendProblem(res, 400, 'realtime.too_many_topics', { detail: `at most ${opts.maxTopics} topics per connection`, ctx });
        }
        const bad = wanted.find(t => !topics.isValidPattern(t));
        if (bad) return http.sendProblem(res, 400, 'realtime.bad_topic', { detail: `invalid topic pattern ${bad}`, ctx });

        const viewer = await auth.realtimeViewer(req);
        if (viewer.error) return http.sendProblem(res, viewer.error.status, viewer.error.code, { detail: viewer.error.detail, ctx });
        if (viewer.kind === 'anonymous' && !opts.allowAnonymous) {
            return http.sendProblem(res, 401, 'token.missing', { detail: 'sign in to open a realtime stream', ctx });
        }
        if (conns.size >= opts.maxConnections) {
            res.setHeader('Retry-After', '10');
            return http.sendProblem(res, 503, 'realtime.over_capacity', { detail: 'too many realtime connections, retry shortly', ctx });
        }

        const epoch = await store.epoch();
        const rawLast = req.headers['last-event-id'] ?? req.query.last_event_id;
        // Only a cursor is a position (ADR-042 decision 7); anything else is ignored and the stream starts at the head.
        let lastId = null;
        let epochMismatch = false;
        if (rawLast != null) {
            const decoded = cursor.decode(String(rawLast).trim());
            if (decoded) { lastId = decoded.seq; epochMismatch = decoded.epoch !== epoch; }
        }

        res.status(200);
        res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
        res.setHeader('Cache-Control', 'no-cache, no-transform');
        res.setHeader('Connection', 'keep-alive');
        res.setHeader('X-Accel-Buffering', 'no');
        res.flushHeaders();
        req.socket.setTimeout(0);
        req.socket.setNoDelay(true);

        // The connection takes its slot and joins the fan-out before the first await, so the cap holds and nothing
        // published during the catch-up is lost: those rows wait in `pending` and follow the replay, skipping what it sent.
        const conn = { res, viewer, patterns: wanted, lastSeq: lastId, epoch, pending: [], closed: false };
        conns.add(conn);
        res.on('close', () => close(conn));
        write(conn, `retry: 3000\n: connected ${viewer.kind}\n\n`);
        try {
            if (lastId == null) conn.lastSeq = await store.lastSeq();
            if (lastId != null) {
                const latest = await store.lastSeq();
                const oldest = await store.oldestSeq();
                let at = lastId;   // where the replay starts
                if (epochMismatch) {
                    // The hot store was truncated or re-imported: the cursor's position belongs to a previous epoch
                    // and cannot be mapped. The gap is the signal; the retained events then replay.
                    sendGap(conn, { reason: 'epoch', from_seq: 1, to_seq: Math.max(oldest - 1, 0), latest_seq: latest });
                    at = Math.max(oldest - 1, 0);
                } else if (lastId > latest) {
                    sendGap(conn, { reason: 'cursor_ahead', from_seq: latest + 1, to_seq: lastId, latest_seq: latest });
                    at = latest;
                } else if (lastId < oldest - 1) {
                    sendGap(conn, { reason: 'retention', from_seq: lastId + 1, to_seq: oldest - 1, latest_seq: latest });
                    at = oldest - 1;
                }
                // Browsers: public events older than the window are not replayed (a gap says so).
                const publicFrom = viewer.kind === 'service' ? 0
                    : opts.publicReplaySeconds > 0 ? await store.firstSeqSince(clock.now() - opts.publicReplaySeconds * 1000) : latest + 1;
                if (at < publicFrom - 1) {
                    sendGap(conn, { reason: 'public_window', from_seq: at + 1, to_seq: publicFrom - 1, latest_seq: latest, window_seconds: opts.publicReplaySeconds });
                    // Signed out, only public events are visible: nothing before the window to scan.
                    if (viewer.kind === 'anonymous') at = publicFrom - 1;
                }
                const accept = (row) => visibleTo(viewer, row) && !(row.visibility === 'public' && row.seq < publicFrom);
                const { rows, cursor: scanned } = await store.scan(at, {
                    patterns: wanted, limit: opts.replayMax, scanMax: opts.replayMax * 50, accept,
                });
                for (const row of rows) sendEvent(conn, row);
                if (scanned < latest) {
                    // Replay stopped at its limit: everything after `scanned` is reported as a gap.
                    sendGap(conn, { reason: 'replay_limit', from_seq: scanned + 1, to_seq: latest, latest_seq: latest });
                }
                // The replay may have sent rows committed after `latest` was read (on this process or another): the
                // position never moves back below them, or the live fan-out (pending, the store tail) sends them again.
                conn.lastSeq = rows.length ? Math.max(latest, rows[rows.length - 1].seq) : latest;
            }
        } catch (err) {
            // The headers are sent: a failed catch-up can only end the stream (the client reconnects with its Last-Event-ID).
            log.error(`[realtime] catch-up failed: ${err.message}`);
            close(conn);
            return undefined;
        }
        const pending = conn.pending;
        conn.pending = null;
        for (const row of pending) if (row.seq > conn.lastSeq) sendEvent(conn, row);
        return undefined;
    }

    /** Sends rows (in seq order) to every connection that matches and may see them; a row at or below a connection's position is skipped. */
    function fanOut(rows) {
        if (!conns.size) return;
        for (const row of rows) {
            for (const conn of conns) {
                if (conn.closed || (!conn.pending && row.seq <= conn.lastSeq)) continue;
                if (!conn.patterns.some(p => topics.matches(p, row.event_type))) continue;
                if (!visibleTo(conn.viewer, row)) continue;
                if (conn.pending) conn.pending.push(row);
                else sendEvent(conn, row);
            }
        }
    }

    // The store tail (REALTIME_STORE_TAIL_MS > 0, off by default): live events come from the store in seq order, never
    // from the rows a publish or a carrier hands over. Two replicas on one database then send each connection the same
    // committed order: a remote signal that arrives after a later local row is neither dropped (a connection's position
    // only moves forward) nor sent twice, and the poll delivers when a signal is lost. A seq is taken under a row lock
    // held to the commit (store.js nextSeq), so once a row is visible every lower seq is too and the tail skips nothing.
    const tailMs = opts.storeTailMs || 0;
    const TAIL_PAGE = 500;
    let tailSeq = null;       // the last seq the tail fanned out (or skipped while nobody listened)
    let tailing = null;       // the read in flight; a kick during it asks for one more pass
    let tailAgain = false;
    let tailTimer = null;
    let stopped = false;

    async function tailPass() {
        if (tailSeq == null) {
            // The starting position. Read at boot before anyone connects; when that read failed and streams opened
            // since, start no later than the lowest of their positions, once none is still catching up.
            const head = await store.lastSeq();
            const open = [...conns];
            if (open.some((c) => c.pending || c.lastSeq == null)) return false;
            tailSeq = Math.min(head, ...open.map((c) => c.lastSeq));
            return open.length > 0;
        }
        if (!conns.size) {
            const head = await store.lastSeq();
            // A connection that joined during the read reads its own position after joining: keep scanning for it.
            if (!conns.size) { tailSeq = Math.max(tailSeq, head); return false; }
        }
        const { rows, cursor: scanned } = await store.scan(tailSeq, { limit: TAIL_PAGE, scanMax: TAIL_PAGE });
        if (stopped) return false;
        fanOut(rows);
        tailSeq = Math.max(tailSeq, scanned);
        return rows.length >= TAIL_PAGE;
    }

    function kick() {
        if (stopped) return Promise.resolve();
        if (tailing) { tailAgain = true; return tailing; }
        tailing = (async () => {
            do {
                tailAgain = false;
                // A failed read moves nothing: the next kick or poll reads the same rows again.
                try { if (await tailPass()) tailAgain = true; } catch (err) { log.warn(`[realtime] store tail: ${err.message}`); break; }
            } while (tailAgain && !stopped);
        })().finally(() => { tailing = null; });
        return tailing;
    }

    /** Called after a publish commits (or a carrier brings another process's rows), with the rows in seq order. */
    function publish(rows) {
        if (tailMs > 0) { kick(); return; }
        fanOut(rows);
    }

    function start() {
        heartbeat = setInterval(() => {
            for (const conn of conns) write(conn, ': hb\n\n');
        }, opts.heartbeatMs);
        heartbeat.unref?.();
        if (tailMs > 0) {
            kick();   // the starting position, read before the server listens
            tailTimer = setInterval(kick, tailMs);
            tailTimer.unref?.();
        }
    }

    async function stop() {
        stopped = true;
        clearInterval(heartbeat);
        clearInterval(tailTimer);
        for (const conn of [...conns]) close(conn);
        if (tailing) await tailing;
    }

    return { cors, handler, publish, kick, start, stop, count: () => conns.size, visibleTo, originAllowed };
}

module.exports = { createRealtime };
