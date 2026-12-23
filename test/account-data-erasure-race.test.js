'use strict';
/**
 * Events' account export and erasure (server/account-data.js) against what other writers and publishers do:
 *
 * - A payload PostgreSQL's jsonb refuses (a "\u0000" escape, which any publisher may send) must not fail the
 *   export or the erasure of anyone: the payload actor is found from the text, never by casting the column.
 * - Two erasures at once (a slow one whose delivery timed out, and the next deletion delivered meanwhile): the one
 *   that commits second must not write back the replay row it read before the first committed, which put the first
 *   person back as the tombstone's subject.
 * - The replay tier is read a page at a time, never all of it in one query.
 */
const assert = require('assert');
const { testDb } = require('./db');
const { create, extraErase } = require('../server/account-data');
const archive = require('../server/archive');

const A = 'usr_01JZ0000000000000000000AAA';
const B = 'usr_01JZ0000000000000000000BBB';
const ARCHIVE_PAGE = 1000;

let seq = 0;
const counts = () => ({ erased: {}, retained: {}, add(o, k, n) { if (n) o[k] = (o[k] || 0) + n; } });

async function insertEvent(db, { id, actor, subjectType, subjectId, payload, receivedAt = 1 }) {
    await db.exec(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher)
        VALUES ($1, $2, 'chat.message.created', 1, 'chat', $3, $4, $5, 'trace-1', 'important', 'internal', '2026-10-01T00:00:00.000Z', $6, $7, 1, 'chat')`,
    [id, ++seq, JSON.stringify(actor), subjectType, subjectId, receivedAt, payload]);
}

function archivedRow({ id, actor, subjectType, subjectId, payload, receivedAt = 1 }) {
    return {
        id, seq: ++seq, event_type: 'chat.message.created', source: 'chat', subject_type: subjectType, subject_id: subjectId,
        visibility: 'internal', project_id: null, env: 'production', received_at: receivedAt, redacted_at: null, redacts: 0,
        version: 1, actor: JSON.stringify(actor), subject_revision: null, trace_id: 'trace-1', priority: 'important',
        occurred_at: '2026-10-01T00:00:00.000Z', payload, hops: 1, publisher: 'chat', request_id: null, size_bytes: 10, redacted_by: null,
    };
}

async function insertArchived(db, fields) {
    const row = archivedRow(fields);
    await db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacted_at, redacts, body, archived_at)
        VALUES ($1, $2, 1, $3, $4, $5, $6, $7, null, 'production', $8, null, 0, $9, 1)`,
    [row.id, row.seq, row.event_type, row.source, row.subject_type, row.subject_id, row.visibility, row.received_at, archive.pack(row)]);
}

const replayRow = async (db, id) => archive.unpack(await db.one('SELECT * FROM events_archive WHERE id = $1', [id]));

/** `t` with a hook after every query that reads the replay tier's pages (not the single-row lock). */
function onArchivePage(t, hook) {
    return new Proxy(t, {
        get(o, k) {
            if (k === 'many') {
                return async (q, v) => {
                    const out = await o.many(q, v);
                    if (/FROM events_archive/.test(q) && !/FOR UPDATE/.test(q)) await hook(out, q);
                    return out;
                };
            }
            const f = o[k];
            return typeof f === 'function' ? f.bind(o) : f;
        },
    });
}

async function reset(db) {
    await db.exec('DELETE FROM events');
    await db.exec('DELETE FROM events_archive');
}

(async () => {
    const d = await testDb();
    const onPg = (process.env.EVENTS_TEST_STORE || 'pglite') === 'pg';
    try {
        const accountData = create({ db: d.db, log: { log() {}, warn() {}, error() {} } });

        // 1. A payload jsonb refuses, published by anyone, sits in the hot store beside Ada's events.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000N01', actor: { type: 'app', id: 'app_01JZ0000000000000000000APP' }, subjectType: 'chat_message', subjectId: 'cm_9', payload: JSON.stringify({ note: 'a\u0000b' }), receivedAt: 5 });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000N02', actor: { type: 'user', id: A }, subjectType: 'chat_message', subjectId: 'cm_1', payload: '{"message":"hello"}', receivedAt: 4 });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000N03', actor: { type: 'service', id: 'ai' }, subjectType: 'service', subjectId: 'ai', payload: JSON.stringify({ kind: 'ai_run', site: 'ai', actor: { subject_id: A, show_my_ai_activity: true }, counts: { actions: 1 } }), receivedAt: 3 });
        // Her id only mentioned in a payload (not as its actor): neither hers to export nor to erase.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000N04', actor: { type: 'user', id: B }, subjectType: 'chat_message', subjectId: 'cm_2', payload: JSON.stringify({ message: `hi ${A}` }), receivedAt: 6 });
        const part = await accountData.exportPart(A);
        const hot = part.files.find((f) => f.name === 'events.json');
        assert.ok(hot, 'the export answers despite a payload jsonb refuses');
        assert.deepStrictEqual(hot.content.map((r) => r.id), ['evt_01JZ0000000000000000000N02', 'evt_01JZ0000000000000000000N03'], 'her events only, newest first');
        assert.deepStrictEqual(Object.keys(hot.content[0]).sort(), ['event_type', 'id', 'occurred_at', 'project_id', 'received_at', 'seq', 'source', 'subject_id', 'subject_type', 'visibility'], 'the envelope only, never actor or payload');
        // A cut at the row limit is still a cut at her rows, not at rows that only mention her.
        const capped = await (require('../server/account-data').extraExport)(d.db, A, { rowLimit: 1 });
        const cappedHot = capped.find((f) => f.name === 'events.json');
        assert.deepStrictEqual([cappedHot.content.map((r) => r.id), cappedHot.truncated], [['evt_01JZ0000000000000000000N02'], true]);
        await d.db.tx(async (t) => extraErase(t, [A], counts()));
        const after = Object.fromEntries((await d.db.many('SELECT id, redacted_by, payload FROM events')).map((r) => [r.id, r]));
        assert.strictEqual(after.evt_01JZ0000000000000000000N02.redacted_by, 'account-deletion');
        assert.strictEqual(after.evt_01JZ0000000000000000000N03.redacted_by, 'account-deletion', 'her payload actor is erased');
        assert.strictEqual(after.evt_01JZ0000000000000000000N04.redacted_by, null, 'a mere mention is not hers');
        assert.strictEqual(after.evt_01JZ0000000000000000000N01.redacted_by, null);
        console.log('  ok   a payload jsonb refuses fails neither export nor erasure');

        // 2. Erasing Bea read the replay row (Bea its actor, Ada its subject) before Ada's erasure, beside it, committed.
        await reset(d.db);
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000R01', actor: { type: 'user', id: B }, subjectType: 'user', subjectId: A, payload: '{"message":"for ada"}' });
        await d.db.tx(async (t) => {
            let once = false;
            const beside = onArchivePage(t, async () => {
                if (once) return;
                once = true;
                await extraErase(t, [A], counts());   // what the other erasure committed meanwhile
            });
            await extraErase(beside, [B], counts());
        });
        let r = await replayRow(d.db, 'evt_01JZ0000000000000000000R01');
        assert.deepStrictEqual([r.subject_type, r.subject_id], ['service', 'chat'], 'Ada stays scrubbed: the stale copy is not written back');
        assert.strictEqual(JSON.parse(r.payload).redacted_by, 'account-deletion');
        console.log('  ok   an erasure does not write back a replay row another erasure rewrote');

        // 3. The same with two real transactions (PostgreSQL): Ada's erasure holds its commit until Bea's has read the page.
        if (onPg) {
            await reset(d.db);
            await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000R02', actor: { type: 'user', id: B }, subjectType: 'user', subjectId: A, payload: '{"message":"for ada"}' });
            let wrote; const adaWrote = new Promise((res) => { wrote = res; });
            let release; const pageRead = new Promise((res) => { release = res; });
            const ada = d.db.tx(async (t) => {
                const tracked = new Proxy(t, { get(o, k) {
                    if (k === 'exec') return async (q, v) => { const out = await o.exec(q, v); if (/UPDATE events_archive/.test(q)) wrote(); return out; };
                    const f = o[k]; return typeof f === 'function' ? f.bind(o) : f;
                } });
                await extraErase(tracked, [A], counts());
                await pageRead;
            });
            await adaWrote;
            const bea = d.db.tx(async (t) => extraErase(onArchivePage(t, async () => release()), [B], counts()));
            await Promise.all([ada, bea]);
            r = await replayRow(d.db, 'evt_01JZ0000000000000000000R02');
            assert.deepStrictEqual([r.subject_type, r.subject_id], ['service', 'chat'], 'Ada is not the subject again after Bea\'s erasure commits');
            console.log('  ok   two erasures at once leave no erased person in a replay tombstone');
        } else {
            console.log('  --   two real transactions at once: PostgreSQL only (npm run test:pg runs it)');
        }

        // 4. The replay tier is paged: a tier larger than a page is never read whole, and her row on the last page is erased.
        await reset(d.db);
        const filler = archivedRow({ id: 'x', actor: { type: 'service', id: 'chat' }, subjectType: 'chat_message', subjectId: 'cm_0', payload: '{}' });
        await d.db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacted_at, redacts, body, archived_at)
            SELECT 'evt_fill_' || lpad(g::text, 6, '0'), 100000 + g, 1, 'chat.message.created', 'chat', 'chat_message', 'cm_0', 'internal', null, 'production', 1000 + g, null, 0, $1, 1
            FROM generate_series(1, ${2 * ARCHIVE_PAGE + 500}) g`, [archive.pack(filler)]);
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000P01', actor: { type: 'user', id: A }, subjectType: 'chat_message', subjectId: 'cm_1', payload: '{"message":"oldest"}', receivedAt: 1 });
        let largest = 0;
        const c = counts();
        await d.db.tx(async (t) => extraErase(onArchivePage(t, async (rows) => { largest = Math.max(largest, rows.length); }), [A], c));
        assert.ok(largest > 0 && largest <= ARCHIVE_PAGE, `one read of the replay tier returned ${largest} rows (at most ${ARCHIVE_PAGE})`);
        assert.strictEqual(c.erased.events_replay, 1);
        r = await replayRow(d.db, 'evt_01JZ0000000000000000000P01');
        assert.strictEqual(JSON.parse(r.payload).redacted_by, 'account-deletion', 'her row past the first pages is erased');
        console.log('  ok   the replay tier is read a page at a time');

        console.log('account-data erasure race: passed');
    } finally {
        await d.close();
    }
})().catch((err) => {
    console.error(err);
    process.exit(1);
});
