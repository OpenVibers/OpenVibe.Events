'use strict';
/**
 * Account export and deletion → Events (ADR-033; openvibe-sdk/account-data).
 *
 * Events is the bus: it stores the events the services publish, and two of its columns name a person — the actor (the
 * SubjectRef of whoever caused the event) and the subject (what the event is about). The payload is the publishing
 * service's record, and the platform's redaction mechanism (server/redaction.js) is what takes a copy of it back.
 *
 *   export   the events the person caused and the events about them: the envelope (id, type, source, subject,
 *            visibility, timestamps), never the payload — that is the publisher's record and may name other people.
 *   erase    the events the person caused and the events about them become tombstones, exactly as a redaction does:
 *            the payload goes and the actor becomes the producer, so no person stays linked to them. The envelope keeps
 *            its id, seq, type, subject and timestamps, so the log stays continuous and the replay tier stays in step.
 *            Both tiers are answered: the hot store and the replay archive (its body holds the actor, so its rows are
 *            opened to find it).
 *
 * Telemetry samples that name a person are covered by the SDK itself (telemetry.json, then subject NULL).
 */
const { createAccountData, TOPICS } = require('openvibe-sdk/account-data');
const archive = require('./archive');
const redaction = require('./redaction');

const TABLES = [];

// The envelope the person gets: the event's place in the log, not what it carried.
const ENVELOPE = ['id', 'seq', 'event_type', 'source', 'subject_type', 'subject_id', 'visibility', 'project_id', 'occurred_at', 'received_at'];
const ROW_LIMIT = 5000;

/** The person in a SubjectRef JSON column: {type: 'user', id: 'usr_…'}. */
function actorIs(row, subject) {
    if (!row || !row.actor) return false;
    let a = null;
    try { a = typeof row.actor === 'string' ? JSON.parse(row.actor) : row.actor; } catch { return false; }
    return Boolean(a) && a.type === 'user' && a.id === subject;
}

/** The event is about the person. */
function subjectIs(row, subject) {
    return row && row.subject_type === 'user' && row.subject_id === subject;
}

/** Newest first, the record id breaking a tie, so a cut at the cap is the same cut every time. */
const newestFirst = (a, b) => (Number(b.received_at) - Number(a.received_at)) || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0);

/** The events that name the person, in the hot store: at most `limit` of them, newest first. */
async function hotRows(db, subject, limit) {
    return await db.many(
        `SELECT ${ENVELOPE.join(', ')} FROM events
         WHERE (actor::jsonb ->> 'type' = 'user' AND actor::jsonb ->> 'id' = $1) OR (subject_type = 'user' AND subject_id = $1)
         ORDER BY received_at DESC, id DESC LIMIT ${Number(limit)}`, [subject]);
}

const ARCHIVE_PAGE = 1000;

/**
 * The events that name the person, in the replay tier: the actor lives in the packed body, so the rows are opened.
 * Read newest first a page at a time, stopping once `limit` of the person's rows are found (all of them without one).
 */
async function archivedRows(db, subject, limit = Infinity) {
    const out = [];
    let after = null;
    while (out.length < limit) {
        const page = after
            ? await db.many(`SELECT * FROM events_archive WHERE redacted_at IS NULL AND (received_at < $1 OR (received_at = $1 AND id < $2))
                ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`, [after.received_at, after.id])
            : await db.many(`SELECT * FROM events_archive WHERE redacted_at IS NULL ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`);
        for (const a of page) {
            const r = archive.unpack(a);
            if ((actorIs(r, subject) || subjectIs(r, subject)) && out.length < limit) out.push(r);
        }
        if (page.length < ARCHIVE_PAGE) break;
        after = page[page.length - 1];
    }
    return out.sort(newestFirst);
}

/**
 * One export file from a section read with one row more than the cap: the extra row only proves that the cap cut the
 * section, so the file says so (truncated) and the README names it. Exactly `cap` rows is complete; no rows, no file.
 */
function section(name, rows, cap, shape = (r) => r) {
    if (!rows.length) return null;
    return { name, content: rows.slice(0, cap).map(shape), truncated: rows.length > cap };
}

/**
 * The person's part of an account export: the envelope of the events they caused and the events about them, in the
 * hot store and the replay tier, and the agent tasks they claimed. Each section is cut at the SDK's row limit; a
 * section that fails to read throws, so the export is retried instead of sent without it.
 *
 * The sections are read in one read-only REPEATABLE READ transaction, so every read sees the same snapshot. Under the
 * default READ COMMITTED each statement had its own: a retention prune (store.js moveBatch) committing between the hot
 * read and the replay read put the moved events in both files, and read the other way round in neither.
 */
async function extraExport(db, subject, { rowLimit = ROW_LIMIT } = {}) {
    const cap = Number(rowLimit) || ROW_LIMIT;
    const envelope = (r) => Object.fromEntries(ENVELOPE.map((c) => [c, r[c] === undefined ? null : r[c]]));
    return await db.tx(async (t) => {
        const hot = await hotRows(t, subject, cap + 1);
        const archived = await archivedRows(t, subject, cap + 1);
        // Agent-bridge tasks this person claimed: ids and outcomes only, never payloads or result bodies
        // (the publisher's record, as with event payloads above).
        const tasks = await t.many(
            `SELECT id, kind, status, revision, outcome, created_at, completed_at FROM agent_tasks
             WHERE claimed_by = $1 ORDER BY created_at, id LIMIT ${cap + 1}`, [subject]);
        return [
            section('events.json', hot, cap),
            section('events-replay.json', archived, cap, envelope),
            section('agent-tasks.json', tasks, cap),
        ].filter(Boolean);
    }, { isolation: 'repeatable read', readOnly: true });
}

/** Turn the person's events into tombstones, as a redaction does: the payload goes, the actor becomes the producer. */
async function extraErase(t, subjects, counts) {
    const now = Date.now();
    for (const subject of subjects) {
        const by = `account-deletion:${subject}`;
        const hot = await t.many('SELECT * FROM events WHERE (actor::jsonb ->> \'type\' = \'user\' AND actor::jsonb ->> \'id\' = $1) OR (subject_type = \'user\' AND subject_id = $1) FOR UPDATE', [subject]);
        for (const r of hot) {
            const cols = redaction.tombstone(r, { by, at: now });
            await t.exec('UPDATE events SET payload = $1, actor = $2, size_bytes = $3, redacted_at = $4, redacted_by = $5 WHERE id = $6',
                [cols.payload, cols.actor, cols.size_bytes, cols.redacted_at, cols.redacted_by, r.id]);
        }
        counts.add(counts.erased, 'events', hot.length);
        // The replay tier: the body holds the actor, so its rows are opened, tombstoned and packed again.
        const archived = await archivedRows(t, subject);
        for (const r of archived) {
            const cols = redaction.tombstone(r, { by, at: now });
            // The replay tier keeps the redaction's who in the packed body; the table itself has only the marker.
            await t.exec('UPDATE events_archive SET body = $1, redacted_at = $2 WHERE id = $3',
                [archive.pack({ ...r, ...cols }), cols.redacted_at, r.id]);
        }
        counts.add(counts.erased, 'events_replay', archived.length);
        // The agent bridge's own rows naming this person as a worker: batches and idempotency records go;
        // tasks release any live claim and lose the linkage (a submitted outcome stands, unlinked).
        const batches = await t.many('SELECT batch_id FROM agent_batches WHERE worker = $1', [subject]);
        if (batches.length) await t.exec('DELETE FROM agent_batches WHERE worker = $1', [subject]);
        counts.add(counts.erased, 'agent_batches', batches.length);
        const requests = await t.many('SELECT request_id FROM agent_requests WHERE worker = $1', [subject]);
        if (requests.length) await t.exec('DELETE FROM agent_requests WHERE worker = $1', [subject]);
        counts.add(counts.erased, 'agent_requests', requests.length);
        const mine = await t.many('SELECT id FROM agent_tasks WHERE claimed_by = $1', [subject]);
        if (mine.length) {
            await t.exec(`UPDATE agent_tasks SET claimed_by = NULL, claim_token_hash = NULL, lease_expires_at = NULL,
                status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END, updated_at = $2 WHERE claimed_by = $1`, [subject, now]);
        }
        counts.add(counts.erased, 'agent_tasks', mine.length);
    }
}

function create({ db, log = console } = {}) {
    return createAccountData({ db, service: 'events', tables: TABLES, extraExport, extraErase, log });
}

module.exports = { create, TABLES, TOPICS, extraExport, extraErase };
