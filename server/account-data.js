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
 *            opened to find it), rows a producer had already redacted included (their subject column may still be the
 *            person). The tombstone's redacted_by is the bare `account-deletion`: the marker travels in every read,
 *            replay and delivery of the tombstone, so it never names the person. Tombstones of earlier erasures that
 *            wrote `account-deletion:<subject>` (older markers) are finished on the next erasure in both tiers — marker
 *            stripped, a subject that is the person named in it scrubbed — and the outbound envelope strips such a
 *            marker and scrubs such a subject meanwhile (redaction.outboundPayload, redaction.outboundSubject).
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

/** The payload names the person as its actor (a consented identity inside the publisher's record,
 *  e.g. a pre-enforcement ai.activity row): like the envelope actor, it is theirs to export and
 *  erase in both tiers, even though publish now keeps activity anonymous. Shapes seen in the wild:
 *  the pinned ai.activity consent object {subject_id, show_my_ai_activity}, the legacy envelope
 *  SubjectRef {type:'user', id}, and the legacy bare string id. */
function payloadActorIs(row, subject) {
    if (!row || !row.payload) return false;
    let p = null;
    try { p = typeof row.payload === 'string' ? JSON.parse(row.payload) : row.payload; } catch { return false; }
    const a = p && p.actor;
    if (typeof a === 'string') return a === subject;
    if (!a || typeof a !== 'object') return false;
    return a.subject_id === subject || (a.type === 'user' && a.id === subject);
}

/**
 * The hot rows that may name the person: by the actor or subject column, or by a payload whose text holds their id
 * (payloadActorIs then decides). The payload is never cast to jsonb here: PostgreSQL's jsonb refuses text that JSON
 * accepts (a "\u0000" escape any publisher, a developer app included, may send), and one such row anywhere in the
 * table failed every export and erasure.
 */
const HOT_CANDIDATE = `((actor::jsonb ->> 'type' = 'user' AND actor::jsonb ->> 'id' = $1) OR (subject_type = 'user' AND subject_id = $1) OR strpos(payload, $1) > 0)`;

/** Newest first, the record id breaking a tie, so a cut at the cap is the same cut every time. */
const newestFirst = (a, b) => (Number(b.received_at) - Number(a.received_at)) || (a.id < b.id ? 1 : a.id > b.id ? -1 : 0);

const HOT_PAGE = 1000;

/**
 * The events that name the person, in the hot store: at most `limit` of them, newest first. The candidates are read a
 * page at a time and kept when they name the person (namesPerson), so a payload that only mentions the id elsewhere
 * neither enters the export nor shortens the cut at `limit`.
 */
async function hotRows(db, subject, limit) {
    const out = [];
    let after = null;
    while (out.length < limit) {
        const cols = [...ENVELOPE, 'actor', 'payload'].join(', ');
        const page = after
            ? await db.many(`SELECT ${cols} FROM events WHERE ${HOT_CANDIDATE} AND (received_at < $2 OR (received_at = $2 AND id < $3))
                ORDER BY received_at DESC, id DESC LIMIT ${HOT_PAGE}`, [subject, after.received_at, after.id])
            : await db.many(`SELECT ${cols} FROM events WHERE ${HOT_CANDIDATE} ORDER BY received_at DESC, id DESC LIMIT ${HOT_PAGE}`, [subject]);
        for (const r of page) {
            if (namesPerson(r, subject) && out.length < limit) out.push(Object.fromEntries(ENVELOPE.map((c) => [c, r[c] === undefined ? null : r[c]])));
        }
        if (page.length < HOT_PAGE) break;
        after = page[page.length - 1];
    }
    return out;
}

const ARCHIVE_PAGE = 1000;
const MAYBE_THEIRS = `(redacted_at IS NULL OR (subject_type = 'user' AND subject_id = $1))`;

/**
 * The events that name the person, in the replay tier: the actor lives in the packed body, so the rows are opened.
 * Read newest first a page at a time, stopping once `limit` of the person's rows are found (all of them without one).
 * A tombstone's actor and payload are the producer's, so a redacted row is the person's only when its envelope is still
 * about them (its subject columns), as in the hot store.
 */
async function archivedRows(db, subject, limit = Infinity) {
    const out = [];
    let after = null;
    while (out.length < limit) {
        const page = after
            ? await db.many(`SELECT * FROM events_archive WHERE ${MAYBE_THEIRS} AND (received_at < $2 OR (received_at = $2 AND id < $3))
                ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`, [subject, after.received_at, after.id])
            : await db.many(`SELECT * FROM events_archive WHERE ${MAYBE_THEIRS} ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`, [subject]);
        for (const a of page) {
            const r = archive.unpack(a);
            const theirs = r.redacted_at == null ? namesPerson(r, subject) : subjectIs(r, subject);
            if (theirs && out.length < limit) out.push(r);
        }
        if (page.length < ARCHIVE_PAGE) break;
        after = page[page.length - 1];
    }
    return out.sort(newestFirst);
}

/** The row names the person: as its actor, its subject, its payload's actor. */
function namesPerson(r, subject) {
    return actorIs(r, subject) || subjectIs(r, subject) || payloadActorIs(r, subject);
}

/**
 * Whom erasing `subjects` erases in replay row `r`: one of them it names ({ who, mine: true }), else the person an older
 * erasure marker names ({ who, mine: false }); null when neither.
 */
function replayTarget(r, subjects) {
    const older = olderMarkerSubject(r);
    const subject = subjects.find((s) => namesPerson(r, s) || older === s);
    if (subject) return { who: subject, mine: true };
    return older ? { who: older, mine: false } : null;
}

/** The person an older erasure marker (`account-deletion:<subject>`) names, or null. */
function olderMarkerSubject(r) {
    const by = r && r.redacted_by;
    return typeof by === 'string' && by.startsWith(redaction.OLD_ERASURE_PREFIX) ? by.slice(redaction.OLD_ERASURE_PREFIX.length) : null;
}

/**
 * `r` (a hot row, or an unpacked replay row) as the tombstone erasing `subject` leaves it. A row not yet redacted
 * becomes a tombstone now, marked `account-deletion`; a row already redacted keeps its redaction (when, by which
 * event) with any older erasure marker stripped of its person. Either way a subject that is the person becomes the
 * producer, as the actor does, so no recognized tombstone retains them. So does a subject that is the person the
 * stripped older marker names, whoever `subject` is: once the marker is bare, redaction.outboundSubject no longer
 * knows to scrub that subject, and it would be sent in every read, replay and delivery.
 */
function erasedRow(r, subject, now) {
    let by = null;
    if (r.redacted_at != null) {
        let stored = null;
        try { stored = JSON.parse(r.payload); } catch { stored = null; }
        by = r.redacted_by != null ? r.redacted_by : (stored && stored.redacted_by);
    }
    const older = typeof by === 'string' && by.startsWith(redaction.OLD_ERASURE_PREFIX) ? by.slice(redaction.OLD_ERASURE_PREFIX.length) : null;
    const scrubbed = subjectIs(r, subject) || (older && subjectIs(r, older)) ? { ...r, subject_type: 'service', subject_id: r.source } : r;
    const cols = r.redacted_at == null
        ? redaction.tombstone(scrubbed, { by: redaction.ERASURE_MARKER, at: now })
        : redaction.tombstone(scrubbed, { by: redaction.publicRedactedBy(by == null ? redaction.ERASURE_MARKER : by), at: Number(r.redacted_at) });
    return { ...scrubbed, ...cols };
}

async function updateHot(t, e) {
    await t.exec('UPDATE events SET payload = $1, actor = $2, size_bytes = $3, redacted_at = $4, redacted_by = $5, subject_type = $6, subject_id = $7 WHERE id = $8',
        [e.payload, e.actor, e.size_bytes, e.redacted_at, e.redacted_by, e.subject_type, e.subject_id, e.id]);
}

async function updateArchived(t, e) {
    // The replay tier keeps the redaction's who in the packed body; the table itself has only the marker.
    await t.exec('UPDATE events_archive SET body = $1, redacted_at = $2, subject_type = $3, subject_id = $4 WHERE id = $5',
        [archive.pack(e), e.redacted_at, e.subject_type, e.subject_id, e.id]);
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
        // Her events, and the tombstones an older erasure of her left with her id in the marker.
        const marker = redaction.OLD_ERASURE_PREFIX + subject;
        const hot = (await t.many(`SELECT * FROM events WHERE ${HOT_CANDIDATE} OR redacted_by = $2 FOR UPDATE`, [subject, marker]))
            .filter((r) => namesPerson(r, subject) || r.redacted_by === marker);
        for (const r of hot) await updateHot(t, erasedRow(r, subject, now));
        counts.add(counts.erased, 'events', hot.length);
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
    // Older erasures (account-deletion:<subject>) of other people are finished too: the marker loses the person and
    // a subject that is the person named in it is scrubbed. Only erasure tombstones match; nothing else changes.
    for (const r of await t.many(`SELECT * FROM events WHERE redacted_by LIKE '${redaction.OLD_ERASURE_PREFIX}%' FOR UPDATE`)) {
        await updateHot(t, erasedRow(r, olderMarkerSubject(r), now));
    }
    // The replay tier: the body holds the actor and the marker, so its rows are opened a page at a time (never the
    // whole tier in memory), tombstoned and packed again. Rows a producer already redacted are included (their subject
    // column may still be the person). A row the page names is read again under its lock before it is written: another
    // erasure (or a redaction) may have rewritten it since the page was read, and writing the page's copy back would
    // undo that — an erasure running beside this one would get its person back as the tombstone's subject.
    let replayed = 0;
    let after = null;
    for (;;) {
        const page = after
            ? await t.many(`SELECT * FROM events_archive WHERE received_at < $1 OR (received_at = $1 AND id < $2)
                ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`, [after.received_at, after.id])
            : await t.many(`SELECT * FROM events_archive ORDER BY received_at DESC, id DESC LIMIT ${ARCHIVE_PAGE}`);
        for (const a of page) {
            if (!replayTarget(archive.unpack(a), subjects)) continue;
            const locked = await t.maybe('SELECT * FROM events_archive WHERE id = $1 FOR UPDATE', [a.id]);
            const r = locked && archive.unpack(locked);
            const target = r && replayTarget(r, subjects);
            if (!target) continue;
            if (target.mine) replayed += 1;
            await updateArchived(t, erasedRow(r, target.who, now));
        }
        if (page.length < ARCHIVE_PAGE) break;
        after = page[page.length - 1];
    }
    counts.add(counts.erased, 'events_replay', replayed);
}

function create({ db, log = console } = {}) {
    return createAccountData({ db, service: 'events', tables: TABLES, extraExport, extraErase, log });
}

module.exports = { create, TABLES, TOPICS, extraExport, extraErase };
