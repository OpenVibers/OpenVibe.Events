'use strict';
/**
 * ADR-033: Events' part of an account export and deletion. The events a person caused and the events about them
 * are theirs: the export carries their envelope (never the payload, which is the publishing service's record) and a
 * deletion turns them into tombstones, so the payload goes and the actor becomes the producer. Both tiers are
 * answered: the hot store and the replay archive.
 *
 * The guard fails when a new table with a person column is neither covered nor exempted with a reason.
 */
const assert = require('assert');
const { uncovered } = require('openvibe-sdk/account-data');
const { testDb } = require('./db');
const { TABLES, create } = require('../server/account-data');
const archive = require('../server/archive');

const A = 'usr_01JZ0000000000000000000AAA';
const B = 'usr_01JZ0000000000000000000BBB';

let seq = 0;
const nextSeq = () => ++seq;

/** One event in the hot store. */
async function insertEvent(db, { id, actor, subjectType, subjectId, payload, eventType = 'chat.message.created', source = 'chat' }) {
    await db.exec(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher)
        VALUES ($1, $2, $3, 1, $4, $5, $6, $7, 'trace-1', 'important', 'internal', '2026-10-01T00:00:00.000Z', 1, $8, 1, $4)`,
        [id, nextSeq(), eventType, source, JSON.stringify(actor), subjectType, subjectId, payload]);
}

/** One event in the replay tier: the actor and the payload live in the packed body. */
async function insertArchived(db, { id, actor, subjectType, subjectId, payload, eventType = 'chat.message.created', source = 'chat' }) {
    const row = {
        id, seq: nextSeq(), event_type: eventType, source, subject_type: subjectType, subject_id: subjectId,
        visibility: 'internal', project_id: null, env: 'production', received_at: 1, redacted_at: null, redacts: 0,
        version: 1, actor: JSON.stringify(actor), subject_revision: null, trace_id: 'trace-1', priority: 'important',
        occurred_at: '2026-10-01T00:00:00.000Z', payload, hops: 1, publisher: 'chat', request_id: null, size_bytes: 10, redacted_by: null,
    };
    await db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacts, body, archived_at)
        VALUES ($1, $2, 1, $3, $4, $5, $6, $7, null, 'production', 1, 0, $8, 1)`,
        [id, row.seq, row.event_type, row.source, row.subject_type, row.subject_id, row.visibility, archive.pack(row)]);
}

(async () => {
    const d = await testDb();
    try {
        const accountData = create({ db: d.db });
        const missing = await uncovered(d.db, {
            tables: [...TABLES, 'events'],
            exempt: { account_data_events: 'the ledger of requests itself: which export and deletion Events applied' },
        });
        assert.deepStrictEqual(missing, [], `a table with a person column is neither covered nor exempted: ${missing.join(', ')}`);

        // Ada caused an event (her chat message) and is the subject of another (a notification for her).
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAA', actor: { type: 'user', id: A }, subjectType: 'chat_message', subjectId: 'cm_1', payload: '{"message":"hello"}' });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAB', actor: { type: 'service', id: 'network' }, subjectType: 'user', subjectId: A, payload: '{"title":"a notification"}' });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAC', actor: { type: 'user', id: B }, subjectType: 'chat_message', subjectId: 'cm_2', payload: '{"message":"hi"}' });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAD', actor: { type: 'user', id: A }, subjectType: 'chat_message', subjectId: 'cm_3', payload: '{"message":"older"}' });
        // A consented payload identity (pre-enforcement ai.activity): envelope names only the service,
        // but payload.actor names Ada — export and erasure must still find it in both tiers.
        const activityPayload = JSON.stringify({ kind: 'ai_run', site: 'ai', actor: { subject_id: A, show_my_ai_activity: true }, counts: { actions: 1 } });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAE', actor: { type: 'service', id: 'ai' }, subjectType: 'service', subjectId: 'ai', eventType: 'ai.activity', source: 'ai', payload: activityPayload });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAF', actor: { type: 'service', id: 'ai' }, subjectType: 'service', subjectId: 'ai', eventType: 'ai.activity', source: 'ai', payload: activityPayload });
        // Legacy shapes: envelope-style SubjectRef and bare string id inside the payload actor.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAG', actor: { type: 'service', id: 'ai' }, subjectType: 'service', subjectId: 'ai', eventType: 'ai.activity', source: 'ai', payload: JSON.stringify({ kind: 'ai_run', site: 'ai', actor: { type: 'user', id: A }, counts: { actions: 1 } }) });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAH', actor: { type: 'service', id: 'ai' }, subjectType: 'service', subjectId: 'ai', eventType: 'ai.activity', source: 'ai', payload: JSON.stringify({ kind: 'ai_run', site: 'ai', actor: A, counts: { actions: 1 } }) });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAI', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: A, payload: '{"title":"about her"}' });

        const part = await accountData.exportPart(A);
        const file = part.files.find((f) => f.name === 'events.json');
        assert.ok(file, 'events.json is in the part');
        assert.deepStrictEqual(file.content.map((e) => e.id).sort(), ['evt_01JZ0000000000000000000AAA', 'evt_01JZ0000000000000000000AAB', 'evt_01JZ0000000000000000000AAE', 'evt_01JZ0000000000000000000AAG'], 'the payload-actor activity rows (real + legacy shapes) are hers to export');
        assert.ok(!JSON.stringify(part).includes('hello'), 'the payload is never exported');
        assert.ok(!JSON.stringify(part).includes('evt_01JZ0000000000000000000AAC'), 'nobody else\'s events');
        const replay = part.files.find((f) => f.name === 'events-replay.json');
        assert.ok(replay, 'the replay tier is in the part');
        assert.deepStrictEqual(replay.content.map((e) => e.id).sort(), ['evt_01JZ0000000000000000000AAD', 'evt_01JZ0000000000000000000AAF', 'evt_01JZ0000000000000000000AAH', 'evt_01JZ0000000000000000000AAI'], 'and its replay twins');

        const counts = await accountData.erase([A]);
        assert.strictEqual(counts.erased.events, 4, 'her events, payload-actor activity included, are tombstoned');
        assert.strictEqual(counts.erased.events_replay, 4, 'her replay events too');
        const hot = await d.db.many('SELECT id, payload, actor, redacted_at, subject_type, subject_id FROM events WHERE id IN ($1, $2, $3, $4, $5) ORDER BY id',
            ['evt_01JZ0000000000000000000AAA', 'evt_01JZ0000000000000000000AAB', 'evt_01JZ0000000000000000000AAC', 'evt_01JZ0000000000000000000AAE', 'evt_01JZ0000000000000000000AAG']);
        const activityHot = hot.find((e) => e.id === 'evt_01JZ0000000000000000000AAE');
        assert.ok(activityHot.redacted_at && JSON.parse(activityHot.payload).redacted === true, 'the payload-identity activity row is tombstoned');
        const legacyHot = hot.find((e) => e.id === 'evt_01JZ0000000000000000000AAG');
        assert.ok(legacyHot.redacted_at && JSON.parse(legacyHot.payload).redacted === true, 'the legacy-shape activity row is tombstoned');
        const notified = hot.find((e) => e.id === 'evt_01JZ0000000000000000000AAB');
        assert.deepStrictEqual([notified.subject_type, notified.subject_id], ['service', 'chat'], 'a recognized tombstone does not retain the erased subject');
        const ada = hot.find((e) => e.id === 'evt_01JZ0000000000000000000AAA');
        assert.ok(ada.redacted_at, 'her event is a tombstone');
        assert.strictEqual(JSON.parse(ada.payload).redacted, true, 'the payload is gone');
        assert.strictEqual(JSON.parse(ada.actor).type, 'service', 'no person stays linked to it');
        assert.ok(!JSON.stringify(hot).includes('hello'), 'her message is not in the log any more');
        const bo = hot.find((e) => e.id === 'evt_01JZ0000000000000000000AAC');
        assert.strictEqual(bo.redacted_at, null, 'Bo\'s event stays');
        assert.ok(JSON.parse(bo.actor).id === B, 'Bo stays in his own event');
        const archived = await d.db.many('SELECT body, subject_type, subject_id FROM events_archive WHERE id = $1', ['evt_01JZ0000000000000000000AAD']);
        const unpacked = archive.unpack(archived[0]);
        assert.strictEqual(JSON.parse(unpacked.payload).redacted, true, 'the replay copy is tombstoned too');
        assert.strictEqual(JSON.parse(unpacked.actor).type, 'service', 'no person stays linked to the replay copy');
        assert.deepStrictEqual([unpacked.subject_type, unpacked.subject_id], ['chat_message', 'cm_3'], 'her message subject is not her person: it stays');
        const aboutHer = await d.db.many('SELECT body, subject_type, subject_id FROM events_archive WHERE id = $1', ['evt_01JZ0000000000000000000AAI']);
        const unpackedAbout = archive.unpack(aboutHer[0]);
        assert.deepStrictEqual([unpackedAbout.subject_type, unpackedAbout.subject_id], ['service', 'chat'], 'a packed subject that IS the erased person is scrubbed');
        assert.deepStrictEqual([aboutHer[0].subject_type, aboutHer[0].subject_id], ['service', 'chat'], 'and so are the archive table columns');
        const legacyArchived = archive.unpack((await d.db.many('SELECT body FROM events_archive WHERE id = $1', ['evt_01JZ0000000000000000000AAH']))[0]);
        assert.strictEqual(JSON.parse(legacyArchived.payload).redacted, true, 'the bare-string legacy replay row is tombstoned too');
        console.log('  ✓ export, tombstone and the guard');
    } finally { await d.close(); }
})().catch((err) => { console.error(err); process.exit(1); });
