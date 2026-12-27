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
const { rowToEnvelope } = require('../server/store');

const A = 'usr_01JZ0000000000000000000AAA';
const B = 'usr_01JZ0000000000000000000BBB';
// Someone erased earlier, by the code that wrote `account-deletion:<subject>` into the tombstone (an older marker).
const C = 'usr_01JZ0000000000000000000CCC';
const oldTombstone = (who, at) => JSON.stringify({ redacted: true, redacted_at: new Date(at).toISOString(), redacted_by: `account-deletion:${who}` });
const producerTombstone = (by, at) => JSON.stringify({ redacted: true, redacted_at: new Date(at).toISOString(), redacted_by: by });

let seq = 0;
const nextSeq = () => ++seq;

/** One event in the hot store. */
async function insertEvent(db, { id, actor, subjectType, subjectId, payload, eventType = 'chat.message.created', source = 'chat', redactedAt = null, redactedBy = null }) {
    await db.exec(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher, redacted_at, redacted_by)
        VALUES ($1, $2, $3, 1, $4, $5, $6, $7, 'trace-1', 'important', 'internal', '2026-10-01T00:00:00.000Z', 1, $8, 1, $4, $9, $10)`,
        [id, nextSeq(), eventType, source, JSON.stringify(actor), subjectType, subjectId, payload, redactedAt, redactedBy]);
}

/** One event in the replay tier: the actor and the payload live in the packed body. */
async function insertArchived(db, { id, actor, subjectType, subjectId, payload, eventType = 'chat.message.created', source = 'chat', redactedAt = null, redactedBy = null }) {
    const row = {
        id, seq: nextSeq(), event_type: eventType, source, subject_type: subjectType, subject_id: subjectId,
        visibility: 'internal', project_id: null, env: 'production', received_at: 1, redacted_at: redactedAt, redacts: 0,
        version: 1, actor: JSON.stringify(actor), subject_revision: null, trace_id: 'trace-1', priority: 'important',
        occurred_at: '2026-10-01T00:00:00.000Z', payload, hops: 1, publisher: 'chat', request_id: null, size_bytes: 10, redacted_by: redactedBy,
    };
    await db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacted_at, redacts, body, archived_at)
        VALUES ($1, $2, 1, $3, $4, $5, $6, $7, null, 'production', 1, $9, 0, $8, 1)`,
        [id, row.seq, row.event_type, row.source, row.subject_type, row.subject_id, row.visibility, archive.pack(row), redactedAt]);
}

/** Every stored byte of a hot row and of a replay row (its packed body opened), for "nothing else changed". */
async function snapshot(db, ids) {
    const hot = await db.many('SELECT * FROM events WHERE id = ANY($1) ORDER BY id', [ids]);
    const cold = (await db.many('SELECT * FROM events_archive WHERE id = ANY($1) ORDER BY id', [ids])).map((a) => archive.unpack(a));
    return JSON.stringify([hot, cold]);
}

(async () => {
    const d = await testDb();
    try {
        const accountData = create({ db: d.db });
        const missing = await uncovered(d.db, {
            // Both tiers are handled by Events' own extraExport/extraErase (server/account-data.js), checked below: they
            // export and erase by the subject column (subject_type 'user', subject_id), as well as the actor and payload.
            tables: [...TABLES, { table: 'events', handles: ['subject_id'] }, { table: 'events_archive', handles: ['subject_id'] }],
            exempt: {
                account_data_events: 'the ledger of requests itself: which export and deletion Events applied',
                // server/api/policies.js writes req.principal.service || req.principal.sub of an operator service token;
                // identity.service-token-claims@1 refuses a usr_ subject, so it is a service principal, never a person.
                'delivery_policies.updated_by': 'the service principal (svc:, mod:, link:, agent:) that changed an operator delivery policy, never a person',
            },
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

        // A producer redacted an event about Ada before her erasure (hot and replay): the tombstone is the chat
        // service's, but the subject columns still name her.
        const T = 1790000000000;
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAJ', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: A, payload: producerTombstone('evt_01JZ0000000000000000000ZZZ', T), redactedAt: T, redactedBy: 'evt_01JZ0000000000000000000ZZZ' });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAK', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: A, payload: producerTombstone('evt_01JZ0000000000000000000ZZZ', T), redactedAt: T, redactedBy: 'evt_01JZ0000000000000000000ZZZ' });
        // Older markers: an earlier erasure of Ada (the actor) and of Cy (the subject) wrote `account-deletion:<subject>`
        // into the tombstone, and the earlier code left Cy in the subject columns of both tiers.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAM', actor: { type: 'service', id: 'chat' }, subjectType: 'chat_message', subjectId: 'cm_9', payload: oldTombstone(A, T), redactedAt: T, redactedBy: `account-deletion:${A}` });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAN', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: C, payload: oldTombstone(C, T), redactedAt: T, redactedBy: `account-deletion:${C}` });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAP', actor: { type: 'service', id: 'chat' }, subjectType: 'chat_message', subjectId: 'cm_8', payload: oldTombstone(A, T), redactedAt: T, redactedBy: `account-deletion:${A}` });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAQ', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: C, payload: oldTombstone(C, T), redactedAt: T, redactedBy: `account-deletion:${C}` });
        // Unrelated: Bo's event in the replay tier, a producer tombstone about a message (both tiers), and a live
        // payload that merely looks like a marker. None of them may change.
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAR', actor: { type: 'user', id: B }, subjectType: 'chat_message', subjectId: 'cm_4', payload: '{"message":"bo"}' });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAS', actor: { type: 'service', id: 'chat' }, subjectType: 'chat_message', subjectId: 'cm_5', payload: producerTombstone('evt_01JZ0000000000000000000ZZY', T), redactedAt: T, redactedBy: 'evt_01JZ0000000000000000000ZZY' });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000AAT', actor: { type: 'service', id: 'chat' }, subjectType: 'chat_message', subjectId: 'cm_6', payload: producerTombstone('evt_01JZ0000000000000000000ZZY', T), redactedAt: T, redactedBy: 'evt_01JZ0000000000000000000ZZY' });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAU', actor: { type: 'user', id: B }, subjectType: 'chat_message', subjectId: 'cm_7', payload: JSON.stringify({ redacted: true, redacted_at: 'x', redacted_by: `account-deletion:${B}`, note: 'a live payload' }) });
        const unrelated = ['evt_01JZ0000000000000000000AAC', 'evt_01JZ0000000000000000000AAR', 'evt_01JZ0000000000000000000AAS', 'evt_01JZ0000000000000000000AAT', 'evt_01JZ0000000000000000000AAU'];
        const before = await snapshot(d.db, unrelated);

        // Outbound (read, realtime, delivery, replay all build the envelope with rowToEnvelope): a tombstone with an
        // older marker never leaves with the person in it, before any erasure rewrites the stored row.
        // The whole envelope is checked, not only the payload: the subject of an older-marker tombstone about Cy is
        // sent as the producer, exactly as the stored sweep (erasedRow) leaves it.
        const hotRow = async (id) => (await d.db.many('SELECT * FROM events WHERE id = $1', [id]))[0];
        const coldRow = async (id) => archive.unpack((await d.db.many('SELECT * FROM events_archive WHERE id = $1', [id]))[0]);
        const outTombstone = (id, subject, by) => ({
            event_id: id, trace_id: 'trace-1', event_type: 'chat.message.created', version: 1, source: 'chat',
            actor: { type: 'service', id: 'chat' }, timestamp: '2026-10-01T00:00:00.000Z', priority: 'important', visibility: 'internal',
            subject, payload: { redacted: true, redacted_at: new Date(T).toISOString(), redacted_by: by },
        });
        const oldHot = await hotRow('evt_01JZ0000000000000000000AAN');
        assert.deepStrictEqual(rowToEnvelope(oldHot), outTombstone('evt_01JZ0000000000000000000AAN', { type: 'service', id: 'chat' }, 'account-deletion'),
            'an older-marker tombstone about the erased person goes out without them: marker stripped, subject the producer');
        assert.ok(!JSON.stringify(rowToEnvelope(oldHot)).includes(C), 'the outbound envelope does not name the erased person anywhere');
        const oldCold = await coldRow('evt_01JZ0000000000000000000AAQ');
        assert.deepStrictEqual(rowToEnvelope(oldCold), outTombstone('evt_01JZ0000000000000000000AAQ', { type: 'service', id: 'chat' }, 'account-deletion'),
            'and on the replay tier\'s way out');
        assert.ok(!JSON.stringify(rowToEnvelope(oldCold)).includes(C), 'the outbound replay envelope does not name the erased person anywhere');
        // An older marker naming Ada on a tombstone about a message: the marker goes, the message subject stays.
        assert.deepStrictEqual(rowToEnvelope(await hotRow('evt_01JZ0000000000000000000AAM')),
            outTombstone('evt_01JZ0000000000000000000AAM', { type: 'chat_message', id: 'cm_9' }, 'account-deletion'), 'a subject that is not the person stays');
        assert.deepStrictEqual(rowToEnvelope(await coldRow('evt_01JZ0000000000000000000AAP')),
            outTombstone('evt_01JZ0000000000000000000AAP', { type: 'chat_message', id: 'cm_8' }, 'account-deletion'), 'in the replay tier too');
        const live = await hotRow('evt_01JZ0000000000000000000AAU');
        assert.deepStrictEqual(rowToEnvelope(live).payload, JSON.parse(live.payload), 'a payload that is not a tombstone goes out untouched');
        assert.deepStrictEqual(rowToEnvelope(live).subject, { type: 'chat_message', id: 'cm_7' }, 'and keeps its subject');
        const producer = await hotRow('evt_01JZ0000000000000000000AAS');
        assert.deepStrictEqual(rowToEnvelope(producer).payload, JSON.parse(producer.payload), 'a producer tombstone goes out untouched');
        assert.deepStrictEqual(rowToEnvelope(producer).subject, { type: 'chat_message', id: 'cm_5' }, 'subject included');
        // A producer tombstone about Ada is not an erasure: until her erasure it goes out as stored, subject included.
        assert.deepStrictEqual(rowToEnvelope(await hotRow('evt_01JZ0000000000000000000AAJ')),
            outTombstone('evt_01JZ0000000000000000000AAJ', { type: 'user', id: A }, 'evt_01JZ0000000000000000000ZZZ'), 'a producer tombstone keeps its subject');
        assert.deepStrictEqual(rowToEnvelope(await coldRow('evt_01JZ0000000000000000000AAK')),
            outTombstone('evt_01JZ0000000000000000000AAK', { type: 'user', id: A }, 'evt_01JZ0000000000000000000ZZZ'), 'in the replay tier too');
        // A live event about Cy whose payload merely looks like her older marker is not a tombstone: it keeps her.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAV', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: C,
            payload: JSON.stringify({ redacted: true, redacted_at: 'x', redacted_by: `account-deletion:${C}` }) });
        assert.deepStrictEqual(rowToEnvelope(await hotRow('evt_01JZ0000000000000000000AAV')).subject, { type: 'user', id: C }, 'a live look-alike keeps its subject');
        // An older marker naming someone other than the user subject leaves the subject alone (only its own person goes).
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000AAW', actor: { type: 'service', id: 'chat' }, subjectType: 'user', subjectId: B,
            payload: oldTombstone(C, T), redactedAt: T, redactedBy: `account-deletion:${C}` });
        assert.deepStrictEqual(rowToEnvelope(await hotRow('evt_01JZ0000000000000000000AAW')),
            outTombstone('evt_01JZ0000000000000000000AAW', { type: 'user', id: B }, 'account-deletion'), 'a marker naming another person does not scrub this subject');

        const part = await accountData.exportPart(A);
        const file = part.files.find((f) => f.name === 'events.json');
        assert.ok(file, 'events.json is in the part');
        assert.deepStrictEqual(file.content.map((e) => e.id).sort(), ['evt_01JZ0000000000000000000AAA', 'evt_01JZ0000000000000000000AAB', 'evt_01JZ0000000000000000000AAE', 'evt_01JZ0000000000000000000AAG', 'evt_01JZ0000000000000000000AAJ'], 'the payload-actor activity rows (real + legacy shapes) are hers to export');
        assert.ok(!JSON.stringify(part).includes('hello'), 'the payload is never exported');
        assert.ok(!JSON.stringify(part).includes('evt_01JZ0000000000000000000AAC'), 'nobody else\'s events');
        const replay = part.files.find((f) => f.name === 'events-replay.json');
        assert.ok(replay, 'the replay tier is in the part');
        assert.deepStrictEqual(replay.content.map((e) => e.id).sort(), ['evt_01JZ0000000000000000000AAD', 'evt_01JZ0000000000000000000AAF', 'evt_01JZ0000000000000000000AAH', 'evt_01JZ0000000000000000000AAI', 'evt_01JZ0000000000000000000AAK'], 'and its replay twins, a row a producer already redacted included');

        const counts = await accountData.erase([A]);
        assert.strictEqual(counts.erased.events, 6, 'her events, payload-actor activity, an earlier redaction about her and her older marker included');
        assert.strictEqual(counts.erased.events_replay, 6, 'her replay events too');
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

        // No stored tombstone of either tier names an erased person any more: not in the marker (column, payload,
        // packed body), not in the subject columns, for her own rows and for the older markers of Cy.
        const touched = ['evt_01JZ0000000000000000000AAA', 'evt_01JZ0000000000000000000AAB', 'evt_01JZ0000000000000000000AAE', 'evt_01JZ0000000000000000000AAG', 'evt_01JZ0000000000000000000AAJ', 'evt_01JZ0000000000000000000AAM', 'evt_01JZ0000000000000000000AAN'];
        const touchedCold = ['evt_01JZ0000000000000000000AAD', 'evt_01JZ0000000000000000000AAF', 'evt_01JZ0000000000000000000AAH', 'evt_01JZ0000000000000000000AAI', 'evt_01JZ0000000000000000000AAK', 'evt_01JZ0000000000000000000AAP', 'evt_01JZ0000000000000000000AAQ'];
        const hotAfter = await d.db.many('SELECT * FROM events WHERE id = ANY($1)', [touched]);
        const coldAfter = (await d.db.many('SELECT * FROM events_archive WHERE id = ANY($1)', [touchedCold])).map((a) => ({ cols: [a.subject_type, a.subject_id], row: archive.unpack(a) }));
        for (const who of [A, C]) {
            assert.ok(!JSON.stringify(hotAfter).includes(who), `no hot tombstone names ${who}`);
            assert.ok(!JSON.stringify(coldAfter).includes(who), `no replay tombstone names ${who}`);
        }
        for (const r of [...hotAfter, ...coldAfter.map((c) => c.row)]) {
            assert.ok(r.redacted_at != null, `${r.id} is a tombstone`);
            assert.ok(!rowToEnvelope(r).payload.redacted_by.startsWith('account-deletion:'), `${r.id} sends no older marker`);
        }
        const erasedNow = hotAfter.find((r) => r.id === 'evt_01JZ0000000000000000000AAA');
        assert.strictEqual(erasedNow.redacted_by, 'account-deletion', 'the marker names the reason, not the person');
        assert.strictEqual(JSON.parse(erasedNow.payload).redacted_by, 'account-deletion', 'in the payload too');
        // A redaction a producer made earlier stays theirs (when, by which event); only the subject is scrubbed.
        const kept = hotAfter.find((r) => r.id === 'evt_01JZ0000000000000000000AAJ');
        assert.deepStrictEqual([kept.subject_type, kept.subject_id, kept.redacted_by, Number(kept.redacted_at)], ['service', 'chat', 'evt_01JZ0000000000000000000ZZZ', T]);
        assert.strictEqual(kept.payload, producerTombstone('evt_01JZ0000000000000000000ZZZ', T), 'its tombstone payload is unchanged');
        const keptCold = coldAfter.find((c) => c.row.id === 'evt_01JZ0000000000000000000AAK');
        assert.deepStrictEqual([...keptCold.cols, keptCold.row.subject_type, keptCold.row.subject_id], ['service', 'chat', 'service', 'chat'], 'a replay row a producer redacted earlier loses her subject');
        assert.strictEqual(keptCold.row.redacted_by, 'evt_01JZ0000000000000000000ZZZ', 'and keeps its redaction');
        const cyCold = coldAfter.find((c) => c.row.id === 'evt_01JZ0000000000000000000AAQ');
        assert.deepStrictEqual([...cyCold.cols, cyCold.row.redacted_by, Number(cyCold.row.redacted_at)], ['service', 'chat', 'account-deletion', T], 'an older erasure in the replay tier is finished, its time kept');
        assert.strictEqual(await snapshot(d.db, unrelated), before, 'unrelated events, tombstones and look-alike payloads are not changed');

        // A second erasure finds nothing left to do for Ada.
        const again = await accountData.erase([A]);
        assert.strictEqual(again.erased.events || 0, 0, 'nothing of hers is left in the hot store');
        assert.strictEqual(again.erased.events_replay || 0, 0, 'nor in the replay tier');
        console.log('  ✓ export, tombstone and the guard');
    } finally { await d.close(); }
})().catch((err) => { console.error(err); process.exit(1); });
