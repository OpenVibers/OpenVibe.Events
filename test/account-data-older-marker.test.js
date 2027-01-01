'use strict';
/**
 * An older erasure tombstone (`account-deletion:<C>`, subject the user C) on a row that also names someone erased now
 * (A, as its actor). Erasing A rewrites the row for A, and that rewrite strips the older marker: the subject C must go
 * with it. It once stayed: the stored row then had the bare marker and C as its subject, and the outbound envelope
 * (redaction.outboundSubject), which scrubs C only while the marker still names her, sent C in every read, replay and
 * delivery. Both tiers: the hot store and the replay archive. A marker naming someone other than the subject still
 * leaves the subject alone.
 */
const assert = require('assert');
const { testDb } = require('./db');
const { create } = require('../server/account-data');
const archive = require('../server/archive');
const { rowToEnvelope } = require('../server/store');

const A = 'usr_01JZ0000000000000000000AAA';
const B = 'usr_01JZ0000000000000000000BBB';
const C = 'usr_01JZ0000000000000000000CCC';
const T = 1790000000000;
const oldTombstone = (who) => JSON.stringify({ redacted: true, redacted_at: new Date(T).toISOString(), redacted_by: `account-deletion:${who}` });

let seq = 0;

async function insertEvent(db, { id, subjectId, marker }) {
    await db.exec(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher, redacted_at, redacted_by)
        VALUES ($1, $2, 'chat.message.created', 1, 'chat', $3, 'user', $4, 'trace-1', 'important', 'internal', '2026-10-01T00:00:00.000Z', 1, $5, 1, 'chat', $6, $7)`,
    [id, ++seq, JSON.stringify({ type: 'user', id: A }), subjectId, oldTombstone(marker), T, `account-deletion:${marker}`]);
}

async function insertArchived(db, { id, subjectId, marker }) {
    const row = {
        id, seq: ++seq, event_type: 'chat.message.created', source: 'chat', subject_type: 'user', subject_id: subjectId,
        visibility: 'internal', project_id: null, env: 'production', received_at: 1, redacted_at: T, redacts: 0,
        version: 1, actor: JSON.stringify({ type: 'user', id: A }), subject_revision: null, trace_id: 'trace-1', priority: 'important',
        occurred_at: '2026-10-01T00:00:00.000Z', payload: oldTombstone(marker), hops: 1, publisher: 'chat', request_id: null, size_bytes: 10,
        redacted_by: `account-deletion:${marker}`,
    };
    await db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacted_at, redacts, body, archived_at)
        VALUES ($1, $2, 1, 'chat.message.created', 'chat', 'user', $3, 'internal', null, 'production', 1, $4, 0, $5, 1)`,
    [id, row.seq, subjectId, T, archive.pack(row)]);
}

(async () => {
    const d = await testDb();
    try {
        // Cy's older erasure, about Cy, on an event Ada caused; and one about Bo whose marker names Cy.
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000OM1', subjectId: C, marker: C });
        await insertEvent(d.db, { id: 'evt_01JZ0000000000000000000OM2', subjectId: B, marker: C });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000OM3', subjectId: C, marker: C });
        await insertArchived(d.db, { id: 'evt_01JZ0000000000000000000OM4', subjectId: B, marker: C });

        await create({ db: d.db }).erase([A]);

        const hot = Object.fromEntries((await d.db.many('SELECT * FROM events ORDER BY id')).map((r) => [r.id, r]));
        const cold = Object.fromEntries((await d.db.many('SELECT * FROM events_archive ORDER BY id')).map((a) => [a.id, { cols: [a.subject_type, a.subject_id], row: archive.unpack(a) }]));

        const cy = hot.evt_01JZ0000000000000000000OM1;
        assert.deepStrictEqual([cy.subject_type, cy.subject_id, cy.redacted_by], ['service', 'chat', 'account-deletion'], 'the hot tombstone loses Cy as its subject with her marker');
        assert.deepStrictEqual(rowToEnvelope(cy).subject, { type: 'service', id: 'chat' }, 'and sends her in no read or delivery');
        const cyCold = cold.evt_01JZ0000000000000000000OM3;
        assert.deepStrictEqual([...cyCold.cols, cyCold.row.subject_type, cyCold.row.subject_id, cyCold.row.redacted_by], ['service', 'chat', 'service', 'chat', 'account-deletion'], 'the replay tombstone too, columns and packed body');
        assert.deepStrictEqual(rowToEnvelope(cyCold.row).subject, { type: 'service', id: 'chat' }, 'and sends her in no replay');
        for (const r of [cy, cyCold.row]) {
            assert.ok(!JSON.stringify(rowToEnvelope(r)).includes(C), `${r.id} names Cy nowhere it is sent`);
            assert.ok(!JSON.stringify(r).includes(A) && !JSON.stringify(r).includes(C), `${r.id} stores neither Ada nor Cy`);
        }

        // Bo is not erased: a marker naming Cy does not take Bo's subject, in either tier.
        const bo = hot.evt_01JZ0000000000000000000OM2;
        assert.deepStrictEqual([bo.subject_type, bo.subject_id, bo.redacted_by], ['user', B, 'account-deletion'], 'Bo stays the hot subject');
        const boCold = cold.evt_01JZ0000000000000000000OM4;
        assert.deepStrictEqual([...boCold.cols, boCold.row.subject_id, boCold.row.redacted_by], ['user', B, B, 'account-deletion'], 'and the replay subject');
        console.log('  ✓ an older marker\'s subject goes with the marker when the row is erased for someone else');
    } finally { await d.close(); }
})().catch((err) => { console.error(err); process.exit(1); });
