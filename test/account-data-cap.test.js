'use strict';
/**
 * ADR-033 (plan W3-RIGHTS-02): Events' export part says which file the row limit cut. Each section (the hot store,
 * the replay tier, the agent tasks) reads one row more than the SDK's 5,000-row limit; a section with more rows than
 * that is cut and its file is named in the part's `truncated` list, so the person's README says it is incomplete.
 * Below or exactly at the limit nothing is marked. Ties on time are broken by the record id, so the cut is stable.
 * An empty section has no file and is not marked; a section that fails to read fails the part (nothing is sent), so
 * Events redelivers instead of the person getting an export that silently lacks that file. Synthetic rows only.
 */
const assert = require('assert');
const { testDb } = require('./db');
const { create } = require('../server/account-data');
const archive = require('../server/archive');

const LIMIT = 5000;
const AT = 'usr_01JZ0000000000000000000AT0';     // exactly 5,000 in each section
const OVER = 'usr_01JZ0000000000000000000VR0';   // 5,001 in each section
const UNDER = 'usr_01JZ0000000000000000000ND0';  // a few hot and replay rows, no tasks
const OTHER = 'usr_01JZ0000000000000000000TH0';  // someone else, newer than everyone

let seq = 0;
const actorOf = (id) => JSON.stringify({ type: 'user', id });
const pad = (n) => String(n).padStart(5, '0');

/** `n` hot events the person caused, ids <prefix>00001…, all received at `at` unless `atOf` says otherwise. */
async function hot(db, prefix, who, n, atOf = () => 1000) {
    for (let start = 1; start <= n; start += 500) {
        const rows = [];
        const params = [];
        for (let i = start; i < Math.min(start + 500, n + 1); i++) {
            params.push(`${prefix}${pad(i)}`, ++seq, actorOf(who), atOf(i));
            const b = params.length;
            rows.push(`($${b - 3}, $${b - 2}, 'chat.message.created', 1, 'chat', $${b - 1}, 'chat_message', 'cm_x', 't', 'important', 'internal', '2026-12-01T00:00:00.000Z', $${b}, '{"message":"private words"}', 1, 'chat')`);
        }
        await db.exec(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher)
            VALUES ${rows.join(', ')}`, params);
    }
}

/** `n` replay-tier events the person caused (the actor lives in the packed body); `redacted` marks them tombstones. */
async function replay(db, prefix, who, n, { at = 500, redacted = null } = {}) {
    for (let start = 1; start <= n; start += 250) {
        const rows = [];
        const params = [];
        for (let i = start; i < Math.min(start + 250, n + 1); i++) {
            const row = {
                id: `${prefix}${pad(i)}`, seq: ++seq, event_type: 'chat.message.created', source: 'chat', subject_type: 'chat_message', subject_id: 'cm_x',
                visibility: 'internal', project_id: null, env: 'production', received_at: at, redacted_at: redacted, redacts: 0,
                version: 1, actor: actorOf(who), subject_revision: null, trace_id: 't', priority: 'important',
                occurred_at: '2026-11-01T00:00:00.000Z', payload: '{"message":"private words"}', hops: 1, publisher: 'chat', request_id: null, size_bytes: 10, redacted_by: null,
            };
            params.push(row.id, row.seq, archive.pack(row), redacted);
            const b = params.length;
            rows.push(`($${b - 3}, $${b - 2}, 1, 'chat.message.created', 'chat', 'chat_message', 'cm_x', 'internal', null, 'production', ${at}, $${b}, 0, $${b - 1}, 1)`);
        }
        await db.exec(`INSERT INTO events_archive (id, seq, epoch, event_type, source, subject_type, subject_id, visibility, project_id, env, received_at, redacted_at, redacts, body, archived_at)
            VALUES ${rows.join(', ')}`, params);
    }
}

/** `n` agent tasks the person claimed, all created at the same time. */
async function tasks(db, prefix, who, n) {
    await db.exec(`INSERT INTO agent_tasks (id, kind, payload, status, claimed_by, outcome, result_body, created_at, updated_at, completed_at)
        SELECT $1 || lpad(g::text, 5, '0'), 'review', '{"secret":"task body"}', 'completed', $2, 'done', 'result words', 2000, 2000, 2001
        FROM generate_series(1, $3::int) AS g`, [prefix, who, n]);
}

const file = (part, name) => part.files.find((f) => f.name === name);
const ids = (f) => f.content.map((r) => r.id);

(async () => {
    const d = await testDb();
    try {
        await hot(d.db, 'evt_at_', AT, LIMIT);
        await replay(d.db, 'evt_atr_', AT, LIMIT);
        await replay(d.db, 'evt_atx_', AT, 3, { at: 400, redacted: 401 });   // tombstones: not the person's rows any more
        await tasks(d.db, 'tsk_at_', AT, LIMIT);
        await hot(d.db, 'evt_ov_', OVER, LIMIT + 1);
        await replay(d.db, 'evt_ovr_', OVER, LIMIT + 1);
        await tasks(d.db, 'tsk_ov_', OVER, LIMIT + 1);
        // Below the limit, ties on time broken by the id: 2 at 3000, then 1 at 1000.
        await hot(d.db, 'evt_nd_', UNDER, 3, (i) => (i === 1 ? 1000 : 3000));
        await replay(d.db, 'evt_ndr_', UNDER, 2);
        // Someone else's rows, newer than everyone's, in every section.
        await hot(d.db, 'evt_th_', OTHER, 20, () => 9000);
        await replay(d.db, 'evt_thr_', OTHER, 20, { at: 9000 });
        await tasks(d.db, 'tsk_th_', OTHER, 20);

        const accountData = create({ db: d.db });

        // Exactly at the limit: every row, nothing marked.
        const at = await accountData.exportPart(AT);
        assert.deepStrictEqual(at.truncated, [], 'exactly 5,000 rows is complete: no file is marked cut');
        assert.strictEqual(file(at, 'events.json').content.length, LIMIT);
        assert.strictEqual(file(at, 'events-replay.json').content.length, LIMIT, 'the tombstoned replay rows are not counted');
        assert.strictEqual(file(at, 'agent-tasks.json').content.length, LIMIT);
        console.log('  ✓ exactly at the limit: complete, nothing marked');

        // One over: each section keeps 5,000, the extra row only marks the file; the tie key decides which row is left.
        const over = await accountData.exportPart(OVER);
        assert.deepStrictEqual(over.truncated, ['events.json', 'events-replay.json', 'agent-tasks.json'], 'every cut file is named');
        const h = file(over, 'events.json');
        assert.strictEqual(h.content.length, LIMIT);
        assert.strictEqual(h.content[0].id, `evt_ov_${pad(LIMIT + 1)}`, 'equal times: the highest id first');
        assert.ok(!ids(h).includes('evt_ov_00001'), 'equal times: the lowest id is the one cut');
        const r = file(over, 'events-replay.json');
        assert.strictEqual(r.content.length, LIMIT);
        assert.strictEqual(r.content[0].id, `evt_ovr_${pad(LIMIT + 1)}`);
        assert.ok(!ids(r).includes('evt_ovr_00001'), 'the replay tier is cut the same way');
        const t = file(over, 'agent-tasks.json');
        assert.strictEqual(t.content.length, LIMIT);
        assert.strictEqual(t.content[0].id, 'tsk_ov_00001', 'tasks stay oldest first, the id breaking a tie');
        assert.ok(!ids(t).includes(`tsk_ov_${pad(LIMIT + 1)}`));
        for (const f of over.files) assert.deepStrictEqual(Object.keys(f).sort(), ['content', 'name'], `${f.name} goes out in the contract's file shape`);
        const text = JSON.stringify(over);
        assert.ok(!text.includes('private words') && !text.includes('task body') && !text.includes('result words'), 'no payload or task body');
        assert.ok(!text.includes('_th_') && !text.includes('_thr_') && !text.includes(OTHER), 'nobody else\'s rows');
        console.log('  ✓ one over the limit: every cut file named, a stable cut, nobody else\'s rows');

        // Below the limit: all rows in order, nothing marked; the empty task section has no file.
        const under = await accountData.exportPart(UNDER);
        assert.deepStrictEqual(under.truncated, []);
        assert.deepStrictEqual(ids(file(under, 'events.json')), ['evt_nd_00003', 'evt_nd_00002', 'evt_nd_00001'], 'newest first, the id breaking a tie');
        assert.deepStrictEqual(ids(file(under, 'events-replay.json')), ['evt_ndr_00002', 'evt_ndr_00001']);
        assert.strictEqual(file(under, 'agent-tasks.json'), undefined, 'an empty section has no file and is not marked');
        console.log('  ✓ below the limit: every row, newest first, an empty section left out');

        // A section that fails to read fails the part: nothing is sent and nothing is guessed cut; Events redelivers.
        const failing = Object.create(d.db);
        failing.many = (sql, params) => (/events_archive/.test(sql) ? Promise.reject(new Error('replay tier unreachable')) : d.db.many(sql, params));
        const broken = create({ db: failing });
        await assert.rejects(() => broken.exportPart(UNDER), /replay tier unreachable/);
        const sent = [];
        const send = async (path, body) => { sent.push({ path, body }); return { ok: true, status: 200 }; };
        await d.db.exec(`CREATE TABLE IF NOT EXISTS account_data_events (id TEXT PRIMARY KEY, kind TEXT NOT NULL, subject TEXT NOT NULL,
            outcome JSONB, applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), sent_at TIMESTAMPTZ)`);
        const ev = { event_type: 'network.account.export_requested', source: 'network', payload: { export_id: 'exp_01JZ0000000000000000000EX1', subject: UNDER } };
        await assert.rejects(() => broken.apply(ev, { send }), /replay tier unreachable/);
        assert.strictEqual(sent.length, 0, 'no part without the replay tier is sent');
        assert.strictEqual(await accountData.apply(ev, { send }), 'exported', 'the redelivery succeeds once the tier answers');
        assert.strictEqual(sent.length, 1);
        assert.deepStrictEqual(sent[0].body.truncated, []);
        assert.deepStrictEqual(sent[0].body.files.map((f) => f.name).sort(), ['events-replay.json', 'events.json']);
        console.log('  ✓ a failed section fails the part instead of leaving a file out');
    } finally { await d.close(); }
})().catch((err) => { console.error(err); process.exit(1); });
