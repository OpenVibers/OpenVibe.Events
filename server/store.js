'use strict';
/**
 * The durable store (PostgreSQL through openvibe-sdk/db). An event is committed, together with one
 * delivery row per matching subscription, before anything is sent anywhere: "event persists before
 * consumer delivery". Global order is `seq`, handed out from a counter that never goes backwards,
 * even after retention has pruned the newest rows. Beside it a cursor (./cursor.js) names a seq plus
 * the retention epoch — ADR-042 decision 7; seq stays on the wire for one release.
 *
 * Retention is tiered (ADR-042 decision 8): prune() moves a hot event older than retention.hot into events_archive
 * (./archive.js) in the transaction that deletes it, and pulls, scans and by-id reads span both tiers with one cursor.
 */
const fs = require('fs');
const path = require('path');
const { createDb } = require('openvibe-sdk/db');
const topics = require('./topics');
const apps = require('./apps');
const redaction = require('./redaction');
const cursor = require('./cursor');
const archive = require('./archive');
const { carrierClass, orderingKey } = require('./fabric/policy');
const { createUsage, deliveryCode } = require('./usage');
const { pruneReceipts, DEFAULT_PUBLISH_DAYS, MIN_CONSUMER_DAYS } = require('./receipt-retention');

const PRIORITY_RANK = { critical: 0, important: 1, low: 2 };
const RANK_PRIORITY = ['critical', 'important', 'low'];
const DAY_MS = 24 * 60 * 60 * 1000;

const MIGRATIONS = path.join(__dirname, '..', 'migrations');
const DEV_PGLITE = path.join(__dirname, '..', 'data', 'pglite');

const PUBLISH_RECEIPT = 'events:publish';  // receipts' consumer column for accepted publishes

/**
 * Rows with seq > ? (and `filter`) from the hot store and the replay tier's current epoch, in seq order, LIMIT ?.
 * Both branches return the hot row's columns plus `body` (NULL for a hot row; a replay row's compressed rest).
 */
function spanTiers(filter) {
    return `SELECT * FROM (
        SELECT ${[...archive.COLUMNS, ...archive.BODY].join(', ')}, NULL::bytea AS body FROM events WHERE seq > ? ${filter}
        UNION ALL
        SELECT ${archive.COLUMNS.join(', ')}, ${archive.BODY.map(c => `NULL AS ${c}`).join(', ')}, body FROM events_archive
            WHERE seq > ? ${filter} AND epoch = (SELECT value FROM store_epoch WHERE name = 'events')
    ) t ORDER BY seq LIMIT ?`;
}

/** A spanTiers row → the hot row shape. */
function fromTier(r) {
    if (r.body) return archive.unpack(r);
    delete r.body;
    return r;
}

/**
 * The serving handle (ADR-035): DATABASE_URL through PgBouncer; in development without it, an embedded PGlite database
 * in data/pglite. Migrations run first, as the owner (DATABASE_DIRECT_URL), or on the embedded handle. The columns added
 * after the first release (developer apps, ADR-014; redaction) and the sequence row are in migrations/0001_initial.sql.
 */
async function openDb(config, { log = console, registry } = {}) {
    if (!config.db.url) {
        if (config.isProduction) throw new Error('DATABASE_URL is not set: production serves from PostgreSQL (OpenVibe.Host roles/data add-service.sh events)');
        log.warn(`[events] DATABASE_URL unset: embedded PGlite database in ${DEV_PGLITE} (development only, one process)`);
        fs.mkdirSync(DEV_PGLITE, { recursive: true });
        const db = createDb({ pglite: DEV_PGLITE, service: 'events', registry, log });
        await db.migrate({ dir: MIGRATIONS, log });
        return db;
    }
    if (!config.db.directUrl) throw new Error('DATABASE_DIRECT_URL is not set: migrations run with the owner role on a direct connection');
    const owner = createDb({ url: config.db.directUrl, service: 'events-migrate', max: 1, log });
    try { await owner.migrate({ dir: MIGRATIONS, log }); } finally { await owner.close(); }
    return createDb({ url: config.db.url, service: 'events', registry, log });
}

class StoreError extends Error {
    constructor(status, code, detail, extra) {
        super(detail);
        this.status = status;
        this.code = code;
        this.extra = extra;
    }
}

/** Stored row -> the envelope exactly as consumers see it. */
function rowToEnvelope(row) {
    const stored = JSON.parse(row.payload);
    return {
        event_id: row.id,
        trace_id: row.trace_id,
        event_type: row.event_type,
        version: row.version,
        source: row.source,
        actor: JSON.parse(row.actor),
        timestamp: row.occurred_at,
        priority: row.priority,
        visibility: row.visibility,
        // A tombstone left by an older account erasure named the person in redacted_by, and kept them as its
        // subject when the event was about them: neither is sent.
        subject: redaction.outboundSubject(row, stored),
        payload: redaction.outboundPayload(row, stored),
    };
}

function subscriptionView(row, { withSecret = false } = {}) {
    const out = {
        id: row.id,
        consumer: row.consumer,
        topic_pattern: row.topic_pattern,
        endpoint: row.endpoint,
        enabled: Boolean(row.enabled),
        retry_policy: row.retry_policy ? JSON.parse(row.retry_policy) : null,
        created_at: new Date(row.created_at).toISOString(),
        updated_at: new Date(row.updated_at).toISOString(),
    };
    if (row.project_id) {
        out.project_id = row.project_id;
        out.env = row.env || 'production';
    }
    if (withSecret) out.secret = row.secret;
    return out;
}

function createStore(db, { clock = { now: () => Date.now() }, maxHops = 8, usage: usageConfig = { enabled: true }, policies = null, planner = null, countsCacheMs = 0 } = {}) {
    // Project usage rollups (./usage.js): counted in the transactions below, sent as events.usage.recorded.
    const usage = createUsage(db, { clock, enabled: usageConfig.enabled !== false });
    const q = {
        getEvent: db.prepare('SELECT * FROM events WHERE id = ?'),
        getReceipt: db.prepare('SELECT processed_at FROM idempotency_receipts WHERE consumer = ? AND event_id = ?'),
        addReceipt: db.prepare('INSERT INTO idempotency_receipts (consumer, event_id, processed_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING'),
        nextSeq: db.prepare("UPDATE sequences SET value = value + 1 WHERE name = 'events' RETURNING value"),
        lastSeq: db.prepare("SELECT value FROM sequences WHERE name = 'events'"),
        // The oldest position either tier still holds; replay rows count in the current epoch only.
        minSeq: db.prepare(`SELECT LEAST((SELECT MIN(seq) FROM events),
            (SELECT MIN(seq) FROM events_archive WHERE epoch = (SELECT value FROM store_epoch WHERE name = 'events'))) AS s`),
        getArchived: db.prepare('SELECT * FROM events_archive WHERE id = ?'),
        archivedBySubject: db.prepare(`SELECT * FROM events_archive WHERE source = ? AND subject_type = ? AND subject_id = ?
            AND redacted_at IS NULL AND redacts = 0`),
        epoch: db.prepare("SELECT value FROM store_epoch WHERE name = 'events'"),
        bumpEpoch: db.prepare("UPDATE store_epoch SET value = value + 1 WHERE name = 'events' RETURNING value"),
        // Hop depth counts only rows the publisher's own tenancy can have caused: a first-party
        // publish ignores app events (an app that saw a public trace_id cannot poison that trace), an
        // app publish counts first-party rows plus its own project and environment.
        chainHops: db.prepare('SELECT MAX(hops) AS h FROM events WHERE trace_id = ? AND source != ? AND project_id IS NULL'),
        chainHopsApp: db.prepare(`SELECT MAX(hops) AS h FROM events WHERE trace_id = ? AND source != ?
            AND (project_id IS NULL OR (project_id = ? AND env = ?))`),
        selfRepeats: db.prepare(`SELECT COUNT(*) AS n FROM events WHERE trace_id = ? AND source = ? AND event_type = ?
            AND subject_type = ? AND subject_id = ? AND (request_id IS NULL OR request_id != ?)`),
        insertEvent: db.prepare(`INSERT INTO events (id, seq, event_type, version, source, actor, subject_type, subject_id,
            subject_revision, trace_id, priority, visibility, occurred_at, received_at, payload, hops, publisher, request_id,
            project_id, env, size_bytes, redacts)
            VALUES (@id, @seq, @event_type, @version, @source, @actor, @subject_type, @subject_id, @subject_revision,
            @trace_id, @priority, @visibility, @occurred_at, @received_at, @payload, @hops, @publisher, @request_id,
            @project_id, @env, @size_bytes, @redacts)`),
        redactBySubject: db.prepare(`SELECT * FROM events WHERE source = ? AND subject_type = ? AND subject_id = ?
            AND redacted_at IS NULL AND redacts = 0`),
        applyTombstone: db.prepare(`UPDATE events SET payload = @payload, actor = @actor, size_bytes = @size_bytes,
            redacted_at = @redacted_at, redacted_by = @redacted_by WHERE id = @id AND redacted_at IS NULL`),
        firstSeqSince: db.prepare(`SELECT LEAST((SELECT MIN(seq) FROM events WHERE received_at >= ?),
            (SELECT MIN(seq) FROM events_archive WHERE received_at >= ? AND epoch = (SELECT value FROM store_epoch WHERE name = 'events'))) AS s`),
        enabledSubs: db.prepare('SELECT id, topic_pattern, project_id, env FROM subscriptions WHERE enabled = 1'),
        projectRecent: db.prepare('SELECT COUNT(*) AS n FROM events WHERE project_id = ? AND env = ? AND received_at > ?'),
        projectBytes: db.prepare('SELECT COALESCE(SUM(size_bytes), 0)::bigint AS b FROM events WHERE project_id = ? AND env = ?'),
        // A revocation is not a pause (it opens no gap) and closes a paused subscription's gaps: what was published while
        // the app was paused (and then revoked) must never reach it after a later grant (setEnabled, resumeSubscription).
        disableAppSubs: db.prepare('UPDATE subscriptions SET enabled = 0, updated_at = ? WHERE consumer = ? AND enabled = 1'),
        dropAppGaps: db.prepare('DELETE FROM subscription_gaps WHERE subscription_id IN (SELECT id FROM subscriptions WHERE consumer = ?)'),
        revoke: db.prepare(`INSERT INTO app_revocations (consumer, scope, revoked_at) VALUES (?, ?, ?)
            ON CONFLICT(consumer, scope) DO UPDATE SET revoked_at = GREATEST(app_revocations.revoked_at, excluded.revoked_at)`),
        revokedAt: db.prepare('SELECT revoked_at FROM app_revocations WHERE consumer = ? AND scope = ?'),
        dropSpentTickets: db.prepare('DELETE FROM spent_tickets WHERE expires_at <= ?'),
        spendTicket: db.prepare('INSERT INTO spent_tickets (jti, expires_at) VALUES (?, ?) ON CONFLICT (jti) DO NOTHING'),
        insertDelivery: db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, attempt, status,
            next_attempt_at, ordering_key, carrier, created_at, updated_at) VALUES (?, ?, ?, ?, 0, 'pending', ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`),
        insertPlacement: db.prepare(`INSERT INTO delivery_placements (carrier_class, ordering_key, carrier, result, decided_at)
            VALUES (?, ?, ?, ?, ?)`),
        // The carrier a (subscription, ordering key) currently has a backlog on: what pins new deliveries of the key.
        backlogCarrier: db.prepare(`SELECT carrier FROM deliveries WHERE subscription_id = ? AND ordering_key = ? AND status IN ('pending', 'failed')
            AND carrier IS NOT NULL ORDER BY seq LIMIT 1`),
        // One statement over both tiers (one snapshot): an event the prune moves between two reads can be in neither.
        afterSeq: db.prepare(spanTiers('')),
        afterSeqLike: db.prepare(spanTiers("AND event_type ILIKE ? ESCAPE '\\'")),
    };

    // ── Events ───────────────────────────────────────────────

    /**
     * Store a batch atomically. `items` are validated envelopes with defaults filled. Returns
     * { results: [{ event_id, seq, duplicate }], inserted: [row] }. Throws StoreError for an id
     * conflict, a detected loop or an exceeded project quota; nothing of the batch is stored then.
     *
     * `project` ({ projectId, env, publishPerMinute, retainedBytes }) marks an app publish: the rows
     * carry project_id and env, and the project's rate and retained-bytes quotas are checked here,
     * inside the transaction, against what is already stored.
     */
    const insertBatch = async (items, { publisher, requestId, project = null }) => await db.tx(async () => {
        const now = clock.now();
        const epoch = (await q.epoch.get()).value;   // the retention epoch the stored positions belong to (ADR-042)
        const results = [];
        const inserted = [];
        const deliveries = [];        // the newly fanned-out deliveries, for the carrier signal after the commit
        const placementRecords = [];  // (class, key) decisions that changed, written in this transaction
        // The enabled subscriptions are read once this transaction holds the sequence row (its first nextSeq below), never
        // before: a pause or resume takes the same row (setEnabled), so every event of a position at or before the one it
        // records was fanned out with the subscription as it was before, and every later one with it as it is after.
        let subs = null;
        let recent = null;
        let bytes = null;
        if (project) {
            recent = (await q.projectRecent.get(project.projectId, project.env, now - 60 * 1000)).n;
            bytes = (await q.projectBytes.get(project.projectId, project.env)).b;
        }
        for (const env of items) {
            // An id is stored once across the tiers: one moved to replay is still a duplicate (with its position).
            const existing = await q.getEvent.get(env.event_id) || await q.getArchived.get(env.event_id);
            if (existing) {
                if (existing.source !== env.source || existing.event_type !== env.event_type) {
                    throw new StoreError(409, 'events.id_conflict', `event ${env.event_id} already exists with different content`);
                }
                results.push({ event_id: env.event_id, duplicate: true, cursor: cursor.encode(existing.seq, existing.epoch ?? epoch) });
                continue;
            }
            if (await q.getReceipt.get(PUBLISH_RECEIPT, env.event_id)) {
                results.push({ event_id: env.event_id, duplicate: true, pruned: true });
                continue;
            }
            // Loop guard: depth of the cross-service chain in this trace, and how often this exact
            // (source, type, subject) already happened in the trace from other publish calls.
            const chainRow = project
                ? await q.chainHopsApp.get(env.trace_id, env.source, project.projectId, project.env)
                : await q.chainHops.get(env.trace_id, env.source);
            const chain = (chainRow.h || 0) + 1;
            const repeats = (await q.selfRepeats.get(env.trace_id, env.source, env.event_type, env.subject.type, env.subject.id, requestId || '')).n + 1;
            const hops = Math.max(chain, repeats);
            if (hops > maxHops) {
                throw new StoreError(409, 'events.loop_detected',
                    `trace ${env.trace_id} already carries ${hops - 1} hops for ${env.event_type}; refusing to extend a probable loop`,
                    { event_id: env.event_id, hops: hops - 1, max_hops: maxHops });
            }
            const payloadJson = JSON.stringify(env.payload);
            const actorJson = JSON.stringify(env.actor);
            const sizeBytes = Buffer.byteLength(payloadJson) + Buffer.byteLength(actorJson) + env.event_type.length + env.subject.id.length;
            if (project) {
                recent += 1;
                bytes += sizeBytes;
                if (project.publishPerMinute && recent > project.publishPerMinute) {
                    throw new StoreError(429, 'events.quota_exceeded', `project ${project.projectId} (${project.env}) may publish at most ${project.publishPerMinute} events per minute`,
                        { quota: 'publish_rate', limit: project.publishPerMinute, window: 'minute', retry_after: 60 });
                }
                if (project.retainedBytes && bytes > project.retainedBytes) {
                    throw new StoreError(429, 'events.quota_exceeded', `project ${project.projectId} (${project.env}) may keep at most ${project.retainedBytes} bytes of events`,
                        { quota: 'retained_bytes', limit: project.retainedBytes, used: bytes - sizeBytes });
                }
            }
            const seq = (await q.nextSeq.get()).value;
            if (!subs) subs = await q.enabledSubs.all();
            const row = {
                id: env.event_id,
                seq,
                event_type: env.event_type,
                version: env.version,
                source: env.source,
                actor: actorJson,
                subject_type: env.subject.type,
                subject_id: env.subject.id,
                subject_revision: env.subject.revision ?? null,
                trace_id: env.trace_id,
                priority: env.priority,
                visibility: env.visibility,
                occurred_at: env.timestamp,
                received_at: now,
                payload: payloadJson,
                hops,
                publisher,
                request_id: requestId || null,
                project_id: project ? project.projectId : null,
                env: project ? project.env : 'production',
                size_bytes: sizeBytes,
                redacts: 0,
            };
            const directive = redaction.parseDirective(env.payload);
            if (directive && directive.error) throw new StoreError(422, 'events.invalid_redaction', directive.error, { event_id: env.event_id });
            if (directive) row.redacts = 1;
            await q.insertEvent.run(row);
            await q.addReceipt.run(PUBLISH_RECEIPT, env.event_id, now);
            // The ordering key is a property of the event type (ADR-042 decision 4): resolve it once per event and give
            // every delivery of it the same key. No policy row (the default) resolves to null and behaves as before.
            // Publisher intent is not read: the publish contract has no intent field.
            const resolved = policies ? await policies.resolve(env.event_type) : { policy: null };
            const key = resolved.policy ? orderingKey(resolved.policy, env) : null;
            const klass = resolved.policy ? carrierClass(resolved.policy) : null;
            // The planner (ADR-042 decision 5) picks the carrier for this (class, key) and records a change. Its chosen
            // carrier is written on every delivery; a decision that changes is recorded in delivery_placements once.
            const decision = (planner && klass) ? planner.place(klass, key, resolved.policy) : null;
            if (decision && decision.record) placementRecords.push(decision.record);
            row.carrier_class = klass;
            row.carrier = decision ? decision.carrier : null;
            for (const s of subs) {
                if (!apps.deliverable(s, row)) continue;
                // Pinning (decision 4): while this subscription has a backlog on carrier X for this key, stay on X.
                let carrier = row.carrier;
                if (planner && key && carrier) {
                    const pin = await q.backlogCarrier.get(s.id, key);
                    if (pin && pin.carrier) carrier = pin.carrier;
                }
                await q.insertDelivery.run(env.event_id, s.id, seq, PRIORITY_RANK[env.priority], now, key, carrier, now, now);
                if (carrier) deliveries.push({ event_id: env.event_id, subscription_id: s.id, carrier, carrier_class: klass, ordering_key: key });
            }
            await revocationHook(row, now);
            results.push({ event_id: env.event_id, duplicate: false, cursor: cursor.encode(seq, epoch) });
            inserted.push(row);
            if (directive) {
                const redacted = await applyRedaction(row, directive, now);
                // Rows stored earlier in this batch are fanned out after the commit from memory: they
                // must go out as the tombstones they now are.
                for (const t of redacted) {
                    const mine = inserted.find(r => r.id === t.id);
                    if (mine) Object.assign(mine, t.columns);
                }
            }
        }
        // An app publish counts toward its project's usage in the same transaction as the rows.
        if (project && inserted.length) {
            await usage.record({ projectId: project.projectId, env: project.env, capability: 'events.app.publish', unit: 'events', quantity: inserted.length, at: now });
        }
        // A (class, key) decision that changed is recorded once, in the same transaction as the deliveries it covers.
        for (const rec of placementRecords) {
            await q.insertPlacement.run(rec.carrier_class, rec.ordering_key, rec.carrier, JSON.stringify(rec.result), rec.decided_at);
        }
        return { results, inserted, deliveries };
    });

    /**
     * Turn the targets of `directive` (server/redaction.js) into tombstones on behalf of `by` (the
     * stored row of the redacting event), in either tier. Throws StoreError 403 when an event id names
     * an event of another owner. Returns [{ id, seq, columns }] for the rows it rewrote.
     */
    async function applyRedaction(by, directive, now) {
        const targets = new Map();   // id -> the row (hot, or unpacked from replay)
        for (const id of directive.eventIds) {
            const hot = await q.getEvent.get(id);
            const archived = hot ? null : await q.getArchived.get(id);
            const r = hot || (archived && archive.unpack(archived));
            if (!r) continue;   // never stored, or pruned already
            if (!redaction.sameOwner(by, r)) {
                throw new StoreError(403, 'events.redaction_not_allowed', `event ${id} belongs to ${r.source}; ${by.source} may redact only its own events`,
                    { event_id: by.id, target: id });
            }
            if (r.redacted_at == null && !r.redacts) targets.set(r.id, r);
        }
        if (directive.subjectType) {
            for (const subjectId of directive.subjectIds) {
                for (const r of await q.redactBySubject.all(by.source, directive.subjectType, subjectId)) {
                    if (redaction.sameOwner(by, r)) targets.set(r.id, r);
                }
                for (const a of await q.archivedBySubject.all(by.source, directive.subjectType, subjectId)) {
                    const r = archive.unpack(a);
                    if (redaction.sameOwner(by, r)) targets.set(r.id, r);
                }
            }
        }
        const out = [];
        for (const r of targets.values()) {
            if (r.id === by.id) continue;
            const columns = redaction.tombstone(r, { by: by.id, at: now });
            // A hot row the prune moved since it was read is tombstoned where it is now: the move holds the row lock
            // until it commits, so the hot UPDATE finds nothing and the replay row is visible to the next statement.
            if ((await q.applyTombstone.run({ id: r.id, ...columns })).changes || await tombstoneArchived(r.id, columns)) {
                out.push({ id: r.id, seq: r.seq, columns });
            }
        }
        return out;
    }

    /** Rewrite a replay row as a tombstone (its body re-packed). False when it is not there or already redacted. */
    async function tombstoneArchived(id, columns) {
        const a = await db.prepare('SELECT * FROM events_archive WHERE id = ? AND redacted_at IS NULL FOR UPDATE').get(id);
        if (!a) return false;
        const row = { ...archive.unpack(a), ...columns };
        return (await db.prepare('UPDATE events_archive SET body = ?, redacted_at = ? WHERE id = ?').run(archive.pack(row), columns.redacted_at, id)).changes === 1;
    }

    /**
     * Operator redaction (scripts/redact-backfill.js): what an event of first-party `source` carrying
     * `directive` (the payload.redacts object) would have redacted. The tombstones name `by` as
     * redacted_by. Same owner rule as a publish. Returns the rewritten [{ id, seq }].
     */
    const redact = async (source, directive, { by = 'operator', now = clock.now() } = {}) => await db.tx(async () => {
        const parsed = redaction.parseDirective({ redacts: directive });
        if (!parsed || parsed.error) throw new StoreError(422, 'events.invalid_redaction', parsed ? parsed.error : 'nothing to redact');
        return (await applyRedaction({ id: by, source, project_id: null, env: 'production' }, parsed, now)).map(({ id, seq }) => ({ id, seq }));
    });

    /**
     * Network tells Events when an app loses its access (network.app.revoked, also sent for every
     * app of an archived project) or its events.app.subscribe grant (network.grant.changed). The
     * app's subscriptions stop at once, in the same transaction that stores the event, so a
     * revocation reaches deliveries without waiting for anything else.
     */
    async function revocationHook(row, now) {
        if (row.source !== 'network' || row.project_id || row.subject_type !== 'app') return;
        let payload = {};
        try { payload = JSON.parse(row.payload) || {}; } catch { payload = {}; }
        let scope = null;
        if (row.event_type === 'network.app.revoked') scope = 'app';
        else if (row.event_type === 'network.grant.changed' && ['events.app.subscribe', 'events.app.*', 'events.*'].includes(payload.capability)
            && !['approved', 'requested'].includes(payload.to)) scope = 'events.app.subscribe';
        if (!scope || !/^app_[0-9A-HJKMNP-TV-Z]{26}$/.test(row.subject_id)) return;
        const consumer = `app:${row.subject_id}`;
        const at = Date.parse(row.occurred_at);
        await q.revoke.run(consumer, scope, Number.isFinite(at) ? at : now);
        await q.disableAppSubs.run(now, consumer);
        await q.dropAppGaps.run(consumer);
    }

    /** When Network revoked `consumer` (app:app_…) for `scope` ('app' | 'events.app.subscribe'), in ms; or null. */
    async function revokedAt(consumer, scope) {
        const r = await q.revokedAt.get(consumer, scope);
        return r ? r.revoked_at : null;
    }

    /**
     * Spends a realtime ticket: true the first time `jti` is seen while it is unexpired, false ever after (across restarts
     * and processes: one row per jti, kept until `expiresAt`, ms). Expired rows go first; an expired ticket never gets here.
     */
    async function spendTicket(jti, expiresAt, now = Date.now()) {
        await q.dropSpentTickets.run(now);
        return (await q.spendTicket.run(jti, expiresAt)).changes === 1;
    }

    /** The stored row of an event, hot or replay (an unpacked replay row also carries its `epoch`); null when neither tier has it. */
    async function getEvent(id) {
        const hot = await q.getEvent.get(id);
        if (hot) return hot;
        const archived = await q.getArchived.get(id);
        return archived ? archive.unpack(archived) : null;
    }

    /** The resolved delivery policy (../fabric/policy.js) for an event type, or null when no library is attached. */
    async function resolvePolicy(eventType) {
        return policies ? (await policies.resolve(eventType)).policy : null;
    }

    async function lastSeq() {
        return (await q.lastSeq.get()).value;
    }

    /** First seq received at or after `ms`; the next seq to be handed out when there is none. */
    async function firstSeqSince(ms) {
        const m = (await q.firstSeqSince.get(ms, ms)).s;
        return m == null ? await lastSeq() + 1 : m;
    }

    /** Oldest seq still stored; when the table is empty, the next seq to be handed out. */
    async function oldestSeq() {
        const m = (await q.minSeq.get()).s;
        return m == null ? await lastSeq() + 1 : m;
    }

    /** The retention epoch of the hot store (ADR-042 decision 7): a cursor carries it so a position from a previous
     *  epoch — after a truncate or a re-import — is answered with a gap, never used as if it were current. */
    async function epoch() {
        return (await q.epoch.get()).value;
    }

    /** Advance the retention epoch. Called only when the hot store is truncated or re-imported. Returns the new epoch. */
    async function bumpEpoch() {
        return (await q.bumpEpoch.get()).value;
    }

    /**
     * Events with seq > afterSeq that match any of `patterns`, in order, filtered by `accept(row)`.
     * Scans at most `scanMax` rows; returns { rows, cursor } where cursor is the last seq examined
     * (so a pull consumer's cursor moves past rows that did not match). Spans the replay tier and the
     * hot store as one sequence (ADR-042 decision 8): replay rows come back unpacked, in the hot shape.
     */
    async function scan(afterSeq, { patterns = ['*'], limit = 100, scanMax = 5000, accept = () => true } = {}) {
        const rows = [];
        let cursor = afterSeq;
        let scanned = 0;
        const single = patterns.length === 1 && patterns[0] !== '*' ? topics.toLike(patterns[0]) : null;
        for (;;) {
            const page = (single ? await q.afterSeqLike.all(cursor, single, cursor, single, 500) : await q.afterSeq.all(cursor, cursor, 500)).map(fromTier);
            for (const row of page) {
                scanned++;
                cursor = row.seq;
                if (patterns.some(p => topics.matches(p, row.event_type)) && accept(row)) rows.push(row);
                if (rows.length >= limit || scanned >= scanMax) break;
            }
            if (rows.length >= limit || scanned >= scanMax) break;
            if (page.length < 500) {
                // Reached the end. With the ILIKE narrowing, rows that were never fetched cannot match,
                // so the cursor may move up to the latest seq handed out.
                if (single) cursor = Math.max(cursor, await lastSeq());
                break;
            }
        }
        return { rows, cursor };
    }

    // ── Subscriptions ────────────────────────────────────────

    async function createSubscription({ id, consumer, topicPattern, endpoint, secret, retryPolicy, projectId = null, env = 'production' }) {
        const now = clock.now();
        await db.prepare(`INSERT INTO subscriptions (id, consumer, topic_pattern, endpoint, secret, enabled, retry_policy, created_at, updated_at, project_id, env)
            VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)`).run(id, consumer, topicPattern, endpoint, secret, retryPolicy ? JSON.stringify(retryPolicy) : null, now, now, projectId, env);
        return await getSubscription(id);
    }
    async function countProjectSubscriptions(projectId, env) {
        return (await db.prepare('SELECT COUNT(*) AS n FROM subscriptions WHERE project_id = ? AND env = ?').get(projectId, env)).n;
    }
    async function getSubscription(id) {
        return await db.prepare('SELECT * FROM subscriptions WHERE id = ?').get(id) || null;
    }
    async function listSubscriptions(consumer) {
        return consumer
            ? await db.prepare('SELECT * FROM subscriptions WHERE consumer = ? ORDER BY created_at, id').all(consumer)
            : await db.prepare('SELECT * FROM subscriptions ORDER BY created_at, id').all();
    }
    async function countSubscriptions(consumer) {
        return (await db.prepare('SELECT COUNT(*) AS n FROM subscriptions WHERE consumer = ?').get(consumer)).n;
    }
    /**
     * Every subscription of one project, for the authority resource index (server/api/resources.js): `?project=prj_…`
     * is its tenancy boundary, so a row of another project — or a project-less first-party one — is never returned.
     * The optional consumer is the raw user subject used as the resource summary's owner id.
     */
    async function listProjectSubscriptions(projectId, consumer = null) {
        return consumer
            ? await db.prepare('SELECT * FROM subscriptions WHERE project_id = ? AND consumer = ? ORDER BY id').all(projectId, consumer)
            : await db.prepare('SELECT * FROM subscriptions WHERE project_id = ? ORDER BY id').all(projectId);
    }
    /** Rotate a subscription's secret: the old one keeps signing (next to the new) until overlapMs from now. */
    async function rotateSubscriptionSecret(id, secret, overlapMs) {
        const now = clock.now();
        await db.prepare('UPDATE subscriptions SET previous_secret = secret, previous_secret_until = ?, secret = ?, updated_at = ? WHERE id = ?')
            .run(now + Math.max(0, overlapMs), secret, now, id);
        return await getSubscription(id);
    }

    /**
     * Pause or resume, inside a transaction that holds the sequence row (`head`, lockHead). A paused subscription gets no
     * fan-out, so each pause opens an interval of its own in subscription_gaps (after_seq: the last position before it)
     * and a resume closes it (until_seq: the last position published while it was paused). Only those intervals are the
     * gap: what was published while it was on between two pauses was fanned out and is never in one. A pause at the very
     * position a resume closed its interval (nothing was published while it was on) reopens that interval. Every publish
     * takes the same row before it reads the enabled subscriptions (insertBatch): a publish still in flight finishes
     * first, and the next one starts after, so both ends are exact in either commit order. A resume never sends or drops
     * the missed events by itself (resolveGap).
     */
    const lockHead = async () => Number((await db.prepare("SELECT value FROM sequences WHERE name = 'events' FOR UPDATE").get()).value);
    async function setEnabled(id, enabled, head) {
        const was = await db.prepare('SELECT enabled FROM subscriptions WHERE id = ? FOR UPDATE').get(id);
        if (!was) return;
        await db.prepare('UPDATE subscriptions SET enabled = ?, updated_at = ? WHERE id = ?').run(enabled ? 1 : 0, clock.now(), id);
        if (enabled) {
            await db.prepare('UPDATE subscription_gaps SET until_seq = ? WHERE subscription_id = ? AND until_seq IS NULL').run(head, id);
        } else if (Number(was.enabled) === 1) {
            // An interval still open on a subscription that was on: a resume that recorded no end (the previous release,
            // which knows nothing of this table, after a rollback). Where it really ended is unknown, so it runs up to
            // this pause and is reopened by it below: one open interval, never a second one (whose primary key collided
            // when nothing was published since, and answered every pause 500). What was fanned out meanwhile has a
            // delivery and is never missed.
            await db.prepare('UPDATE subscription_gaps SET until_seq = ? WHERE subscription_id = ? AND until_seq IS NULL').run(head, id);
            const reopened = (await db.prepare('UPDATE subscription_gaps SET until_seq = NULL WHERE subscription_id = ? AND until_seq = ?').run(id, head)).changes;
            if (!reopened) await db.prepare('INSERT INTO subscription_gaps (subscription_id, after_seq) VALUES (?, ?)').run(id, head);
        }
    }
    const setSubscriptionEnabled = async (id, enabled) => await db.tx(async () => {
        await setEnabled(id, enabled, await lockHead());
        return await getSubscription(id);
    });

    /**
     * The caller may still resume `sub`, decided in the resume's own transaction: after the sequence row (a revocation is
     * stored by a publish holding it, revocationHook) and with the subscription's row locked, so a revocation is either
     * seen here or commits after the resume and disables it again. `who`: { kind: 'service'|'app', consumer, projectId,
     * env, issuedAt (ms, the token's iat) }. Throws a StoreError (the transaction then changes nothing).
     */
    async function authorizeResume(sub, who) {
        const app = who.kind === 'app';
        if (!sub || sub.consumer !== who.consumer || (app && (sub.project_id !== who.projectId || (sub.env || 'production') !== who.env))) {
            throw new StoreError(404, 'events.not_found', 'no such subscription');
        }
        if (!app) return;
        const revoked = async (scope) => {
            const at = await revokedAt(who.consumer, scope);
            return at != null && Number(who.issuedAt) <= Number(at);
        };
        if (await revoked('app')) throw new StoreError(401, 'token.revoked', 'this app was revoked');
        if (await revoked('events.app.subscribe')) {
            throw new StoreError(403, 'capability.denied', 'events.app.subscribe was revoked after this token was issued');
        }
    }

    /**
     * POST …/enable: authorize, resume and settle the gap in ONE transaction, so a pause that commits after it opens a gap
     * of its own, a revocation is never followed by an enable (authorizeResume, when `principal` is given) and a failure
     * changes nothing (the subscription stays as it was, the gap intact: call again). `missed` is 'keep' (count only),
     * 'deliver' (queue at most `max`) or 'discard'. Returns { subscription, missed } (missed: resolveGap). It holds the
     * sequence row to its commit, as a publish does, so a deliver page is kept to about a large batch's fan-out (1000):
     * publishing waits for it.
     */
    const resumeSubscription = async (id, missed = 'keep', { max = 1000, principal = null } = {}) => await db.tx(async () => {
        const head = await lockHead();
        if (principal) await authorizeResume(await db.prepare('SELECT * FROM subscriptions WHERE id = ? FOR UPDATE').get(id), principal);
        await setEnabled(id, true, head);
        const sub = await db.prepare('SELECT * FROM subscriptions WHERE id = ?').get(id);
        return { subscription: sub, missed: sub ? await resolveGap(sub, missed, max) : null };
    });

    // ── Deliveries ───────────────────────────────────────────

    /**
     * Claim up to `limit` due deliveries for `owner` until `leaseUntil` (ms): the best claimable delivery (by priority
     * class, then seq) of each subscription that has room. A delivery is claimable when it is due and (ADR-042
     * decision 4) it is the head of its ordering key — no lower-seq pending/failed row of the same (subscription, key)
     * and nothing of that key leased — or it has no key at all. At most `subscriptions.max_inflight` deliveries of a
     * subscription are leased at once (default 1 = today); with more, several keys of one subscription run together,
     * never two of one key. The claim locks the subscription rows (FOR UPDATE SKIP LOCKED), so two workers — in one
     * process or many — never claim the same subscription at once, and the lease it writes keeps every other worker off
     * until recordAttempt clears it or it expires (an expired lease is claimable again: delivery is at least once).
     * `maxApp` caps developer-app subscriptions.
     *
     * The leasing UPDATE re-checks everything in its own snapshot (READ COMMITTED does not re-evaluate the candidate
     * query's predicates when the locked row itself did not change): the head condition, that nothing of the key is
     * leased, and that the subscription is under its inflight cap. A claim counts only when it changed exactly one row.
     */
    const claimDeliveries = async (now, limit, { owner, leaseUntil, maxApp = limit } = {}) => {
        if (!owner || !(leaseUntil > now) || limit <= 0) return [];
        // Claimable: due, not leased itself, and the head of its key (no lower-seq pending/failed row of it, nothing of
        // it leased). Three bindings, all `now` (the due check, its own lease and the key's leases). Without its own
        // lease check a delivery with no ordering key stayed claimable while in flight, so a subscription with
        // max_inflight above 1 had the same lowest row claimed up to max_inflight times in one pass: Search's
        // deliveries went out six times each on 2026-11-02 (27,428 "lease expired" lines in 15 minutes).
        const claimable = (d) => `(${d}.status IN ('pending', 'failed') AND ${d}.next_attempt_at <= ?
            AND (${d}.lease_until IS NULL OR ${d}.lease_until <= ?)
            AND (${d}.ordering_key IS NULL OR (
                NOT EXISTS (SELECT 1 FROM deliveries x WHERE x.subscription_id = ${d}.subscription_id
                    AND x.ordering_key = ${d}.ordering_key AND x.status IN ('pending', 'failed') AND x.seq < ${d}.seq)
                AND NOT EXISTS (SELECT 1 FROM deliveries y WHERE y.subscription_id = ${d}.subscription_id
                    AND y.ordering_key = ${d}.ordering_key AND y.lease_until > ?)
            )))`;
        // One binding: `now`, the lease expiry to compare against.
        const leased = (sub) => `(SELECT COUNT(*) FROM deliveries x WHERE x.subscription_id = ${sub} AND x.lease_until > ?)`;
        return await db.tx(async () => {
            // First-party and developer-app subscriptions are fetched apart, each up to its own share, then merged by
            // priority: app subscriptions that outrank first-party ones can never crowd them out of a claim. Only a
            // subscription with a CLAIMABLE delivery is a candidate (a backlog of non-heads cannot occupy claim slots).
            const candidates = (apps, n) => (n <= 0 ? [] : db.prepare(`
                SELECT s.id, s.project_id, s.max_inflight, ${leased('s.id')} AS leased,
                    (SELECT d.priority FROM deliveries d WHERE d.subscription_id = s.id AND ${claimable('d')} ORDER BY d.priority, d.seq LIMIT 1) AS p,
                    (SELECT d.seq FROM deliveries d WHERE d.subscription_id = s.id AND ${claimable('d')} ORDER BY d.priority, d.seq LIMIT 1) AS q
                FROM subscriptions s
                WHERE s.enabled = 1 AND s.project_id IS ${apps ? 'NOT ' : ''}NULL
                  AND EXISTS (SELECT 1 FROM deliveries d WHERE d.subscription_id = s.id AND ${claimable('d')})
                  AND ${leased('s.id')} < s.max_inflight
                ORDER BY p, q LIMIT ?
                FOR UPDATE OF s SKIP LOCKED`).all(now, now, now, now, now, now, now, now, now, now, now, n));
            const subs = [...await candidates(false, limit), ...await candidates(true, Math.min(limit, Math.max(0, maxApp)))]
                .sort((x, y) => Number(x.p) - Number(y.p) || Number(x.q) - Number(y.q));
            const picked = [];
            let apps = 0;
            const next = db.prepare(`SELECT d.*, s.project_id AS app_project_id FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id
                WHERE d.subscription_id = ? AND ${claimable('d')} AND ${leased('d.subscription_id')} < s.max_inflight
                ORDER BY d.priority, d.seq LIMIT 1`);
            // The lease is taken only if it still holds as of NOW (see the method comment): claimable, under the cap,
            // and of a key nothing else is leased on.
            const lease = db.prepare(`UPDATE deliveries d SET lease_owner = ?, lease_until = ? WHERE d.event_id = ? AND d.subscription_id = ?
                AND ${claimable('d')}
                AND ${leased('d.subscription_id')} < (SELECT s.max_inflight FROM subscriptions s WHERE s.id = d.subscription_id)`);
            for (const sub of subs) {
                if (picked.length >= limit) break;
                if (sub.project_id && apps >= maxApp) continue;
                // Up to (max_inflight − leased) deliveries of this subscription in one pass. Stop at the cap here: the
                // old loop asked `next` once more after the last slot was taken, and that lookup could never succeed —
                // its cap filter is false for every row — yet it walked every pending row of the subscription to prove
                // it. On 2026-11-08 that second lookup was half of 111,300 claim lookups and 442 M index tuples a day.
                const room = Math.max(0, Number(sub.max_inflight) - Number(sub.leased));
                for (let claimed = 0; claimed < room;) {
                    if (picked.length >= limit || (sub.project_id && apps >= maxApp)) break;
                    const d = await next.get(sub.id, now, now, now, now);
                    if (!d) break;
                    if ((await lease.run(owner, leaseUntil, d.event_id, d.subscription_id, now, now, now, now)).changes !== 1) break;   // another worker got there first
                    picked.push({ ...d, lease_owner: owner, lease_until: leaseUntil });
                    claimed++;
                    if (sub.project_id) apps++;
                }
            }
            return picked;
        });
    };

    /**
     * Claim exactly one delivery (ADR-042 decision 5; the valkey-v1 QUEUE carrier calls this per stream item): the same
     * claimable + cap + re-check rules as claimDeliveries, applied to the one (event_id, subscription_id). Returns the
     * leased row (with app_project_id) or null when it is not the key's head yet, someone else holds it, it is at its
     * subscription's inflight cap, it is not due, or it is already done. Nothing here depends on the caller: a null
     * answer just means the 500 ms poll will find the delivery when it is due.
     */
    const claimDelivery = async (eventId, subscriptionId, { owner, leaseUntil } = {}) => {
        const now = clock.now();
        if (!owner || !(leaseUntil > now)) return null;
        return await db.tx(async () => {
            // Claims of one subscription are serialised on its row, as in claimDeliveries: without this lock a
            // claim racing the poll re-checks its sub-selects against a snapshot taken before the other claim
            // committed (READ COMMITTED re-evaluates only the updated row), and a delivery could be sent twice or a
            // subscription exceed max_inflight. A subscription another worker is claiming for is skipped: that
            // worker, or the next poll, takes the delivery.
            const locked = await db.prepare('SELECT id FROM subscriptions WHERE id = ? AND enabled = 1 FOR UPDATE SKIP LOCKED').get(subscriptionId);
            if (!locked) return null;
            const r = await db.prepare(`UPDATE deliveries d SET lease_owner = ?, lease_until = ? WHERE d.event_id = ? AND d.subscription_id = ?
                AND d.status IN ('pending', 'failed') AND d.next_attempt_at <= ?
                AND (d.lease_until IS NULL OR d.lease_until <= ?)
                AND (d.ordering_key IS NULL OR (
                    NOT EXISTS (SELECT 1 FROM deliveries x WHERE x.subscription_id = d.subscription_id
                        AND x.ordering_key = d.ordering_key AND x.status IN ('pending', 'failed') AND x.seq < d.seq)
                    AND NOT EXISTS (SELECT 1 FROM deliveries y WHERE y.subscription_id = d.subscription_id
                        AND y.ordering_key = d.ordering_key AND y.lease_until > ?)
                ))
                AND (SELECT COUNT(*) FROM deliveries x WHERE x.subscription_id = d.subscription_id AND x.lease_until > ?)
                    < (SELECT s.max_inflight FROM subscriptions s WHERE s.id = d.subscription_id AND s.enabled = 1)
                RETURNING d.*, (SELECT s.project_id FROM subscriptions s WHERE s.id = d.subscription_id) AS app_project_id`)
                .get(owner, leaseUntil, eventId, subscriptionId, now, now, now, now);
            return r || null;
        });
    };

    /**
     * Record one delivery attempt. `app` ({ projectId, env, traceId }) marks a developer-app
     * subscription: the attempt counts toward the project's events.app.subscribe usage in the same
     * transaction.
     */
    const recordAttempt = async (eventId, subscriptionId, outcome, app = null, owner = null) => await db.tx(async () => {
        const now = clock.now();
        // The attempt is this worker's only while it still holds the lease: after an expiry another worker may have
        // claimed the delivery again, and its result is the one to keep (this one returns false and records nothing).
        if (owner) {
            const held = await db.prepare('SELECT 1 FROM deliveries WHERE event_id = ? AND subscription_id = ? AND lease_owner = ? FOR UPDATE').get(eventId, subscriptionId, owner);
            if (!held) return false;
        }
        if (app) {
            await usage.record({
                projectId: app.projectId, env: app.env, capability: 'events.app.subscribe', unit: 'deliveries', quantity: 1, at: now,
                error: outcome.ok ? null : { code: deliveryCode(outcome), status: outcome.status || undefined, traceId: app.traceId, ref: eventId },
            });
        }
        if (outcome.ok) {
            await db.prepare(`UPDATE deliveries SET status = 'delivered', attempt = ?, delivered_at = ?, last_status = ?, last_error = NULL,
                next_attempt_at = NULL, lease_owner = NULL, lease_until = NULL, updated_at = ? WHERE event_id = ? AND subscription_id = ?`)
                .run(outcome.attempt, now, outcome.status ?? null, now, eventId, subscriptionId);
        } else {
            await db.prepare(`UPDATE deliveries SET status = ?, attempt = ?, last_status = ?, last_error = ?, next_attempt_at = ?,
                lease_owner = NULL, lease_until = NULL, updated_at = ? WHERE event_id = ? AND subscription_id = ?`)
                .run(outcome.dead ? 'dead' : 'failed', outcome.attempt, outcome.status ?? null, String(outcome.error || '').slice(0, 500),
                    outcome.dead ? null : outcome.nextAttemptAt, now, eventId, subscriptionId);
        }
        return true;
    });

    /** Send the closed hours' usage rollups (./usage.js); returns the stored rows. */
    async function flushUsage(opts) {
        return await usage.flush(insertBatch, opts);
    }

    async function getDelivery(eventId, subscriptionId) {
        return await db.prepare('SELECT * FROM deliveries WHERE event_id = ? AND subscription_id = ?').get(eventId, subscriptionId) || null;
    }

    async function listDeliveries({ status, subscriptionId, limit = 100, afterSeq = 0 } = {}) {
        const where = ['seq > ?'];
        const args = [afterSeq];
        if (status) { where.push('status = ?'); args.push(status); }
        if (subscriptionId) { where.push('subscription_id = ?'); args.push(subscriptionId); }
        args.push(limit);
        return await db.prepare(`SELECT * FROM deliveries WHERE ${where.join(' AND ')} ORDER BY seq, subscription_id LIMIT ?`).all(...args);
    }

    /**
     * Queue (again) the given events for one subscription: reset to pending, attempt 0, due now.
     * Only retained events that match the subscription's topic are queued. Returns the count.
     */
    const QUEUE_COLS = 'id, seq, priority, event_type, visibility, project_id, env, subject_type, subject_id, actor, payload';
    const requeue = async (sub, { fromSeq, eventIds, max = 10000 }) => await db.tx(async () => {
        const now = clock.now();
        let rows;
        const cols = QUEUE_COLS;
        if (Array.isArray(eventIds)) {
            const get = db.prepare(`SELECT ${cols} FROM events WHERE id = ?`);
            rows = (await Promise.all(eventIds.map(async id => await get.get(id)))).filter(Boolean);
        } else {
            rows = await db.prepare(`SELECT ${cols} FROM events WHERE seq >= ? AND event_type ILIKE ? ESCAPE '\\' ORDER BY seq LIMIT ?`)
                .all(fromSeq, topics.toLike(sub.topic_pattern), max * 2);
        }
        // Replay never widens a subscription's scope (app scope, sandbox separation).
        rows = rows.filter(r => apps.deliverable(sub, r)).slice(0, max);
        return await queueRows(sub, rows, now, false);
    });

    /**
     * apps.deliverable(sub, row) as SQL over an events or events_archive row (both carry event_type, project_id, env and
     * visibility): the topic as the exact regular expression topics.compile makes, then the tenancy rules. Applied in the
     * statement, a LIMIT counts the subscription's own events, never rows of another scope.
     */
    function scopeSql(sub) {
        const topic = 'event_type ~ ?';
        const re = topics.compile(sub.topic_pattern).source;
        if (sub.project_id) {
            return { sql: `${topic} AND ((project_id = ? AND COALESCE(env, 'production') = ?)
                OR (project_id IS NULL AND visibility = 'public' AND COALESCE(env, 'production') = 'production'))`, params: [re, sub.project_id, sub.env || 'production'] };
        }
        return { sql: `${topic} AND COALESCE(env, 'production') = 'production'${sub.topic_pattern.startsWith('app.') ? '' : ' AND project_id IS NULL'}`, params: [re] };
    }

    /**
     * Per closed interval of `sub`'s gap with positions up to `upto` left: those positions (after_seq, min(until_seq,
     * upto)], how many are still hot, how many the replay tier of this epoch holds and how many of those match the
     * subscription (scopeSql). The rest of the positions are gone from both tiers (whether they matched is no longer known).
     */
    async function gapLoss(sub, scope, upto) {
        const range = (t) => `${t}.seq > g.after_seq AND ${t}.seq <= LEAST(g.until_seq, ?)`;
        const epochNow = "(SELECT value FROM store_epoch WHERE name = 'events')";
        const rows = await db.prepare(`SELECT g.after_seq, LEAST(g.until_seq, ?) AS upto,
                (SELECT COUNT(*) FROM events e WHERE ${range('e')}) AS hot,
                (SELECT COUNT(*) FROM events_archive a WHERE ${range('a')} AND a.epoch = ${epochNow}) AS cold,
                (SELECT COUNT(*) FROM events_archive a WHERE ${range('a')} AND a.epoch = ${epochNow} AND ${scope.sql}) AS matched
            FROM subscription_gaps g WHERE g.subscription_id = ? AND g.until_seq IS NOT NULL AND g.after_seq < LEAST(g.until_seq, ?)`)
            .all(upto, upto, upto, upto, ...scope.params, sub.id, upto);
        return rows.map(r => {
            const span = Number(r.upto) - Number(r.after_seq);
            return { after: r.after_seq, upto: r.upto, expired: Number(r.matched), pruned: Math.max(0, span - Number(r.hot) - Number(r.cold)) };
        });
    }

    /**
     * The gap of a resumed subscription (in its transaction, the row locked): its closed intervals (subscription_gaps). A
     * missed event is one there that matches the subscription and has no delivery row for it.
     *   - hot ones are counted exactly ('keep'), queued ('deliver': at most `max` a call, an existing row is never reset, so
     *     nothing already sent goes out twice) or dropped ('discard');
     *   - a deliver then moves the intervals past the last position it queued (all of them when nothing is left): what is
     *     behind is queued or lost, and the loss found there is kept in the rows. So an event it sent that retention moves
     *     later is never counted lost, and a loss stays counted after the replay tier drops it;
     *   - `expired` counts the matching ones retention moved to the replay tier and `pruned` the positions of a pause gone
     *     from both tiers (whether they matched is no longer known): neither can be delivered, so the gap stays open
     *     (complete: false) until the owner discards it, and is never reported complete.
     * Returns { action: kept|queued|discarded, events, complete, expired, pruned }, or null when no gap is known.
     */
    async function resolveGap(sub, action, max) {
        const known = await db.prepare('SELECT 1 AS one FROM subscription_gaps WHERE subscription_id = ? LIMIT 1').get(sub.id);
        if (!known) return null;
        const scope = scopeSql(sub);
        const ALL = Number.MAX_SAFE_INTEGER;
        const missedWhere = `EXISTS (SELECT 1 FROM subscription_gaps g WHERE g.subscription_id = ? AND e.seq > g.after_seq AND e.seq <= g.until_seq)
            AND ${scope.sql} AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id = e.id AND d.subscription_id = ?)`;
        const missedParams = [sub.id, ...scope.params, sub.id];
        let events;
        let more = false;
        if (action === 'deliver') {
            // FOR KEY SHARE: a prune moving one of these rows away finishes first (the row then drops out), so a delivery
            // is never written for an event that is gone. The subscription's own rows in seq order; one extra to know
            // whether more remain. apps.deliverable is checked again: a replay never widens the scope.
            const page = await db.prepare(`SELECT ${QUEUE_COLS} FROM events e WHERE ${missedWhere} ORDER BY e.seq LIMIT ? FOR KEY SHARE OF e`)
                .all(...missedParams, max + 1);
            more = page.length > max;
            const rows = page.slice(0, max);
            events = await queueRows(sub, rows.filter(r => apps.deliverable(sub, r)), clock.now(), true);
            const through = more ? Number(rows[rows.length - 1].seq) : ALL;
            for (const g of await gapLoss(sub, scope, through)) {
                await db.prepare('UPDATE subscription_gaps SET after_seq = ?, expired = expired + ?, pruned = pruned + ? WHERE subscription_id = ? AND after_seq = ?')
                    .run(g.upto, g.expired, g.pruned, sub.id, g.after);
            }
        } else {
            events = Number((await db.prepare(`SELECT COUNT(*) AS n FROM events e WHERE ${missedWhere}`).get(...missedParams)).n);
        }
        const kept = await db.prepare('SELECT COALESCE(SUM(expired), 0) AS expired, COALESCE(SUM(pruned), 0) AS pruned FROM subscription_gaps WHERE subscription_id = ?').get(sub.id);
        let expired = Number(kept.expired);
        let pruned = Number(kept.pruned);
        for (const g of await gapLoss(sub, scope, ALL)) {
            expired += g.expired;
            pruned += g.pruned;
        }
        const lost = expired + pruned > 0;
        let complete;
        if (action === 'keep') complete = !lost;
        else if (action === 'discard') complete = true;
        else complete = !more && !lost;
        if (action === 'discard' || (action === 'deliver' && complete)) {
            await db.prepare('DELETE FROM subscription_gaps WHERE subscription_id = ?').run(sub.id);
        }
        return { action: { keep: 'kept', deliver: 'queued', discard: 'discarded' }[action], events, complete, expired, pruned };
    }

    async function queueRows(sub, rows, now, keepExisting) {
        // ordering_key is written on an insert only: a row that already exists keeps the key its first fan-out gave it.
        const up = db.prepare(`INSERT INTO deliveries (event_id, subscription_id, seq, priority, attempt, status, next_attempt_at, ordering_key, carrier, created_at, updated_at)
            VALUES (?, ?, ?, ?, 0, 'pending', ?, ?, ?, ?, ?)
            ON CONFLICT(event_id, subscription_id) ${keepExisting ? 'DO NOTHING' : `DO UPDATE SET status = 'pending', attempt = 0, next_attempt_at = excluded.next_attempt_at,
                last_error = NULL, last_status = NULL, delivered_at = NULL, carrier = excluded.carrier, updated_at = excluded.updated_at`}`);
        let written = 0;
        for (const r of rows) {
            const envelope = { event_type: r.event_type, subject: { type: r.subject_type, id: r.subject_id }, actor: JSON.parse(r.actor), payload: JSON.parse(r.payload) };
            const resolved = policies ? await policies.resolve(r.event_type) : { policy: null };
            const key = resolved.policy ? orderingKey(resolved.policy, envelope) : null;
            const klass = resolved.policy ? carrierClass(resolved.policy) : null;
            // A replay is a fresh fan-out: the planner's current carrier is chosen (and a change recorded).
            const decision = (planner && klass) ? planner.place(klass, key, resolved.policy) : null;
            if (decision && decision.record) await q.insertPlacement.run(decision.record.carrier_class, decision.record.ordering_key, decision.record.carrier, JSON.stringify(decision.record.result), decision.record.decided_at);
            let carrier = decision ? decision.carrier : null;
            if (planner && key && carrier) { const pin = await q.backlogCarrier.get(sub.id, key); if (pin && pin.carrier) carrier = pin.carrier; }
            written += (await up.run(r.id, sub.id, r.seq, PRIORITY_RANK[r.priority], now, key, carrier, now, now)).changes;
        }
        // A replay counts what it was asked to queue; a gap's deliver what it newly wrote (an existing row is left alone).
        return keepExisting ? written : rows.length;
    }

    // Small or not-yet-analyzed tables can be counted cheaply and must not report a fabricated
    // zero (or stale small estimate). Below 10,000 rows by the catalog estimate, use the exact
    // four-status count, in one statement. Above that size, count the rare outstanding rows
    // through their partial index and estimate delivered from the last table statistics.
    // Cache the counts and their mode together; the old four-number answer remains unchanged.
    const COUNTS_MS = Math.max(0, Number(countsCacheMs) || 0);
    const EXACT_DELIVERY_COUNTS_BELOW = 10_000;
    let counted = null;   // { at, value } or { at, pending }
    async function countDeliveries() {
        const stat = await db.prepare("SELECT reltuples AS estimate FROM pg_class WHERE oid = 'deliveries'::regclass").get();
        const estimate = stat?.estimate == null ? NaN : Number(stat.estimate);
        const deliveredApproximate = Number.isFinite(estimate) && estimate >= EXACT_DELIVERY_COUNTS_BELOW;
        const r = deliveredApproximate
            ? await db.prepare(`SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
                                       count(*) FILTER (WHERE status = 'failed') AS failed,
                                       count(*) FILTER (WHERE status = 'dead') AS dead,
                                       GREATEST(0, ?::bigint - count(*)) AS delivered
                                  FROM deliveries WHERE status <> 'delivered'`).get(Math.round(estimate))
            : await db.prepare(`SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
                                       count(*) FILTER (WHERE status = 'failed') AS failed,
                                       count(*) FILTER (WHERE status = 'dead') AS dead,
                                       count(*) FILTER (WHERE status = 'delivered') AS delivered
                                  FROM deliveries`).get();
        return { counts: { pending: Number(r.pending), delivered: Number(r.delivered), failed: Number(r.failed), dead: Number(r.dead) }, deliveredApproximate };
    }
    const copyCountSnapshot = value => ({ counts: { ...value.counts }, deliveredApproximate: value.deliveredApproximate });
    async function deliveryCountSnapshot({ fresh = false } = {}) {
        const t = clock.now();
        if (!fresh && counted && (counted.pending || t - counted.at < COUNTS_MS)) {
            return copyCountSnapshot(counted.pending ? await counted.pending : counted.value);
        }
        const pending = countDeliveries();
        counted = { at: t, pending };
        try {
            const value = await pending;
            if (counted && counted.pending === pending) counted = { at: t, value };
            return copyCountSnapshot(value);
        } catch (err) {
            if (counted && counted.pending === pending) counted = null;
            throw err;
        }
    }
    async function deliveryCounts(options) { return (await deliveryCountSnapshot(options)).counts; }

    /**
     * Service subscriptions whose deliveries in the last 24 hours were all 4xx and which also have
     * an older 4xx delivery (so the failure has lasted at least a day). Returns
     * [{ id, owner, last_status }] for the readiness/status surface; nothing is notified.
     */
    async function failingServiceSubscriptions({ windowMs = DAY_MS, limit = 100 } = {}) {
        const cutoff = clock.now() - windowMs;
        // The newest delivery's creation time (not sequence alone) establishes a nonempty recent window.
        // Stop each per-subscription probe at its first witness; any non-4xx recent row, even one with
        // no status, disqualifies the subscription, and an older 4xx is still required.
        const rows = await db.prepare(`
            SELECT s.id, s.consumer AS owner, l.last_status
              FROM subscriptions s
              JOIN LATERAL (
                  SELECT d.last_status, d.created_at
                    FROM deliveries d
                   WHERE d.subscription_id = s.id
                   ORDER BY d.created_at DESC, d.seq DESC, d.event_id DESC
                   LIMIT 1
              ) l ON true
              LEFT JOIN LATERAL (
                  SELECT 1 AS found
                    FROM deliveries d
                   WHERE d.subscription_id = s.id AND d.created_at >= ?
                     AND COALESCE(d.last_status, 0) NOT BETWEEN 400 AND 499
                   ORDER BY d.created_at DESC
                   LIMIT 1
              ) other ON true
              JOIN LATERAL (
                  SELECT 1 AS found
                    FROM deliveries old
                   WHERE old.subscription_id = s.id AND old.created_at < ?
                     AND old.last_status BETWEEN 400 AND 499
                   ORDER BY old.created_at DESC
                   LIMIT 1
              ) prior ON true
             WHERE s.project_id IS NULL AND s.consumer NOT LIKE 'app:%'
               AND l.created_at >= ? AND l.last_status BETWEEN 400 AND 499
               AND other.found IS NULL
             ORDER BY s.id
             LIMIT ?`).all(cutoff, cutoff, cutoff, limit);
        return rows.map((row) => ({ id: String(row.id), owner: String(row.owner), last_status: row.last_status == null ? null : Number(row.last_status) }));
    }

    // ── Checkpoints ──────────────────────────────────────────

    /**
     * A checkpoint is a cursor in parts: `cursor` is the numeric position, `epoch` the retention epoch it belongs to
     * and `carrier` the carrier that position is on (ADR-042 decision 7). The wire only ever carries the opaque cursor
     * these parts make (server/api/read.js).
     */
    async function getCheckpoint(consumer, topicPattern) {
        const r = await db.prepare('SELECT cursor, epoch, carrier, updated_at FROM consumer_checkpoints WHERE consumer = ? AND topic_pattern = ?').get(consumer, topicPattern);
        return r ? { cursor: r.cursor, epoch: r.epoch, carrier: r.carrier || null, updated_at: new Date(r.updated_at).toISOString() } : null;
    }
    /** Store a position (decoded from a cursor). `epoch` defaults to the current retention epoch. */
    async function setCheckpoint(consumer, topicPattern, position, { epoch: atEpoch = null, carrier = null } = {}) {
        const at = atEpoch == null ? await epoch() : atEpoch;
        await db.prepare(`INSERT INTO consumer_checkpoints (consumer, topic_pattern, cursor, epoch, carrier, updated_at) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(consumer, topic_pattern) DO UPDATE SET cursor = excluded.cursor, epoch = excluded.epoch, carrier = excluded.carrier, updated_at = excluded.updated_at`)
            .run(consumer, topicPattern, position, at, carrier, clock.now());
        return await getCheckpoint(consumer, topicPattern);
    }

    // ── Retention ────────────────────────────────────────────

    /**
     * Move up to `limit` hot events received before `cutoff` into the replay tier, in one transaction: the rows are
     * locked FOR UPDATE SKIP LOCKED, copied into events_archive (idempotent on the event id) and deleted (their
     * deliveries go with them). A row another prune — or a redaction, or a claim cascading on it — holds is skipped,
     * never waited on: two Events processes pruning at once take disjoint rows, and a row one of them moved is gone
     * from `events` when the other's next batch looks. Returns how many hot rows it removed.
     */
    const moveBatch = async (cutoff, limit, now) => await db.tx(async () => {
        // Oldest first by received_at, the order idx_events_received keeps: ordered by seq, PostgreSQL walked the seq
        // index and tested every row's age, 6 s on 3.2 million rows when only a few dozen were due (2026-11-15).
        const rows = await db.prepare(`SELECT * FROM events WHERE received_at < ? AND env != 'sandbox' ORDER BY received_at LIMIT ?
            FOR UPDATE SKIP LOCKED`).all(cutoff, limit);
        if (!rows.length) return 0;
        const at = (await q.epoch.get()).value;
        const put = db.prepare(`INSERT INTO events_archive (${archive.COLUMNS.join(', ')}, epoch, body, archived_at)
            VALUES (${archive.COLUMNS.map(() => '?').join(', ')}, ?, ?, ?) ON CONFLICT (id) DO NOTHING`);
        for (const r of rows) await put.run(...archive.COLUMNS.map(c => r[c]), at, archive.pack(r), now);
        return (await db.prepare('DELETE FROM events WHERE id = ANY(?)').run(rows.map(r => r.id))).changes;
    });

    /**
     * Retention in tiers (ADR-042 decision 8). With replayRetentionDays > 0, events older than retentionDays move
     * from the hot store into the replay tier (moveBatch, `batchSize` at a time, at most `maxBatches` per call; the
     * next call continues), and replay rows older than replayRetentionDays are dropped. With 0 (the default here;
     * the service passes EVENTS_REPLAY_RETENTION_DAYS) there is no replay tier: old events are deleted as before and
     * the replay tier is emptied, so nothing is kept without a rule that prunes it. Rows an operator restored stay
     * until their hold_until either way. Sandbox events never enter replay: they are deleted older than
     * sandboxRetentionDays (or retentionDays, if shorter). Receipts use separate replay-aware retention windows and bounded commits.
     */
    async function prune({ retentionDays = 30, replayRetentionDays = 0, receiptRetentionDays = DEFAULT_PUBLISH_DAYS,
        consumerReceiptRetentionDays = MIN_CONSUMER_DAYS, sandboxRetentionDays = retentionDays,
        bulk = null, now = clock.now(), batchSize = 500, maxBatches = 200, signal } = {}) {
        const hotCutoff = now - retentionDays * DAY_MS;
        let events = 0;
        let archived = 0;
        let replay = 0;
        // Bulk types (config.bulkRetention): gone after their own days, from both tiers, never moved to replay. Batched
        // like the move (their deliveries go with them); a row another prune holds is skipped and taken next time.
        let bulked = 0;
        const types = bulk && Array.isArray(bulk.types) ? bulk.types.map((x) => String(x).trim()).filter(Boolean) : [];
        if (types.length && Number(bulk.days) > 0) {
            const pats = types.map((x) => x.replace(/[\\%_]/g, (c) => `\\${c}`).replace(/\*/g, '%'));
            const match = pats.map(() => 'event_type LIKE ?').join(' OR ');
            const cut = now - Number(bulk.days) * DAY_MS;
            const size = batchSize * 10;
            for (let i = 0; i < maxBatches; i++) {
                const n = (await db.prepare(`DELETE FROM events WHERE id IN (SELECT id FROM events WHERE received_at < ? AND (${match})
                    ORDER BY received_at LIMIT ${size} FOR UPDATE SKIP LOCKED)`).run(cut, ...pats)).changes;
                bulked += n;
                if (n < size) break;
            }
            bulked += (await db.prepare(`DELETE FROM events_archive WHERE received_at < ? AND (${match}) AND (hold_until IS NULL OR hold_until < ?)`)
                .run(cut, ...pats, now)).changes;
            events += bulked;
        }
        if (replayRetentionDays > 0) {
            events += (await db.prepare("DELETE FROM events WHERE env = 'sandbox' AND received_at < ?")
                .run(now - Math.min(retentionDays, sandboxRetentionDays) * DAY_MS)).changes;
            for (let i = 0; i < maxBatches; i++) {
                const n = await moveBatch(hotCutoff, batchSize, now);
                archived += n;
                if (n < batchSize) break;   // done, or the rest is locked by a concurrent prune that is moving it
            }
            events += archived;
            replay = (await db.prepare('DELETE FROM events_archive WHERE received_at < ? AND (hold_until IS NULL OR hold_until < ?)')
                .run(now - replayRetentionDays * DAY_MS, now)).changes;
        } else {
            events += (await db.prepare('DELETE FROM events WHERE received_at < ?').run(hotCutoff)).changes;
            if (sandboxRetentionDays < retentionDays) {
                events += (await db.prepare("DELETE FROM events WHERE env = 'sandbox' AND received_at < ?").run(now - sandboxRetentionDays * DAY_MS)).changes;
            }
            replay = (await db.prepare('DELETE FROM events_archive WHERE hold_until IS NULL OR hold_until < ?').run(now)).changes;
        }
        const receipts = await pruneReceipts(db, {
            now, signal, retentionDays, replayRetentionDays, receiptRetentionDays, consumerReceiptRetentionDays,
        });
        // Placement history past the retention goes too, except each (carrier class, key)'s latest decision: it is still
        // the one in force and explains deliveries made under it.
        const placements = (await db.prepare(`DELETE FROM delivery_placements p WHERE p.decided_at < ? AND EXISTS (
            SELECT 1 FROM delivery_placements q WHERE q.carrier_class = p.carrier_class
              AND q.ordering_key IS NOT DISTINCT FROM p.ordering_key AND q.decided_at > p.decided_at)`)
            .run(now - retentionDays * DAY_MS)).changes;
        return { events, archived, replay, receipts, placements, bulk: bulked };
    }

    async function ping() {
        return (await db.prepare('SELECT 1 AS ok').get()).ok === 1;
    }

    return {
        db, insertBatch, redact, getEvent, resolvePolicy, revokedAt, spendTicket, lastSeq, oldestSeq, epoch, bumpEpoch, firstSeqSince, scan,
        createSubscription, getSubscription, listSubscriptions, listProjectSubscriptions, countSubscriptions, countProjectSubscriptions, setSubscriptionEnabled, rotateSubscriptionSecret,
        claimDeliveries, claimDelivery, recordAttempt, getDelivery, listDeliveries, requeue, resumeSubscription, deliveryCounts, deliveryCountSnapshot, failingServiceSubscriptions,
        getCheckpoint, setCheckpoint, prune, ping, usage, flushUsage,
    };
}

module.exports = { openDb, MIGRATIONS, createStore, rowToEnvelope, subscriptionView, StoreError, PRIORITY_RANK, RANK_PRIORITY };
