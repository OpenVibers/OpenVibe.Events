'use strict';
/**
 * OpenVibe.Events entry point.
 *
 *   node server/index.js            (systemd: openvibe-events.service)
 *
 * start() is also what the tests use: it takes a config (server/config.js load()) plus injectable
 * clock/fetch/log, and returns handles to every part so they can be driven directly.
 */
const { load } = require('./config');
const { openDb, createStore } = require('./store');
const { createPolicyLibrary } = require('./fabric/policy');
const { createCarriers } = require('./fabric/carriers');
const { createPlanner } = require('./fabric/planner');
const { createNetworkKeys } = require('openvibe-sdk/auth');
const { createAuth } = require('./auth');
const { createWorker } = require('./worker');
const { createRealtime } = require('./realtime');
const { createApp } = require('./app');
const accountDataLib = require('./account-data');
const { createNetworkSender, startSubscriptions } = require('openvibe-sdk/account-data');
const { createMetrics } = require('./metrics');
const { createGuardedPost } = require('./egress');
const { createBillingReadings } = require('./billing');
const { createIndexNow } = require('openvibe-shared/indexnow');
const { createAnalyticsCollect } = require('./analytics-collect');
const indexnowNotify = require('./indexnow-notify');
const { gracefulStop, telemetry } = require('openvibe-sdk/service');
const { createPgTelemetrySink, startTelemetryRetention } = require('openvibe-sdk/telemetry');

async function start({
    config, db: givenDb = null, clock = { now: () => Date.now() }, fetchImpl = globalThis.fetch, deliveryFetch = fetchImpl,
    appPost = undefined, dnsLookup = undefined, billingFetch = fetchImpl, log = console, listen = true,
} = {}) {
    config = config || load();
    // PostgreSQL (ADR-035): opened and migrated here unless the caller (a test) hands in a migrated handle.
    const db = givenDb || await openDb(config, { log });
    // Delivery policies (ADR-042 decisions 1 and 4): the store reads the resolved ordering key on fan-out, the admin
    // API writes rows and drops the compiled cache. One library per process, shared by both.
    const policies = createPolicyLibrary(db, { clock, log });
    // Valkey (before the carriers: valkey-v1 needs it). Without VALKEY_URL it is null and no valkey carrier registers.
    const valkey = config.valkey.url ? require('openvibe-sdk/valkey').createValkey({ url: config.valkey.url, prefix: config.valkey.prefix, log }) : null;
    // The carrier registry (ADR-042 decision 5) and the planner that chooses among them; the store writes the chosen
    // carrier on every delivery at fan-out and records a (class, key) decision in delivery_placements when it changes.
    const carriers = createCarriers({ config, clock, log, valkey });
    const planner = createPlanner({ registry: carriers, db, clock, log });
    const store = createStore(db, { clock, maxHops: config.maxHops, usage: config.usage, policies, planner, countsCacheMs: config.countsCacheMs });
    const keys = createNetworkKeys({ network: config.networkInternalUrl, publicKey: config.networkPublicKey, fetch: fetchImpl, log });
    const auth = createAuth({ config, keys, store });
    const metrics = createMetrics({ store });
    // appPost / dnsLookup: developer-app delivery and the subscribe-time DNS check (server/egress.js);
    // injectable for tests only.
    const worker = createWorker({ store, config, clock, fetchImpl: deliveryFetch, appPost: appPost || createGuardedPost({ lookup: dnsLookup }), log, observe: metrics.observe });
    const realtime = createRealtime({ store, auth, config, clock, log });
    metrics.bind({ realtime });

    // IndexNow (openvibe-shared/indexnow): created once at boot from INDEXNOW_KEY. Unset → off, the key
    // file is not mounted and nothing is sent. When set, GET /<key>.txt is the key file engines fetch
    // before they accept a ping; the module owns the batching and the POST. A malformed key (createIndexNow
    // refuses anything but 8–128 alphanumerics) disables IndexNow instead of crashing the service at boot.
    let indexnow;
    try {
        indexnow = createIndexNow({ host: config.siteUrl, key: config.indexnow.key, fetch: fetchImpl, log });
    } catch (err) {
        log.warn(`[IndexNow] disabled: ${err.message}`);
        indexnow = createIndexNow({ host: config.siteUrl, key: '', log });
    }

    // The account export/deletion part (ADR-033, ./account-data.js): the handle over this database and the sender
    // that pushes the part and the confirmation to Network's internal routes.
    const accountData = accountDataLib.create({ db, log });
    const accountSend = config.oauth && config.oauth.clientSecret
        ? createNetworkSender({ networkInternalUrl: config.networkInternalUrl, clientId: config.oauth.clientId, clientSecret: config.oauth.clientSecret, fetch: fetchImpl })
        : null;
    // Analytics P1 collect (plan-analytics-1219): created once at boot from ANALYTICS_INGEST_URL +
    // ANALYTICS_VISITOR_KEY + Events' own OAuth client. Unset → inert; misconfigured → warned and inert,
    // never a boot failure (server/analytics-collect.js owns the rules).
    const analyticsCollect = createAnalyticsCollect({ config, fetchImpl, log });
    const app = createApp({ config, store, auth, keys, worker, realtime, metrics, dnsLookup, clock, log, valkey, policies, planner, carriers, indexnow, accountData, accountSend, analyticsCollect });
    app.locals.indexnow = indexnow;
    // The pages crawlers see change only with a release, so this boot is the moment to announce them.
    // A no-op without INDEXNOW_KEY.
    indexnowNotify.use(indexnow, config.siteUrl);
    indexnowNotify.pingRelease();

    // The key loads in the background (retrying while Network boots); /api/ready says when it has.
    const keyLoaded = keys.start().catch(() => null);
    if (config.worker.enabled) worker.start();
    realtime.start();
    // The push carriers consume their streams and re-emit remote TOPIC events to this process's SSE clients
    // (ADR-042 decision 5). A failure to start a carrier is not fatal: the poll (pg-v1) still carries delivery.
    try {
        await carriers.start({
            consumeQueue: config.worker.enabled,
            claim: (eventId, subscriptionId) => store.claimDelivery(eventId, subscriptionId, worker.lease()),
            deliver: (delivery) => worker.deliver(delivery),
            onRemote: (rows) => realtime.publish(rows),
            getEvent: (id) => store.getEvent(id),   // nats-v1 re-emits only rows committed in PostgreSQL
        });
    } catch (err) {
        log.warn(`[events] carriers did not start: ${err.message}`);
    }

    // Events' own subscription to the two account topics (ADR-033): the deliveries come back to
    // POST /internal/events. Off without EVENTS_EVENTS_SECRET or the OAuth client secret.
    const accountSubscription = (config.accountData.secret.length >= 32 && config.oauth && config.oauth.clientSecret)
        ? startSubscriptions({
            eventsUrl: config.accountData.url, endpoint: `http://127.0.0.1:${config.port}/internal/events`,
            secret: config.accountData.secret, networkInternalUrl: config.networkInternalUrl,
            clientId: config.oauth.clientId, clientSecret: config.oauth.clientSecret, fetch: fetchImpl, log,
        })
        : null;

    // A slow preceding tick cannot spawn a second receipt sweep in this process.
    // On stop abort the batch pause/next step, not an already executing statement.
    const pruneAbort = new AbortController();
    let activePrune = null;
    const runPrune = async () => {
        try {
            // Tiers (ADR-042 decision 8): hot events past EVENTS_RETENTION_DAYS move to the replay tier, which keeps them
            // for EVENTS_REPLAY_RETENTION_DAYS (0: no replay tier, deleted as before).
            const r = await store.prune({
                retentionDays: config.retentionDays, replayRetentionDays: config.replayRetentionDays,
                receiptRetentionDays: config.receiptRetentionDays, consumerReceiptRetentionDays: config.consumerReceiptRetentionDays,
                sandboxRetentionDays: config.apps.sandboxRetentionDays, signal: pruneAbort.signal,
                bulk: config.bulkRetention,
            });
            if (r.events || r.replay || r.receipts) log.log(`[retention] pruned ${r.events} hot events (${r.archived} moved to replay, ${r.bulk || 0} bulk events gone after ${config.bulkRetention.days} days), ${r.replay} replay events, ${r.receipts} receipts`);
        } catch (err) {
            log.error(`[retention] prune failed: ${err.message}`);
        }
    };
    const prune = () => {
        if (pruneAbort.signal.aborted) return Promise.resolve();
        if (!activePrune) activePrune = runPrune().finally(() => { activePrune = null; });
        return activePrune;
    };
    const pruneTimer = setInterval(prune, config.pruneIntervalMs);
    pruneTimer.unref?.();

    // Project usage rollups (server/usage.js): each closed hour is stored as events.usage.recorded and
    // fanned out like a published event.
    const flushUsage = async (opts) => {
        try {
            const r = await store.flushUsage(opts);
            if (r.stored.length) {
                realtime.publish(r.stored);
                worker.kick();
            }
            if (r.invalid) log.error(`[usage] ${r.invalid} rollup(s) do not match events.usage.recorded@1 and stay unsent`);
            return r;
        } catch (err) {
            log.error(`[usage] flush failed: ${err.message}`);
            return { stored: [], invalid: 0 };
        }
    };
    const usageTimer = config.usage && config.usage.enabled ? setInterval(flushUsage, config.usage.flushIntervalMs) : null;
    usageTimer?.unref?.();

    // Billing readings (server/billing.js, plan T5 step 14): one loop per process, off unless EVENTS_BILLING_INTERVAL_MS
    // is set; it aggregates closed hours into billing_readings and posts them to Billing (OV_BILLING_INTERNAL_URL).
    const billing = createBillingReadings({ db, config: config.billing, networkUrl: config.networkInternalUrl, clock, fetchImpl: billingFetch, log });
    billing.start();

    let server = null;
    if (listen) {
        server = await new Promise((resolve, reject) => {
            // Socket activation (2026-10-31): systemd's .socket unit holds the listener across restarts, so a deploy
            // queues requests in the kernel instead of answering 502. Without the socket unit, the usual listen.
            const socketActivated = process.env.LISTEN_FDS === '1' && Number(process.env.LISTEN_PID) === process.pid;
            const s = app.listen(...(socketActivated ? [{ fd: 3 }] : [config.port, config.host]), () => resolve(s));
            s.on('error', reject);
        });
        // SSE connections stay open; Node's default keep-alive/header timers only affect idle sockets.
        server.keepAliveTimeout = 65000;
        server.headersTimeout = 66000;
        log.log(`[events] listening on http://${config.host}:${server.address().port}`);
    }
    // The first prune runs once the server answers, never before: it can take seconds on a big table, and a deploy's
    // new release has 30 s to report ready (2026-11-15: a 14 s sandbox delete before listen rolled a release back).
    const firstPrune = config.worker.enabled ? prune() : Promise.resolve();

    async function close() {
        if (accountSubscription) accountSubscription.stop();
        clearInterval(pruneTimer);
        pruneAbort.abort();
        await activePrune;
        await firstPrune;
        if (usageTimer) clearInterval(usageTimer);
        await billing.stop();
        policies.stop();
        await carriers.stop().catch(() => {});
        await realtime.stop();
        await analyticsCollect.stop();
        keys.stop();
        await worker.stop();
        if (server) {
            server.closeAllConnections?.();
            await new Promise(resolve => server.close(() => resolve()));
        }
        if (valkey) await valkey.close();
        if (!givenDb) await db.close();
    }

    return { config, db, store, keys, keyLoaded, auth, worker, realtime, metrics, app, server, policies, carriers, planner, valkey, analyticsCollect, close, prune, firstPrune, flushUsage, billing };
}

if (require.main === module) {
    require('dotenv').config();
    start().then((handles) => {
        // SIGTERM/SIGINT (openvibe-sdk/service, docs/service.md's handles family): requests in flight get 8 s,
        // then handles.close() (the timers stopped, the carriers/realtime/worker stopped, the server closed, the
        // database closed; a rejection exits 1); past 10 s the process exits 1.
        // Request telemetry (openvibe-sdk/service, plan T1): one aggregated sample per route template, method and status
        // class each minute, stored in this service's telemetry_samples table; rows older than 14 days go daily.
        telemetry.init({ service: 'events', sink: createPgTelemetrySink({ db: handles.db, log: console }), skipPrefixes: ['/shared'], intervalMs: 60_000 });
        const telemetryRetention = startTelemetryRetention({ db: handles.db, log: console, olderThanDays: 14 });
        gracefulStop({ name: 'events', server: handles.server, handles, drainMs: 8000, deadlineMs: 10000, stop: [async () => { if (telemetryRetention) await telemetryRetention.stop(); await telemetry.stop(); }] });
    }).catch((err) => {
        console.error(`[events] failed to start: ${err.stack || err}`);
        process.exit(1);
    });
}

module.exports = { start };
