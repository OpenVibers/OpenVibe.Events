'use strict';
/**
 * OpenVibe.Events configuration. Everything comes from the environment (.env in development,
 * /etc/openvibe/events.env in production); see .env.example for the documented list.
 *
 * load(env) is pure so tests can build a config without touching process.env.
 */

const contracts = require('openvibe-contracts');
const { DEFAULT_PUBLISH_DAYS, MIN_CONSUMER_DAYS, receiptDays } = require('./receipt-retention');

const int = (v, d) => {
    const n = parseInt(v, 10);
    return Number.isFinite(n) ? n : d;
};
const list = (v, d) => (v == null || v === '' ? d : String(v).split(',').map(s => s.trim()).filter(Boolean));

/**
 * Which sources may publish which event types. The first segment of every prefix must equal the
 * source's namespace, so a service can only ever publish into its own (svc:live -> live.*). A
 * namespace is the source id without its hyphens: an event type has none (contracts), so
 * svc:media-hub publishes mediahub.*.
 */
const namespaceOf = (source) => String(source).replace(/-/g, '');
/** Event types each producer's openvibe-contracts manifest declares outside its own namespace (media -> views.milestone). */
function declaredForeignTypes() {
    const out = new Map();
    let manifests = [];
    try { manifests = contracts.services.manifests || []; } catch { /* no manifest */ }
    for (const m of manifests) {
        const id = m && (m.id || m.service);
        if (!id) continue;
        const own = namespaceOf(id);
        const set = new Set();
        for (const t of m.eventsProduced || []) {
            const type = String(t);
            if (!/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$/.test(type)) continue;
            if (type.split('.')[0] === own) continue;
            set.add(type);
        }
        if (set.size) out.set(id, set);
    }
    return out;
}
const DECLARED_FOREIGN_TYPES = declaredForeignTypes();
/**
 * Every namespace the pinned Contracts registers, with who holds it: each service manifest's own namespace
 * (events, git, studio, ... whether or not it is a default source here) and the namespace of each foreign
 * type a manifest declares (views, held by media's exact views.milestone grant). A shared prefix may claim
 * none of them. The network's own families (DEFAULT_SHARED_PREFIXES: share.* that Network publishes, the
 * agent.* and agents.* agent namespaces) appear only as declared foreign types and stay legitimate aliases.
 */
function registeredNamespaces(aliases) {
    const out = new Map();
    let manifests = [];
    try { manifests = contracts.services.manifests || []; } catch { /* no manifest */ }
    for (const m of manifests) {
        const id = m && (m.id || m.service);
        if (id) out.set(namespaceOf(id), `source "${id}"`);
    }
    for (const [id, types] of DECLARED_FOREIGN_TYPES) {
        for (const t of types) {
            const ns = t.split('.')[0];
            if (!out.has(ns) && !aliases.includes(`${ns}.`)) out.set(ns, `the exact ${t} grant of source "${id}"`);
        }
    }
    return out;
}
const declaredFor = (source) => DECLARED_FOREIGN_TYPES.get(source) || new Set();
// The producer's own namespace is a prefix; a declared foreign type is allowed as that EXACT type
// only (sourceExactTypes at publish), never as a prefix into its owner's namespace.
const prefixesFor = (source) => [`${namespaceOf(source)}.`];
const exactTypesFor = (source) => [...declaredFor(source)];
// ai.activity is the shared first-party rollup feed (plan-ai-activity-1217): the site each
// producer may claim is bound to its authenticated source at publish (server/api/publish.js).
const ACTIVITY_SITES = { ai: 'ai', blog: 'blog', bot: 'bot', codes: 'codes', live: 'live', media: 'media', 'media-hub': 'media' };
const DEFAULT_SOURCES = ['live', 'media', 'network', 'community', 'chat', 'openre', 'billing', 'tips',
    'vip', 'ai', 'games', 'tools', 'codes', 'host', 'sources', 'search',
    // Publication products (Waves 16-19): each publishes <product>.<type>.<action> via openvibe-publishing.
    'wiki', 'blog', 'news', 'reviews', 'deals', 'coupons', 'trade',
    // Robot control (OpenVibe.Bot): bot.robot.*, bot.estop.*, bot.command.*
    'bot',
    // Watch (OpenVibe.Watch): watch.observation.recorded, watch.watch.triggered, watch.check.failed
    'watch',
    // GitHub webhooks in (AL5): the ingress stores github.check.completed|github.pr.updated|github.pr.commented.
    'github',
    // Run (OpenVibe.Run, plan T14): run.job.queued|started|succeeded|failed|cancelled|expired
    'run',
    // Space (OpenVibe.Space, plan T10 step 3): space.thread.created, space.post.created, space.moderation.action
    'space',
    // Inventory (OpenVibe.Inventory, ADR-054): inventory.item.granted|equipped|consumed|revoked, inventory.definition.published
    'inventory',
    // Services (OpenVibe.Services, the developer console): its services.* events
    'services',
    // OpenVibe Connect (CON-15, contracts 0.282.0): connect.hook.received, a pointer to a webhook it keeps for a
    // person's share, which Connect's own subscription delivers to their computer once it is back.
    'connect',
    // Record products that put their pages in OpenVibe.Search (openvibe-publishing/search-feed):
    // work.index_document.*, rent.index_document.*, help.index_document.*, quest.index_document.*
    'work', 'rent', 'help', 'quest',
    // MediaHub (OpenVibe.Video, Pics and Download), in its hyphen-free namespace: mediahub.*
    'media-hub',
    // Mail (OpenVibe.Mail): mail.agent_inbox.received
    'mail',
    // Today (OpenVibe.Today, plan 2026-10-28 §5.3): today.event.scheduled|updated|cancelled
    'today',
    // Bench (OpenVibe.Bench): bench.round.finished, bench.judgement.recorded, bench.rating.changed (contracts
    // events/payloads). It was missing here and in Network's grants, so its outbox retried every event (2026-11-02).
    'bench',
    // Shoes (open.shoes): shoes.index_document.* (contracts 0.273.0), its model pages in OpenVibe.Search.
    'shoes',
    // Tours (openvibe.tours): tours.index_document.* (contracts 0.274.0), its places, cities and walks in Search.
    'tours',
    // Report (openvibe.report): report.index_document.* (contracts 0.275.0), its Rundown topic pages in Search.
    'report',
    // Design (openvibe.design): design.index_document.* (contracts 0.275.0), its icon and theme pages in Search.
    'design',
    // Vision (openvibe.vision, VIS-5): vision.result.ready, vision.alert. Its manifest declared them, but it was missing
    // here, so its events were refused as events.unknown_source (found 11-02 when the contracts pin moved to 0.280.0).
    'vision',
    // Agent (OpenVibe.Actor): agent.step.started|updated|ended. The Actor manifest declares them (contracts 0.298.0),
    // so the source has to be known here or its events are refused as events.unknown_source (found 2026-11-08 when
    // the contracts pin moved to v0.338.0). They live in the network's shared agent.* namespace, not in actor.*.
    'actor',
    // Meme (OpenVibe.Meme): meme.caption.created. Its manifest declared it in contracts 0.406.0, so the source has to
    // be known here or the caption event is refused as events.unknown_source (found 2026-11-11 when the contracts pin
    // moved to v0.406.0).
    'meme'];

/**
 * Namespaces that belong to the network rather than to one service. `provider.*` carries storage
 * provider health/capacity telemetry, which whichever first-party service observes a provider
 * publishes (Media, Sources, Host, ...), so any service token may publish into it. `share.*` is
 * the sharing family Network publishes (share.granted, share.revoked, share.transfer.*), named by
 * its family rather than by the network namespace in Contracts' network manifest. `agent.*` is the
 * network's agent namespace (design 2026-11-07): every mode of the one agent publishes the steps it
 * takes into it (agent.step.started|updated|ended), and OpenVibe.Actor keeps the one timeline behind
 * the Dock. Sources still own their own namespace first; a shared prefix never replaces `<source>.`.
 * Developer apps can never publish a shared prefix. EVENTS_SHARED_PREFIXES (comma-separated)
 * replaces the default.
 */
const DEFAULT_SHARED_PREFIXES = ['provider.', 'share.', 'agent.', 'agents.'];
const REGISTERED_NAMESPACES = registeredNamespaces(DEFAULT_SHARED_PREFIXES);


function sourcePrefixes(env) {
    let map = Object.fromEntries(DEFAULT_SOURCES.map(s => [s, prefixesFor(s)]));
    if (env.EVENTS_SOURCE_PREFIXES) {
        // JSON { "<source>": ["<source>.x.", ...] } replaces the default map.
        map = JSON.parse(env.EVENTS_SOURCE_PREFIXES);
    }
    for (const [source, prefixes] of Object.entries(map)) {
        if (!/^[a-z][a-z0-9-]{1,39}$/.test(source)) throw new Error(`EVENTS_SOURCE_PREFIXES: bad source "${source}"`);
        // app.* event types and app-<ulid> sources belong to developer apps (events.app.publish) only.
        if (source === 'app' || source.startsWith('app-')) throw new Error(`EVENTS_SOURCE_PREFIXES: "${source}" is reserved for developer apps`);
        if (!Array.isArray(prefixes) || !prefixes.length) throw new Error(`EVENTS_SOURCE_PREFIXES: ${source} needs at least one prefix`);
        const own = namespaceOf(source);
        const foreign = [...declaredFor(source)];
        for (const p of prefixes) {
            // Own prefixes must be segment-bound (trailing dot): "live" would also match livehelp.*.
            const ok = typeof p === 'string' && ((p.split('.')[0] === own && p.endsWith('.')) || foreign.some((t) => p === t || p.startsWith(`${t}.`) || t.startsWith(p)));
            if (!ok) {
                throw new Error(`EVENTS_SOURCE_PREFIXES: prefix "${p}" of ${source} must be a segment-bound "${own}." prefix (or an event type its Contracts manifest declares)`);
            }
        }
        // Declared foreign types ride the exact-type grant, never the prefix map: an env entry equal
        // to, under, or above a declared type (views.milestone, views.milestone.sub, views.) must not
        // widen into a prefix grant over the owner's namespace. Foreign-related entries are dropped
        // from the prefix list (the exact grant still covers the declared type itself); a source left
        // with no prefixes publishes only its exact declared types. Narrow own-namespace policies
        // (live.stream.) are untouched.
        map[source] = prefixes.filter((p) => p.split('.')[0] === own && p.endsWith('.'));
    }
    return map;
}

function sharedPrefixes(env, map) {
    const out = list(env.EVENTS_SHARED_PREFIXES, DEFAULT_SHARED_PREFIXES);
    for (const p of out) {
        if (!/^[a-z][a-z0-9-]*\.$/.test(p)) throw new Error(`EVENTS_SHARED_PREFIXES: bad prefix "${p}"`);
        const source = p.slice(0, -1);
        if (source === 'app' || source.startsWith('app-')) throw new Error(`EVENTS_SHARED_PREFIXES: "${p}" is reserved for developer apps`);
        // Registered namespaces stay reserved even when an explicit policy omits the source: omitting
        // ai from the map must not free "ai." for anyone to claim as a shared prefix.
        if ([...DEFAULT_SOURCES, ...Object.keys(map)].some((k) => namespaceOf(k) === source)) {
            throw new Error(`EVENTS_SHARED_PREFIXES: "${p}" belongs to source "${source}", not to the network`);
        }
        // So do the namespaces the pinned Contracts registers but this list does not name (events.*,
        // git.*, views.*): a shared prefix there would let every service publish into them.
        const holder = REGISTERED_NAMESPACES.get(source);
        if (holder) throw new Error(`EVENTS_SHARED_PREFIXES: "${p}" belongs to ${holder}, not to the network`);
    }
    return out;
}

function load(env = process.env) {
    const nodeEnv = env.NODE_ENV || 'development';
    const isProduction = nodeEnv === 'production';
    const port = int(env.PORT, 4300);
    const maxInflight = int(env.EVENTS_MAX_INFLIGHT, 20);
    const prefixes = sourcePrefixes(env);
    // openvibe.events is the API origin and the product origin (plan T7; the old events.openvibe.network address was
    // retired on 2026-10-10). Everything Events names about itself uses this.
    const baseUrl = (env.BASE_URL || (isProduction ? 'https://openvibe.events' : `http://localhost:${port}`)).replace(/\/$/, '');
    return {
        port,
        host: env.HOST || '127.0.0.1',
        nodeEnv,
        isProduction,
        // How long the delivery counts by status are kept (server/store.js deliveryCounts): 60 s in production, so a
        // 30 s scrape reuses the previous answer instead of re-walking 1.35M deliveries (2026-11-08).
        countsCacheMs: Math.max(0, Number(env.EVENTS_COUNTS_CACHE_MS || (isProduction ? 60000 : 0)) || 0),
        baseUrl,
        // The product origin is the API origin (plan T7): the home page and its robots.txt/sitemap.xml/
        // llms.txt are served from baseUrl. EVENTS_SITE_URL overrides it for a deployment that serves them apart.
        siteUrl: (env.EVENTS_SITE_URL || baseUrl).replace(/\/$/, ''),
        // IndexNow (openvibe-shared/indexnow): a key makes search engines recrawl the product home and
        // its crawl files when they change. 8–128 hex/alphanumeric characters; the key file is served
        // at /<key>.txt. Unset: IndexNow is off — no key file, nothing sent.
        indexnow: { key: String(env.INDEXNOW_KEY || '').trim() },

        // Identity: OpenVibe.Network issues service tokens and user JWTs (RS256).
        networkUrl: (env.OV_NETWORK_URL || 'https://openvibe.network').replace(/\/$/, ''),
        networkInternalUrl: (env.OV_NETWORK_INTERNAL_URL || 'http://127.0.0.1:4000').replace(/\/$/, ''),
        issuer: (env.OV_NETWORK_ISSUER || env.OV_NETWORK_URL || 'https://openvibe.network').replace(/\/$/, ''),
        // PEM of the Network public key; normally fetched from the JWKS endpoint instead.
        networkPublicKey: env.OV_NETWORK_PUBLIC_KEY ? env.OV_NETWORK_PUBLIC_KEY.replace(/\\n/g, '\n') : null,
        audience: 'openvibe.events',
        // A user JWT is accepted when its aud contains one of these (Network does not mint
        // openvibe.events user tokens yet; the network-wide audience is the stable one).
        userAudiences: list(env.EVENTS_USER_AUDIENCES, ['openvibe.events', 'openvibe.network']),

        // PostgreSQL (ADR-035): DATABASE_URL serves (PgBouncer), DATABASE_DIRECT_URL migrates (owner role).
        db: { url: env.DATABASE_URL || '', directUrl: env.DATABASE_DIRECT_URL || '' },
        // Carriers (ADR-042 decisions 1-2, 5; server/fabric/carriers): the adapters to instantiate and the ones the
        // operator switch removes. pg-v1 is always present; valkey-v1 needs VALKEY_URL, nats-v1 NATS_URL, nats-js-v1
        // NATS_URL with JetStream on and cloud-v1 CLOUD_QUEUE_URL, each silently absent without it. A disabled adapter
        // is ineligible at once (reason `disabled by configuration`): the ADR's rollback.
        carriers: {
            enabled: list(env.EVENTS_CARRIERS, ['pg-v1', 'valkey-v1', 'nats-v1', 'nats-js-v1', 'cloud-v1']),
            disabled: list(env.EVENTS_CARRIERS_DISABLED, []),
        },
        // Valkey (ADR-035): per-actor limit counters shared across processes; without it they count in this process.
        valkey: { url: env.VALKEY_URL || '', prefix: env.VALKEY_PREFIX || 'ov:events:' },
        // NATS (ADR-042 decisions 5-6, optional): the nats-v1 TOPIC carrier (cross-process SSE fan-out) and, unless
        // NATS_JETSTREAM=off, the nats-js-v1 STREAM carrier on the JetStream stream NATS_STREAM. Loopback or the private
        // network only; nats:// with an optional user:pass or token. Never the record.
        nats: {
            url: env.NATS_URL || '',
            subjectPrefix: env.NATS_SUBJECT_PREFIX || 'ov.events.',
            jetstream: env.NATS_JETSTREAM !== 'off',
            stream: env.NATS_STREAM || 'OV_EVENTS_STREAM',
        },
        // Cloud queue (ADR-042 decision 5, optional): the cloud-v1 QUEUE carrier over an SQS-compatible endpoint
        // (<CLOUD_QUEUE_URL>, signed with SigV4: CLOUD_QUEUE_REGION, CLOUD_QUEUE_ACCESS_KEY, CLOUD_QUEUE_SECRET_KEY).
        // CLOUD_QUEUE_PREFIX is an optional path prefix under the URL. Off unless CLOUD_QUEUE_URL is set.
        cloud: {
            url: env.CLOUD_QUEUE_URL || '',
            region: env.CLOUD_QUEUE_REGION || 'us-east-1',
            prefix: env.CLOUD_QUEUE_PREFIX || '',
            accessKey: env.CLOUD_QUEUE_ACCESS_KEY || '',
            secretKey: env.CLOUD_QUEUE_SECRET_KEY || '',
        },
        retentionDays: int(env.EVENTS_RETENTION_DAYS, 30),
        // retention.replay (ADR-042 decision 8): days an event stays readable in events_archive after it leaves the
        // hot store, counted from receipt like retentionDays. 0: no replay tier (pruned events are deleted, as before).
        replayRetentionDays: Math.max(0, int(env.EVENTS_REPLAY_RETENTION_DAYS, 365)),
        // Keep the established publish setting. Consumer receipts have their own, longer replay-aware floor.
        receiptRetentionDays: int(env.EVENTS_RECEIPT_RETENTION_DAYS, DEFAULT_PUBLISH_DAYS),
        consumerReceiptRetentionDays: receiptDays({
            retentionDays: int(env.EVENTS_RETENTION_DAYS, 30),
            replayRetentionDays: Math.max(0, int(env.EVENTS_REPLAY_RETENTION_DAYS, 365)),
            receiptRetentionDays: int(env.EVENTS_RECEIPT_RETENTION_DAYS, DEFAULT_PUBLISH_DAYS),
            consumerReceiptRetentionDays: int(env.EVENTS_CONSUMER_RECEIPT_RETENTION_DAYS, MIN_CONSUMER_DAYS),
        }).consumer,
        // Bulk events (2026-11-17): projections a service rebuilds from its own data (search index documents, feed items,
        // market observations) live EVENTS_BULK_RETENTION_DAYS and are never moved to the replay tier. At about 170,000
        // a day they were three quarters of the store, and a year of replay at that rate would be about 80 GB on a 96 GB
        // host. EVENTS_BULK_TYPES is a comma list of event types, `*` matching any run of characters.
        bulkRetention: {
            days: Math.max(1, int(env.EVENTS_BULK_RETENTION_DAYS, 7)),
            types: list(env.EVENTS_BULK_TYPES, ['*.index_document.upserted', 'search.document.indexed', 'sources.item.created', 'sources.item.updated', 'trade.observation.created']),
        },
        pruneIntervalMs: int(env.EVENTS_PRUNE_INTERVAL_MS, 60 * 60 * 1000),

        sourcePrefixes: prefixes,
        // Exact foreign grants derive from the manifests for every known source, independent of any
        // explicit prefix policy: an env map that omits a source (or narrows it to exact-only) does
        // not strip its declared types.
        sourceExactTypes: Object.fromEntries([...new Set([...DEFAULT_SOURCES, ...Object.keys(prefixes)])].map((src) => [src, exactTypesFor(src)])),
        activitySites: ACTIVITY_SITES,
        sharedPrefixes: sharedPrefixes(env, prefixes),
        maxBatch: 100,
        maxPayloadBytes: int(env.EVENTS_MAX_PAYLOAD_BYTES, 64 * 1024),
        maxHops: int(env.EVENTS_MAX_HOPS, 8),

        // Delivery worker
        worker: {
            enabled: env.EVENTS_WORKER !== 'off',
            intervalMs: int(env.EVENTS_WORKER_INTERVAL_MS, 500),
            maxInflight,
            // Developer-app deliveries share at most this many of the slots (default: half).
            maxAppInflight: Math.max(1, Math.min(maxInflight, int(env.EVENTS_APP_MAX_INFLIGHT, Math.floor(maxInflight / 2)))),
            timeoutMs: int(env.EVENTS_DELIVERY_TIMEOUT_MS, 10000),
            maxAttempts: int(env.EVENTS_MAX_ATTEMPTS, 8),
            // Wait after attempt n fails = backoffMs[n-1] (the last value repeats).
            backoffMs: list(env.EVENTS_BACKOFF_MS, ['1000', '5000', '30000', '120000', '600000', '3600000']).map(Number),
        },
        // /api/ready reports `dlq` degraded (still ready) once more dead deliveries than this wait for replay.
        dlqDegradedAt: int(env.EVENTS_DLQ_DEGRADED_AT, 100),
        // The agent task bridge (server/agents-bridge.js): how long a claim's lease runs before
        // report_progress must renew it. The 6-active-leases cap is the plan's, fixed in the bridge.
        agents: {
            leaseMs: int(env.EVENTS_AGENT_LEASE_MS, 600000),
        },
        maxSubscriptionsPerConsumer: int(env.EVENTS_MAX_SUBSCRIPTIONS, 100),
        // Hostname patterns a first-party subscription endpoint may point at (SSRF guard). App
        // subscriptions (events.app.subscribe) use server/egress.js instead: public https only.
        endpointHosts: list(env.EVENTS_ENDPOINT_HOSTS, ['127.0.0.1', '*.openvibe.*']),

        // Developer apps (ADR-014; events.app.publish|read|subscribe). Quotas are per project and
        // environment and enforced here; 0 turns a limit off.
        apps: {
            enabled: env.EVENTS_APPS !== 'off',
            quotas: {
                production: {
                    publishPerMinute: int(env.EVENTS_APP_PUBLISH_PER_MINUTE, 120),
                    retainedBytes: int(env.EVENTS_APP_RETAINED_BYTES, 50 * 1024 * 1024),
                    maxSubscriptions: int(env.EVENTS_APP_MAX_SUBSCRIPTIONS, 20),
                },
                sandbox: {
                    publishPerMinute: int(env.EVENTS_APP_SANDBOX_PUBLISH_PER_MINUTE, 30),
                    retainedBytes: int(env.EVENTS_APP_SANDBOX_RETAINED_BYTES, 5 * 1024 * 1024),
                    maxSubscriptions: int(env.EVENTS_APP_SANDBOX_MAX_SUBSCRIPTIONS, 5),
                },
            },
            // Sandbox events are pruned sooner than everything else.
            sandboxRetentionDays: int(env.EVENTS_APP_SANDBOX_RETENTION_DAYS, 7),
        },

        // Per-actor limits at the capability routes (server/actor-limits.js, roadmap WS-R task 4): the
        // requests one principal (svc:…, app:app_…) may make to a read route per minute and per hour.
        // Publishing, subscriptions and replay set their own numbers where they are mounted.
        // EVENTS_LIMITS=off turns every one of them off (a rollback lever).
        limits: {
            enabled: env.EVENTS_LIMITS !== 'off',
            minute: Math.max(1, int(env.EVENTS_LIMITS_MINUTE, 120)),
            hour: Math.max(1, int(env.EVENTS_LIMITS_HOUR, 3000)),
        },

        // Project usage rollups (server/usage.js, WS-N task 4): each closed hour of a project's
        // publishing and webhook deliveries is stored as events.usage.recorded. off: nothing counted.
        usage: {
            enabled: env.EVENTS_USAGE !== 'off',
            flushIntervalMs: Math.max(1000, int(env.EVENTS_USAGE_FLUSH_MS, 5 * 60 * 1000)),
        },

        // Billing readings (server/billing.js, plan T5 step 14): each closed hour's queue operations per production
        // project become one platform.usage-sample@1 reading, posted to Billing (billing.usage.record). intervalMs 0
        // (the default): off, nothing aggregated or sent. Without OV_BILLING_INTERNAL_URL readings are stored, not sent.
        billing: {
            intervalMs: Math.max(0, int(env.EVENTS_BILLING_INTERVAL_MS, 0)),
            url: (env.OV_BILLING_INTERNAL_URL || '').trim().replace(/\/+$/, ''),
            audience: env.OV_BILLING_AUDIENCE || 'openvibe.billing',
            clientId: env.OV_OAUTH_CLIENT_ID || 'events',
            clientSecret: env.OV_OAUTH_CLIENT_SECRET || '',
            timeoutMs: Math.max(1000, int(env.OV_BILLING_TIMEOUT_MS, 10000)),
        },

        // The service's own OAuth client at OpenVibe.Network: the account-data consumer signs its part and its
        // confirmation with it, and its Events subscription is created with it.
        oauth: {
            clientId: env.OV_OAUTH_CLIENT_ID || 'events',
            clientSecret: env.OV_OAUTH_CLIENT_SECRET || '',
        },

        // Analytics P1 collect (plan-analytics-1219): the SDK collector posts one bounded event per
        // finished request to Network's ingest, with Events' own service token (network.analytics.ingest).
        // Unset ANALYTICS_INGEST_URL: off, nothing mounted or sent (see ./analytics-collect.js).
        analytics: {
            ingestUrl: (env.ANALYTICS_INGEST_URL || '').trim().replace(/\/+$/, ''),
            visitorKey: String(env.ANALYTICS_VISITOR_KEY || '').trim(),
        },

        // The account-data consumer (ADR-033): Events' own subscription to the two account topics, delivered back to
        // POST /internal/events. Unset: the route is off and the account events do not reach Events.
        accountData: {
            url: (env.EVENTS_EVENTS_URL || baseUrl).replace(/\/+$/, ''),
            secret: String(env.EVENTS_EVENTS_SECRET || '').trim(),
        },

        // GitHub webhooks in (AL5: server/github.js): HMAC secrets for X-Hub-Signature-256, comma-separated for
        // rotation. Empty: POST /api/v1/in/github answers 404 and no github.* event is ever stored.
        github: {
            secrets: String(env.EVENTS_GITHUB_WEBHOOK_SECRET || '').split(',').map((s) => s.trim()).filter((s) => s.length >= 16),
        },

        // Realtime (SSE) gateway
        realtime: {
            maxConnections: int(env.REALTIME_MAX_CONNECTIONS, 2000),
            maxTopics: int(env.REALTIME_MAX_TOPICS, 20),
            heartbeatMs: int(env.REALTIME_HEARTBEAT_MS, 25000),
            replayMax: int(env.REALTIME_REPLAY_MAX, 1000),
            // Browsers are replayed public events this recent only (0: none); older ones are a gap.
            publicReplaySeconds: Math.max(0, int(env.REALTIME_PUBLIC_REPLAY_SECONDS, 300)),
            allowAnonymous: env.REALTIME_ALLOW_ANONYMOUS !== 'false',
            // Live events read from the store in seq order every this many ms and on every local or carrier signal, so
            // several Events processes on one database send the same order (server/realtime.js). 0 (the default): off,
            // a process sends the rows it publishes or a carrier hands it, as before.
            storeTailMs: Math.max(0, int(env.REALTIME_STORE_TAIL_MS, 0)),
            // Extra exact origins allowed besides https://*.openvibe.* (dev: http://localhost:3000).
            extraOrigins: list(env.REALTIME_CORS_ORIGINS, []),
        },
    };
}

module.exports = { load, DEFAULT_SOURCES, DEFAULT_SHARED_PREFIXES, namespaceOf };
