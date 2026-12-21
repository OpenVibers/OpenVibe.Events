'use strict';
// Every service whose openvibe-contracts manifest declares events it produces may publish them: its id is one of the
// default sources (server/config.js), so a new producer cannot ship with its events refused as events.unknown_source
// (OpenVibe.Inventory's were, 2026-10-09). Events itself publishes its own events internally, not through the API.
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { DEFAULT_SOURCES, DEFAULT_SHARED_PREFIXES, namespaceOf, load } = require('../server/config');

const dir = path.join(path.dirname(require.resolve('openvibe-contracts/package.json')), 'manifests', 'services');
const manifests = fs.readdirSync(dir).filter((f) => f.endsWith('.json')).map((f) => JSON.parse(fs.readFileSync(path.join(dir, f), 'utf8')));
const producers = manifests.filter((m) => (m.eventsProduced || []).length).map((m) => m.id || m.service).filter((id) => id !== 'events');
const missing = producers.filter((id) => !DEFAULT_SOURCES.includes(id));
assert.deepStrictEqual(missing, [], `producers that may not publish: ${missing.join(', ')}`);
// A shared prefix (provider.*, share.*, agent.*, agents.*) belongs to the network, not to one service, so a producer may use it.
// A producer may also publish into any namespace its Contracts manifest declares (media -> views.milestone -> views.*).
const shared = DEFAULT_SHARED_PREFIXES.map((p) => p.slice(0, -1));
const table = load({}).sourcePrefixes;
// The publisher's own rule (server/api/publish.js): a prefix ends with a dot, a type a producer declared outside its
// namespace is that exact type. So a manifest may not claim a type under a declared one - the publisher would refuse it.
const covers = (t, allowed) => allowed.some((p) => (p.endsWith('.') ? String(t).startsWith(p) : String(t) === p));
const outside = manifests.flatMap((m) => {
    const id = m.id || m.service;
    const allowed = table[id] || [`${namespaceOf(id)}.`];
    return (m.eventsProduced || []).filter((t) => id !== 'events' && !covers(t, allowed) && !shared.includes(String(t).split('.')[0])).map((t) => `${id}: ${t}`);
});
assert.deepStrictEqual(outside, [], 'every produced event type is covered by its producer\'s sources-table prefixes');
assert.ok(table.media.includes('views.milestone') && !table.media.includes('views.'), 'media may publish its declared views.milestone, not the whole views namespace');
console.log(`sources cover producers: ${producers.length} producers, all allowed`);
