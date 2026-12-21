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
// A producer may also publish the exact foreign types its Contracts manifest declares (media -> views.milestone):
// exact match only, never the foreign namespace as a prefix.
const shared = DEFAULT_SHARED_PREFIXES.map((p) => p.slice(0, -1));
const loaded = load({});
const table = loaded.sourcePrefixes;
const exactTable = loaded.sourceExactTypes || {};
const outside = manifests.flatMap((m) => {
    const id = m.id || m.service;
    const allowed = table[id] || [`${namespaceOf(id)}.`];
    const exact = exactTable[id] || [];
    return (m.eventsProduced || []).filter((t) => id !== 'events' && !allowed.some((p) => String(t).startsWith(p)) && !exact.includes(String(t)) && !shared.includes(String(t).split('.')[0])).map((t) => `${id}: ${t}`);
});
assert.deepStrictEqual(outside, [], 'every produced event type is covered by its producer\'s prefixes or exact foreign grants');
assert.ok(exactTable.media.includes('views.milestone') && !table.media.includes('views.milestone') && !table.media.includes('views.'), 'media may publish its declared views.milestone exactly, not the whole views namespace');
for (const src of Object.keys(table)) {
    for (const t of exactTable[src] || []) assert.ok(!table[src].some((p) => t.startsWith(p) && p !== `${namespaceOf(src)}.`), `${src}: declared ${t} is not also a prefix grant`);
}
{
    // Explicit source policies: foreign-related entries (the declared type, its descendants, and
    // ancestors of it) never become prefix grants; narrow own-namespace policies survive; sources
    // omitted from an explicit map keep their declared exact types.
    const envMap = (m) => JSON.stringify(m);
    const narrowed = load({ EVENTS_SOURCE_PREFIXES: envMap({ media: ['media.', 'views.milestone', 'views.milestone.sub.', 'views.'], live: ['live.stream.'] }) });
    assert.deepStrictEqual(narrowed.sourcePrefixes.media, ['media.'], 'foreign-related env entries dropped from the prefix map');
    assert.deepStrictEqual(narrowed.sourcePrefixes.live, ['live.stream.'], 'narrow own-namespace policy preserved');
    assert.ok(narrowed.sourceExactTypes.media.includes('views.milestone'), 'the declared type stands as an exact grant');
    const omitted = load({ EVENTS_SOURCE_PREFIXES: envMap({ live: ['live.'] }) });
    assert.strictEqual(omitted.sourcePrefixes.media, undefined, 'an omitted source has no prefixes');
    assert.ok(omitted.sourceExactTypes.media.includes('views.milestone'), 'an omitted declaration is restored as an exact grant');
    assert.throws(() => load({ EVENTS_SOURCE_PREFIXES: envMap({ live: ['live'] }) }), /segment-bound/, 'an unsegmented own prefix (live) must not match livehelp.*');
    assert.throws(() => load({ EVENTS_SOURCE_PREFIXES: envMap({ live: ['live.'] }), EVENTS_SHARED_PREFIXES: 'ai.' }), /belongs to source "ai"/, 'a registered namespace stays reserved even when omitted from the override map');
    const exactOnly = load({ EVENTS_SOURCE_PREFIXES: envMap({ media: ['views.milestone'] }) });
    assert.deepStrictEqual(exactOnly.sourcePrefixes.media, [], 'exact-only source keeps an empty prefix list, not its whole namespace');
}
console.log(`sources cover producers: ${producers.length} producers, all allowed`);
