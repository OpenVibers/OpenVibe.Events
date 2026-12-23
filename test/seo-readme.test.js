'use strict';
/**
 * The README delivery paragraph qualifies its closing at-least-once claim as
 * the default policy (at-most-once types are attempted once and never retried).
 */
const assert = require('assert');
const fs = require('fs');
const path = require('path');

const readme = fs.readFileSync(path.join(__dirname, '..', 'README.md'), 'utf8');

let failed = 0;
const check = (name, fn) => {
    try { fn(); console.log(`  ✓ ${name}`); }
    catch (e) { failed++; console.log(`  ✗ ${name}\n      ${e.message}`); }
};

check('closing delivery claim is qualified as the default policy', () => {
    assert.ok(!readme.includes('Delivery is at least once and not strictly ordered'),
        'bare unqualified closing claim still present');
    assert.ok(readme.includes('Under the default policy delivery is at least once'),
        'closing claim names the default policy');
    assert.ok(readme.includes('an at-most-once policy attempts a delivery once and never retries'),
        'at-most-once behaviour stated next to the claim');
});

if (failed) { console.log(`\n${failed} failed`); process.exit(1); }
console.log('\nall passed');
