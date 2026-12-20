'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const home = fs.readFileSync(path.join(__dirname, '..', 'server', 'home.js'), 'utf8');
assert.match(home, /\.ev-scene-pubs li\{display:grid;grid-template-columns:minmax\(0,6\.75em\)/, 'the Sources label column fits OpenVibe AI');
assert.match(home, /\.ev-scene-pubs span\{overflow-wrap:anywhere;white-space:normal;/, 'a long Sources label wraps instead of ellipsizing');
assert.ok(!/\.ev-scene-pubs span\{[^}]*text-overflow:ellipsis/.test(home), 'no ellipsis on the Sources label');
console.log('ui-notes-targets: the Events Sources label fits or wraps');
