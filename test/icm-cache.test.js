// Rules test for the agent loop's static cache lifetime.
// Run:  node test/icm-cache.test.js
const fs = require('fs');
const path = require('path');
const { staticCacheControl } = require('../lib/icmCache');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

check('1a  default is the 5-minute cache (no ttl field)', staticCacheControl({}), { type: 'ephemeral' });
check('1b  an empty value is the default', staticCacheControl({ ICM_STATIC_CACHE_TTL: '' }), { type: 'ephemeral' });
check('1c  1h brings the hour back', staticCacheControl({ ICM_STATIC_CACHE_TTL: '1h' }), { type: 'ephemeral', ttl: '1h' });
check('1d  case and spaces are forgiven', staticCacheControl({ ICM_STATIC_CACHE_TTL: ' 1H ' }), { type: 'ephemeral', ttl: '1h' });
check('1e  any other value is the default, never an invalid ttl', staticCacheControl({ ICM_STATIC_CACHE_TTL: '30m' }), { type: 'ephemeral' });

// The agent loop must take its lifetime from here: a hard-coded 1h on the
// tools or the system block would bring the 2x write back unnoticed.
const SRC = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.js'), 'utf8');
const loop = SRC.slice(SRC.indexOf('async function callClaude('), SRC.indexOf('async function dispatchTool('));
check('2a  callClaude was found', loop.length > 500, true);
check('2b  no hard-coded 1h in the agent loop request', /ttl:\s*'1h'/.test(loop), false);
check('2c  system and tools both use the shared setting', (loop.match(/cache_control: icmCache\.staticCacheControl\(\)/g) || []).length, 2);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall icm-cache checks passed');
