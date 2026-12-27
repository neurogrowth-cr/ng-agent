// Rules test for the agent loop's static cache lifetime.
// Run:  node test/icm-cache.test.js
const fs = require('fs');
const path = require('path');
const { staticCacheControl, cacheWriteMetadata } = require('../lib/icmCache');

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

// What a row records about the lifetime of its cache writes.
check('3a  no usage: the row says nothing', cacheWriteMetadata(undefined), {});
check('3b  no split from the API: the row says nothing', cacheWriteMetadata({ cache_creation_input_tokens: 500 }), {});
check('3c  all 5-minute: zero 1-hour tokens', cacheWriteMetadata({ cache_creation: { ephemeral_5m_input_tokens: 16308, ephemeral_1h_input_tokens: 0 } }), { metadata: { cache_write_1h: 0 } });
check('3d  mixed: the 1-hour part only', cacheWriteMetadata({ cache_creation: { ephemeral_5m_input_tokens: 400, ephemeral_1h_input_tokens: 17000 } }), { metadata: { cache_write_1h: 17000 } });
check('3e  an empty split object says nothing', cacheWriteMetadata({ cache_creation: {} }), {});
check('3f  the logger uses it', /\.\.\.icmCache\.cacheWriteMetadata\(response\.usage\)/.test(SRC), true);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall icm-cache checks passed');
