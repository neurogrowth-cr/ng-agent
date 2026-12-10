// Max never ends a question in silence.  Run:  node test/never-silent.test.js
const ns = require('../lib/neverSilent');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

check('a pending tool call after the loop means the cap was hit', ns.needsWrapUp({ stop_reason: 'tool_use' }), true);
check('a finished answer needs no wrap-up', ns.needsWrapUp({ stop_reason: 'end_turn' }), false);
check('no response needs no wrap-up', ns.needsWrapUp(null), false);

// The chain after the last round that ran ends with that round's tool results.
const chain = [
  { role: 'user', content: 'list my calls one by one' },
  { role: 'assistant', content: [{ type: 'tool_use', id: 't1', name: 'query_portal_db', input: { sql: 'select 1' } }] },
  { role: 'user', content: [{ type: 'tool_result', tool_use_id: 't1', content: '"Query error: column does not exist"' }] },
];
const wrapped = ns.buildWrapUpMessages(chain);
check('the nudge rides the last user message, so roles still alternate', wrapped.map(m => m.role), ['user', 'assistant', 'user']);
check('the tool results stay in front of the nudge', wrapped[2].content.map(b => b.type), ['tool_result', 'text']);
check('the nudge is the last block', wrapped[2].content[1].text, ns.WRAP_UP_NUDGE);
check('the chain passed in is not changed', chain[2].content.length, 1);

const plain = ns.buildWrapUpMessages([{ role: 'user', content: 'hola' }]);
check('a plain text user message becomes blocks with the nudge', plain[0].content.map(b => b.type), ['text', 'text']);
check('the original text is kept', plain[0].content[0].text, 'hola');

const afterAssistant = ns.buildWrapUpMessages([{ role: 'user', content: 'a' }, { role: 'assistant', content: 'b' }]);
check('after an assistant turn the nudge is its own user message', afterAssistant.map(m => m.role), ['user', 'assistant', 'user']);
check('an empty chain still yields one user message', ns.buildWrapUpMessages([]).length, 1);

check('the nudge forbids promising to come back', /Do not say you will keep looking/.test(ns.WRAP_UP_NUDGE), true);
check('the nudge forbids guessing', /Never fill the gap with a guess/.test(ns.WRAP_UP_NUDGE), true);

check('the team reads the fallback in Spanish', /^No pude terminar esto/.test(ns.emptyReplyFallback('es')), true);
check('Spanish is the default', ns.emptyReplyFallback(undefined), ns.emptyReplyFallback('es'));
check('English on request', /^I could not finish this one/.test(ns.emptyReplyFallback('en')), true);
const EM_DASH = String.fromCharCode(0x2014);
check('no em dash in what people read', [ns.emptyReplyFallback('es'), ns.emptyReplyFallback('en')].some(t => t.includes(EM_DASH)), false);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall never-silent checks passed');
