// A reply that says Max sent something must come from a tool that sent it.
// Run:  node test/send-claim.test.js
//
// 2026-12-07 14:27 CR: Ron asked Max to DM Gerald a question; Max answered
// "Enviado a Gerald ... con el mensaje exacto" after no tool at all, and
// Gerald got nothing. lib/sendClaim.js is pure; section 4 checks the wiring.
const fs = require('fs');
const path = require('path');
const sc = require('../lib/sendClaim');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

// ── 1. The incident
const DEC7 = 'Enviado a Gerald (U0BAAC0KS82) ahora mismo con el mensaje exacto que me pasaste.\n\nTe aviso aquí en cuanto responda.';
const g = sc.guardSendClaim(DEC7, []);
check('1a  the reply of 2026-12-07 is blocked with no tool run', [g.blocked, g.claim], [true, 'Enviado a']);
check('1b  it is replaced by an honest line in Spanish', [g.text.startsWith('Corrijo: no envié nada.'), /Gerald/.test(g.text)], [true, false]);
check('1c  with a sending tool in the turn it stands', sc.guardSendClaim(DEC7, ['read_slack_channel', 'create_slack_reminder']).blocked, false);
check('1d  a read-only tool does not make it true', sc.guardSendClaim(DEC7, ['read_slack_channel', 'query_portal_db']).blocked, true);

// ── 2. Claims it catches
const claims = [
  'Listo, le envié el mensaje a Valeria.',
  'Ya se lo mandé a Sebastián.',
  'Mandé el correo a Josue hace un momento.',
  'Acabo de enviarle la pregunta.',
  '✅ Enviado.',
  "I've sent it to Gerald.",
  'I just messaged Valeria with your question.',
  'Done, sent to the team.',
];
check('2a  every claim is caught', claims.map((t) => sc.sendClaim(t) !== null), claims.map(() => true));
check('2b  an English claim gets an English correction', sc.guardSendClaim("I've sent it to Gerald.", []).text.startsWith('Correction: I did not send anything.'), true);

// ── 3. Text it leaves alone (reports and plain answers in a chat)
const fine = [
  'Sent: 26 · Escalated: 14 · Failed: 0',
  '• Enviados: 47 mensajes a leads esta semana',
  'Sebastián envió 5 mensajes y Valeria mandó 2.',
  'Kai sent 3 replies yesterday.',
  'Enviado: 5 · Respondido: 2',
  '¿Quieres que le envíe el mensaje a Gerald?',
  'Can I send it to Gerald for you?',
  'El correo fue enviado por el cliente el lunes.',
];
check('3a  none of these is a claim', fine.map((t) => sc.sendClaim(t)), fine.map(() => null));
check('3b  no claim, no change', sc.guardSendClaim(fine[0], []), { text: fine[0], blocked: false, claim: null });

// ── 4. Wiring in index.js
const index = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
check('4a  the guard runs on interactive replies only', /const interactive = Boolean\(userId\) && !opts\.finalTool && !opts\.onlyTools;/.test(index), true);
check('4b  tools that ran without error are counted', index.includes("if (!errored && !/^\"(BLOCKED|Error|Reminder error)/.test(resultSummary)) toolsRun.push(toolUse.name);"), true);
check('4c  a blocked claim is logged, goes to the backlog, and replaces the reply', /send_claim_blocked[\s\S]{0,600}recordBacklogItem\(\{ kind: 'capability_gap'[\s\S]{0,400}return g\.text;/.test(index), true);
check('4d  the honesty rule rides interactive prompts', index.includes("(interactive ? sendClaim.HONESTY_RULE : '')"), true);
check('4e  every send tool exists in Max', sc.SEND_TOOLS.filter((t) => !index.includes(`name: '${t}'`)), []);
check('4f  no em dash in what Ron reads', [sc.correctionText('hola que tal'), sc.correctionText('hi'), sc.HONESTY_RULE].some((t) => t.includes('\u2014')), false);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nsend-claim: all checks passed');
