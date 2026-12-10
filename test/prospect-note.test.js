// A note on a sales prospect, saved to the GHL contact.  Run:  node test/prospect-note.test.js
const pn = require('../lib/prospectNote');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

check('a note is saved as written, trimmed', pn.cleanNote('  Empresa familiar.\r\nSeguimiento el sábado.  '), 'Empresa familiar.\nSeguimiento el sábado.');
check('an empty note is not a note', pn.cleanNote('   '), null);
check('nothing is not a note', pn.cleanNote(undefined), null);
const long = pn.cleanNote('x'.repeat(pn.MAX_NOTE_CHARS + 50));
check('a very long note is cut', long.length, pn.MAX_NOTE_CHARS);
check('and marked as cut', long.endsWith('…'), true);

const when = new Date('2026-12-10T03:30:00Z'); // still Dec 9 in Costa Rica
check('the day is the Costa Rica day', pn.crDay(when), '9 dic 2026');
check('a bad date gives no day', pn.crDay('nope'), '');
check('the body says who, through Max, and when, then the note',
  pn.buildNoteBody({ author: 'Jose', note: 'Empresa familiar.', when }),
  'Nota de Jose vía Max (9 dic 2026):\n\nEmpresa familiar.');
check('no author still reads', pn.buildNoteBody({ author: '', note: 'x', when }).startsWith('Nota de el equipo vía Max'), true);

const a = { full_name: 'Ana Prueba', email: 'ana@example.com', company: 'Ejemplo S.A.', last_call: '2026-12-01T16:00:00Z' };
const b = { full_name: 'Ana Prueba Gómez', email: 'anag@example.com', company: null, last_call: null };
check('nothing found', pn.pickProspect([], 'ana'), { none: true });
check('one match is the one', pn.pickProspect([a], 'ana'), { match: a });
check('several matches are a question, not a guess', Object.keys(pn.pickProspect([a, b], 'ana')), ['ambiguous']);
check('a full email picks its prospect among several', pn.pickProspect([a, b], 'ANA@example.com'), { match: a });
check('a full name picks its prospect among several', pn.pickProspect([a, b], 'ana prueba'), { match: a });

check('a candidate reads name, company, email, last call', pn.describeProspect(a), 'Ana Prueba | Ejemplo S.A. | ana@example.com | last call 1 dic 2026');
check('a candidate with little still reads', pn.describeProspect(b), 'Ana Prueba Gómez | anag@example.com');

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall prospect-note checks passed');
