// Rules test for the morning outcome list (Ron, 2026-12-14).
// Run:  node test/outcome-list.test.js
//
// The nightly reminders reached the closers and were ignored: 24 calls had no
// outcome while every card and escalation had gone out.
// Now one list a day at 9 AM CR: a header plus one tappable message per call,
// Spanish for the team, English for Ron, yesterday's open cards deleted.
// The copy and the ordering are pure (lib/outcomeList.js); the wiring checks
// read index.js as text, like the other outcome tests.
const fs = require('fs');
const path = require('path');
const ol = require('../lib/outcomeList');

const SRC = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.js'), 'utf8');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const RON = 'U05HXGX18H3';
const TEAM = 'U0TEAM00001';
const APPT_ACTS = [
  { outcome: 'follow_up', label: 'Open Deal', emoji: '📞' },
  { outcome: 'lost', label: 'Lost', emoji: '👎' },
  { outcome: 'disqualified', label: 'No Fit', emoji: '🙅' },
  { outcome: 'no_show', label: 'No show / Rescheduling', emoji: '👻' },
];
const VSL_ACTS = [
  { outcome: 'follow_up', label: 'Follow up - Open Deal', emoji: '📞' },
  { outcome: 'lost', label: 'Lost / No Fit', emoji: '👎' },
  { outcome: 'no_show', label: 'No-Show / Rescheduling', emoji: '👻' },
];

console.log('language');
check('1a Ron reads his list in English', ol.listLang(RON, RON), 'en');
check('1b the team reads theirs in Spanish', ol.listLang(TEAM, RON), 'es');

console.log('\nordering and cap');
const entries = [
  { appt: { id: 'c', scheduled_start: '2026-12-09T20:00:00Z' } },
  { appt: { id: 'a', scheduled_start: '2026-11-20T23:00:00Z' } },
  { appt: { id: 'b', scheduled_start: '2026-11-30T16:00:00Z' } },
];
let o = ol.orderForList(entries, 15);
check('2a oldest call first', o.shown.map(e => e.appt.id), ['a', 'b', 'c']);
check('2b nothing over the cap', o.overflow, 0);
o = ol.orderForList(entries, 2);
check('2c the cap keeps the oldest', o.shown.map(e => e.appt.id), ['a', 'b']);
check('2d and counts the rest', o.overflow, 1);
o = ol.orderForList(entries, Infinity);
check('2e the run-once drain is uncapped', o.shown.length, 3);
check('2f the daily list has no cap', ol.LIST_CAP, Infinity);
check('2g so the default shows every call', ol.orderForList(entries).overflow, 0);

console.log('\nheaders');
const es = ol.buildListHeader({ lang: 'es', count: 6, overflow: 0 });
check('3a Spanish header gives the count', es.split('\n')[0], '📋 *Llamadas sin resultado: 6*');
check('3b it teaches the four taps', es.includes('📞 Seguimiento · 👎 Perdido · 🙅 No califica · 👻 No show'), true);
check('3c it says how to log a win', es.includes('`ganado 5000`'), true);
check('3d no overflow line when everything fits', /más antiguas/.test(es), false);
check('3e overflow is named', /Y 3 más antiguas/.test(ol.buildListHeader({ lang: 'es', count: 18, overflow: 3 })), true);
check('3f nothing open, no Spanish header', ol.buildListHeader({ lang: 'es', count: 0 }), null);
check('3g Spanish header never lists other closers', /Other closers/.test(ol.buildListHeader({ lang: 'es', count: 2, others: [{ name: 'X', count: 1 }] })), false);

const others = ol.othersSummary([
  { closerName: 'Ana Closer', scheduledStart: '2026-11-30T16:00:00Z' },
  { closerName: 'Ana Closer', scheduledStart: '2026-11-20T23:00:00Z' },
  { closerName: 'Ana Closer', scheduledStart: '2026-12-01T21:00:00Z' },
]);
check('4a one row per other closer', others.map(r => [r.name, r.count]), [['Ana Closer', 3]]);
check('4b with the oldest call', others[0].oldest, '2026-11-20T23:00:00Z');
const ron = ol.buildListHeader({ lang: 'en', count: 2, others });
check('4c Ron sees his own count first', ron.split('\n')[0], '📋 *Your calls without an outcome: 2*');
check('4d then one line per other closer', ron.includes('• Ana Closer: 3 calls, oldest Nov 20'), true);
const ronOnlyOthers = ol.buildListHeader({ lang: 'en', count: 0, others });
check('4e no own calls still tells Ron about the team', ronOnlyOthers.startsWith('📋 *Calls without an outcome*'), true);
check('4f and does not claim zero cards to tap', /Tap one reaction/.test(ronOnlyOthers), false);
check('4g nothing at all, no message', ol.buildListHeader({ lang: 'en', count: 0, others: [] }), null);
check('4h one call reads singular', ol.buildListHeader({ lang: 'en', count: 0, others: [{ name: 'A', count: 1 }] }).includes('A: 1 call'), true);

console.log('\nSpanish card');
const rec = {
  durationMin: 32, score: 71, url: 'https://revi.example/c/1',
  dealRecovery: 'Estado actual: alive.\\n\\nPlan: llamar el lunes.',
  signals: { buying_signal_strength: 'medium' }, icpFit: 'consultor B2B',
};
const base = { prospectName: 'Ana Prueba', whenStr: '20 nov, 5:00 p. m.', heldDays: 24, rec, funnel: null, acts: APPT_ACTS };
let card = ol.buildListCardEs({ ...base, proposal: { outcome: 'follow_up', confidence: 'high', wonHint: false } });
let lines = card.split('\n');
check('5a first line: name, time, how long ago', lines[0], '📋 *Ana Prueba*, 20 nov, 5:00 p. m., hace 24 días');
check('5b REVI line in Spanish', lines[1].startsWith('🎙️ REVI la grabó (32 min, nota 71/100)'), true);
check('5c escaped newlines are flattened', /\\n/.test(card), false);
check('5d high confidence offers ✅ in Spanish', card.includes('→ ✅ confirma *Seguimiento* · ❌ descarta'), true);
check('5e the other taps are named in Spanish', card.includes('👎 *Perdido* · 🙅 *No califica* · 👻 *No show*'), true);
card = ol.buildListCardEs({ ...base, rec: null, proposal: { outcome: 'no_show', confidence: 'medium', wonHint: false } });
check('5f no recording says so', card.includes('❔ REVI no tiene grabación de esta llamada.'), true);
check('5g medium confidence asks for the outcome emoji, not ✅', card.includes('→ Parece *No show*: toca 👻 para confirmar.'), true);
card = ol.buildListCardEs({ ...base, proposal: { outcome: null, confidence: 'high', wonHint: true, revenueHint: 3500 } });
check('5h a likely win is never a tap', card.includes('Nunca registro *Ganado* por mi cuenta.'), true);
check('5i it names what REVI heard', card.includes('(REVI escuchó $3500)'), true);
card = ol.buildListCardEs({ ...base, proposal: { outcome: null, confidence: 'none', wonHint: false } });
check('5j no read offers every tap', card.includes('No lo puedo saber desde aquí: toca 📞 *Seguimiento*'), true);
card = ol.buildListCardEs({ ...base, acts: VSL_ACTS, proposal: { outcome: null, confidence: 'none', wonHint: false } });
check('5k the VSL merged button reads as both', card.includes('👎 *Perdido / No califica*'), true);
card = ol.buildListCardEs({ ...base, proposal: { outcome: null, confidence: 'none' }, reopened: { date: '2026-12-01' } });
check('5l a reopened call says why, right under the name', card.split('\n')[1].startsWith('♻️ Ya la habías registrado el 2026-12-01'), true);
check('5m held today reads hoy', ol.heldAgoEs(0), 'hoy');
check('5n one day is singular', ol.heldAgoEs(1), 'hace 1 día');
check('5o Costa Rica time, Spanish month', /^20 nov/.test(ol.whenEs('2026-11-20T23:00:00Z')), true);

console.log('\nSpanish replies');
check('6a logged and moved', ol.loggedLineEs({ word: 'Seguimiento', prospectName: 'Ana Prueba', move: { ok: true, label: 'Open Deal' } }),
  'Listo: *Seguimiento* para Ana Prueba. Moví la tarjeta de GHL a *Open Deal*.');
check('6b a win carries the amount', ol.loggedLineEs({ word: 'Ganado', prospectName: 'X', revenue: 5000 }), 'Listo: *Ganado* ($5000) para X.');
check('6c a failed GHL move is said out loud', /Muévela a mano/.test(ol.loggedLineEs({ word: 'Perdido', prospectName: 'X', move: { ok: false, message: 'boom' } })), true);
check('6d already logged names the outcome in Spanish', ol.alreadyLoggedEs('follow_up').includes('*Seguimiento*'), true);

console.log('\nno em dashes in the new copy');
const copy = [
  es, ron, ronOnlyOthers,
  ol.buildListCardEs({ ...base, proposal: { outcome: 'follow_up', confidence: 'high' } }),
  ol.buildListCardEs({ ...base, proposal: { outcome: 'lost', confidence: 'medium' } }),
  ol.buildListCardEs({ ...base, proposal: { wonHint: true } }),
  ol.loggedLineEs({ word: 'Perdido', prospectName: 'X', move: { ok: false } }),
  ol.alreadyLoggedEs('lost'), ol.WON_NEEDS_AMOUNT_ES,
].join('\n');
check('7a none', /[—–]/.test(copy), false);

console.log('\nwiring in index.js');
const job = SRC.slice(SRC.indexOf('async function runUnloggedOutcomeReminders'), SRC.indexOf('async function runOutcomeCardsOnceIfRequested'));
check('8a the cron fires at 9 AM CR', /cron\.schedule\('0 9 \* \* \*',\s+wrapCronJob\('runUnloggedOutcomeReminders'/.test(SRC), true);
check('8b the liveness map agrees', /runUnloggedOutcomeReminders:\s+'0 9 \* \* \*'/.test(SRC), true);
check('8c the old untappable text list is gone', /still missing an outcome in GHL/.test(job), false);
check('8d no more bumps inside old cards', /Still open/.test(job), false);
check('8e the header is posted before any card', job.indexOf('outcomeList.buildListHeader(') < job.indexOf('outcomeList.buildListCardEs('), true);
check('8f the old card is deleted before its replacement is posted', job.indexOf('await deleteOwnMessage(String(oldCard.channel') < job.indexOf("event_type: 'outcome_proposal'"), true);
check('8g yesterday\'s header is deleted', /deleteOwnMessage\(prevHeaderChannel, prevHeaderTs\)/.test(job), true);
check('8h a failed header leaves yesterday\'s cards alone', /No header, no cards/.test(job), true);
check('8i the card says which language answers it', /closer_email: list\.closerEmail,\s+lang,/.test(job), true);
check('8j the list header still feeds report feedback', job.includes("registerPostedReport(header, 'unlogged-outcome-reminder')"), true);
check('8k Ron gets a header even with no calls of his own', job.includes("lists.push({ closerEmail: null, slackId: RON_SLACK_ID, lang: 'en', entries: [] })"), true);
check('8l Ron\'s own calls never show as other-closer lines', job.includes('if (sid !== RON_SLACK_ID) othersRaw.push'), true);
const report = SRC.slice(SRC.indexOf('async function reportOutcomeCardResult'), SRC.indexOf('async function handleOutcomeProposalReaction'));
check('8m a Spanish card answers a tap in Spanish', /payload\.lang === 'es'\s+\? outcomeList\.loggedLineEs/.test(report), true);
const typed = SRC.slice(SRC.indexOf('async function handleOutcomeCardThreadReply'), SRC.indexOf('async function reportOutcomeCardResult'));
check('8n and a typed answer too', /payload\.lang === 'es'\s+\? outcomeList\.loggedLineEs/.test(typed), true);
const del = SRC.slice(SRC.indexOf('async function deleteOwnMessage'), SRC.indexOf('// ─── PASO 1 SWEEP'));
check('8o deleting is best effort and never throws', /catch \(err\)/.test(del) && /return false;/.test(del), true);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nAll outcome-list tests passed.');
