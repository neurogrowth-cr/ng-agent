// WhatsApp group matching (lib/waGroupMatch.js).
//   Run:  node test/wa-group-match.test.js
//
// What has to hold, because a wrong automatic match would put another
// person's chat in a client's report:
//   • a group switches on by itself only with ONE strong match (2+ words) on a
//     client that has no group on yet;
//   • our own naming (LinkedIn Flywheel, Neurogrowth, Rolex, typos) never counts;
//   • a weak or shared match becomes a question, and only for a group first
//     seen since the last run (old groups are never asked about again);
//   • no match = nothing happens (sales groups, ex-clients);
//   • no em dash reaches Slack.
const m = require('../lib/waGroupMatch');

let failures = 0;
function check(label, ok, detail = '') {
  if (!ok) { failures++; console.error(`FAIL ${label}${detail ? `\n  ${detail}` : ''}`); }
  else console.log(`ok   ${label}`);
}

const clients = [
  { id: 'c1', client_name: 'Acme Logística - Mariana Quesada' },
  { id: 'c2', client_name: 'Bosque Verde Consulting' },
  { id: 'c3', client_name: 'Rodrigo Quesada' },
  { id: 'c4', client_name: 'Delta Seguros - Pablo Rojas' },
  { id: 'c5', client_name: 'Orbita' },
];
const since = '2026-12-16T13:00:00Z';
const fresh = '2026-12-16T15:00:00Z';
const old = '2026-12-10T15:00:00Z';
const g = (id, name, over = {}) => ({ group_id: id, name, monitored: false, client_dashboard_id: null, created_at: fresh, ...over });

check('words: our naming is ignored', m.words('Mariana Quesada - Linkedln Flywheel - NeuroGrowth - ROLEX').join(',') === 'mariana,quesada');
check('words: accents and case folded', m.words('LOGÍSTICA').join(',') === 'logistica');

const groups = [
  g('g1', 'Mariana Quesada - Acme Logistica - LinkedIn Flywheel'),        // strong, unique -> auto c1
  g('g2', 'Pablo Rojas - Linkedln Flywheel', { created_at: old }),        // strong for c4, old -> auto (auto ignores age)
  g('g3', 'Quesada - Linkedln Flywheel'),                   // one word, two clients -> ask
  g('g4', 'Andrea Solano x NeuroGrowth - LinkedIn Flywheel'),             // no match -> nothing
  g('g5', 'Orbita - Luis Mora - LinkedIn Flywheel'),                      // single-word client, 5+ letters -> auto c5
  g('g6', 'Bosque Verde - Ana Ruiz - LinkedIn Flywheel'),                 // c2 already has a group on -> ask
  g('g7', 'Rojas Hermanos - LinkedIn Flywheel', { created_at: old }),     // weak and old -> nothing
  g('g8', 'Bosque Verde Consulting', { monitored: true, client_dashboard_id: 'c2' }),
];
const plan = m.planGroupMatches(groups, clients, since);
const autoIds = plan.auto.map((a) => `${a.group.group_id}:${a.client.id}`).sort().join(',');
check('auto: g1->c1, g2->c4, g5->c5 only', autoIds === 'g1:c1,g2:c4,g5:c5', autoIds);
const askIds = plan.ask.map((a) => a.group.group_id).sort().join(',');
check('ask: g3 (shared word) and g6 (client already covered) only', askIds === 'g3,g6', askIds);
check('ask: g3 offers both Quesada clients', plan.ask.find((a) => a.group.group_id === 'g3').options.length === 2);
check('ask: g6 says the client already has a group', plan.ask.find((a) => a.group.group_id === 'g6').why === 'that client already has a group on');
check('nothing for a sales group (g4) or an old weak group (g7)', !autoIds.includes('g4') && !askIds.includes('g4') && !askIds.includes('g7'));

const sales = m.planGroupMatches([g('s1', 'Ana Quesada X Neurogrowth'), g('s2', 'Luis Rojas - Neurogrowth Prospectos'), g('s3', 'Mariana Quesada X Neurogrowth')], clients, since);
check('sales: one-word match on a sales group is never asked', !sales.ask.some((a) => a.group.group_id === 's1' || a.group.group_id === 's2'));
check('sales: a two-word match on a sales group still switches on', sales.auto.some((a) => a.group.group_id === 's3' && a.client.id === 'c1'));

const twice = m.planGroupMatches([g('a', 'Mariana Quesada Acme'), g('b', 'Acme Logistica Mariana')], clients, since);
check('auto: one automatic group per client per run, the second is asked', twice.auto.length === 1 && twice.ask.length === 1);

const without = m.clientsWithoutGroup([...groups, g('x', 'NG', { monitored: true, client_dashboard_id: 'c1' })], [...clients, { id: 'ng', client_name: 'Neurogrowth' }]);
check('without group: lists uncovered clients, skips Neurogrowth itself', without.map((c) => c.id).join(',') === 'c3,c4,c5');

const texts = [m.formatAutoDm(plan.auto), ...plan.ask.map(m.formatAskDm), m.formatWithoutGroup(without)].join('\n');
check('copy: no undefined, NaN or dashes', !/undefined|NaN|[—–]/.test(texts));
check('copy: ask tells Ron how to answer', /Reacciona ✅/.test(m.formatAskDm(plan.ask[0])));
check('copy: nothing to say = null', m.formatAutoDm([]) === null && m.formatWithoutGroup([]) === null);

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall wa group match checks passed');
