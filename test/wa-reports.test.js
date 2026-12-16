// Client WhatsApp group reports (lib/waReports.js) and the listener watch (lib/waHealth.js).
//   Run:  node test/wa-reports.test.js
//
// What has to hold, because each one is a silent failure if it regresses:
//   • the due rule is Ron's: 18:00 CR the same working day, next working day
//     after 18:00 or on a weekend;
//   • a team answer (wa.team_numbers or from_me) closes the wait; "gracias"
//     or an emoji from the client opens none;
//   • one item per group, with the count of messages after the first;
//   • working minutes count only Mon to Fri 08:00 to 18:00 CR;
//   • medians stay hidden until 7 answers (warmup);
//   • a client-voice item whose quote is not in that client's messages is dropped;
//   • no undefined, NaN, em dash or en dash reaches Slack;
//   • the health watch needs 3 polls before it alerts and recovers once.
const w = require('../lib/waReports');
const h = require('../lib/waHealth');

let failures = 0;
function check(label, ok, detail = '') {
  if (!ok) { failures++; console.error(`FAIL ${label}${detail ? `\n  ${detail}` : ''}`); }
  else console.log(`ok   ${label}`);
}

// Costa Rica wall time -> ISO (UTC-6, no daylight saving).
const cr = (y, mo, d, hh, mm = 0) => new Date(Date.UTC(y, mo - 1, d, hh + 6, mm)).toISOString();
// 2026-12-14 is a Monday; 12-18 Friday; 12-19 Saturday.
check('fixture: 2026-12-14 is a Monday', new Date(Date.UTC(2026, 11, 14)).getUTCDay() === 1);

// ── due rule ──
check('due: Mon 10:00 -> Mon 18:00', w.dueAt(cr(2026, 12, 14, 10)).toISOString() === cr(2026, 12, 14, 18));
check('due: Mon 18:30 -> Tue 18:00', w.dueAt(cr(2026, 12, 14, 18, 30)).toISOString() === cr(2026, 12, 15, 18));
check('due: Fri 19:00 -> Mon 18:00', w.dueAt(cr(2026, 12, 18, 19)).toISOString() === cr(2026, 12, 21, 18));
check('due: Sat 09:00 -> Mon 18:00', w.dueAt(cr(2026, 12, 19, 9)).toISOString() === cr(2026, 12, 21, 18));
check('due: Mon 07:00 -> Mon 18:00', w.dueAt(cr(2026, 12, 14, 7)).toISOString() === cr(2026, 12, 14, 18));

// ── working minutes ──
check('wm: same day 10:00 to 11:30 = 90', w.workingMinutes(cr(2026, 12, 14, 10), cr(2026, 12, 14, 11, 30)) === 90);
check('wm: Mon 17:00 to Tue 09:00 = 120', w.workingMinutes(cr(2026, 12, 14, 17), cr(2026, 12, 15, 9)) === 120);
check('wm: Fri 17:00 to Mon 09:00 = 120', w.workingMinutes(cr(2026, 12, 18, 17), cr(2026, 12, 21, 9)) === 120);
check('wm: Sat to Sun = 0', w.workingMinutes(cr(2026, 12, 19, 9), cr(2026, 12, 20, 20)) === 0);
check('fmt: 90 min', w.fmtMinutes(90) === '1 h 30 min');

// ── who is who ──
const team = [{ sender_id: 'me', name: 'Ron' }, { sender_id: '111@c.us', name: 'Valeria' }, { sender_id: '222@c.us', name: 'Gerald' }];
const msg = (g, at, over = {}) => ({ group_id: g, sent_at: at, from_me: false, sender_id: '900@c.us', sender_name: 'Ana Cliente', type: 'text', text: 'Hola, ¿cómo va la campaña?', ...over });
check('ack: "Gracias!" needs no answer', w.needsNoAnswer(msg('g', cr(2026, 12, 14, 9), { text: 'Gracias!' })));
check('ack: "👍🙏" needs no answer', w.needsNoAnswer(msg('g', cr(2026, 12, 14, 9), { text: '👍🙏' })));
check('ack: a voice note needs an answer', !w.needsNoAnswer(msg('g', cr(2026, 12, 14, 9), { type: 'audio', text: null })));
check('ack: a real question needs an answer', !w.needsNoAnswer(msg('g', cr(2026, 12, 14, 9))));

// ── unanswered ──
const now = new Date(cr(2026, 12, 16, 8)); // Wed 08:00 CR, the daily run
const msgs = [
  // g1: client asked Mon 10:00, Valeria answered 10:40 -> answered
  msg('g1', cr(2026, 12, 14, 10)), msg('g1', cr(2026, 12, 14, 10, 40), { sender_id: '111@c.us', sender_name: 'Valeria' }),
  // g2: client asked Mon 15:00 and again 15:05, nobody answered -> unanswered, count 2
  msg('g2', cr(2026, 12, 14, 15)), msg('g2', cr(2026, 12, 14, 15, 5), { text: 'Sigo esperando el reporte' }),
  // g3: Ron answered from his phone -> answered
  msg('g3', cr(2026, 12, 14, 11)), msg('g3', cr(2026, 12, 14, 12), { from_me: true, sender_id: 'me', sender_name: 'Ron' }),
  // g4: client only said thanks after the team -> nothing pending
  msg('g4', cr(2026, 12, 14, 9), { sender_id: '222@c.us', sender_name: 'Gerald' }), msg('g4', cr(2026, 12, 14, 9, 5), { text: 'Gracias!' }),
  // g5: client wrote Tue 19:00 -> due Wed 18:00, not yet late at Wed 08:00
  msg('g5', cr(2026, 12, 15, 19)),
  // g6: a photo Mon 09:00 with no answer -> unanswered
  msg('g6', cr(2026, 12, 14, 9), { type: 'image', text: null }),
];
const items = w.findUnanswered(msgs, team, now);
check('unanswered: exactly g6 and g2, oldest first', items.map((i) => i.groupId).join(',') === 'g6,g2', items.map((i) => i.groupId).join(','));
const g2 = items.find((i) => i.groupId === 'g2');
check('unanswered: g2 counts 2 messages', g2 && g2.count === 2);
check('unanswered: g2 waited 3 h Mon + 10 h Tue = 780 min', g2 && g2.waitingMin === 780, g2 && String(g2.waitingMin));

const groupsById = new Map([
  ['g2', { group_id: 'g2', name: 'Ana Cliente - Acme SA - LinkedIn Flywheel - Rolex', client_dashboard_id: 'd2', monitored: true }],
  ['g6', { group_id: 'g6', name: 'Didier Alcocer - Inverlife - Neurogrowth', client_dashboard_id: null, monitored: true }],
]);
const clientNames = new Map([['d2', 'Acme SA']]);
const daily = w.formatUnanswered(items, groupsById, clientNames, now);
check('daily: portal name used', daily.includes('*Acme SA*'));
check('daily: group name fallback strips our suffix', daily.includes('*Didier Alcocer - Inverlife*'), daily);
check('daily: shows the +1 more', daily.includes('(+1 más)'));
check('daily: photo described', daily.includes('(foto)'));
check('daily: contract passes', w.checkUnansweredPost(daily, items).length === 0, w.checkUnansweredPost(daily, items).join('; '));
const empty = w.formatUnanswered([], groupsById, clientNames, now);
check('daily: zero items says Todo respondido and passes', /Todo respondido/.test(empty) && w.checkUnansweredPost(empty, []).length === 0);
check('daily: contract catches undefined', w.checkUnansweredPost(`${daily}\nundefined`, items).length > 0);
check('daily: contract catches a lost bullet', w.checkUnansweredPost(daily, [...items, items[0]]).length > 0);
const dashed = w.formatUnanswered([{ ...items[1], first: { ...items[1].first, text: 'Hola — ¿y el reporte?' } }], groupsById, clientNames, now);
check('daily: em dash in a client message never reaches Slack', !/[—–]/.test(dashed));

// ── response times ──
const since = new Date(cr(2026, 12, 14, 0)); const until = new Date(cr(2026, 12, 21, 0));
const answered = w.responseTimes(msgs, team, since, until);
check('times: two answered bursts (g1 Valeria 40, g3 Ron 60)', answered.length === 2 && answered.some((a) => a.by === 'Valeria' && a.minutes === 40) && answered.some((a) => a.by === 'Ron' && a.minutes === 60), JSON.stringify(answered));
const t2 = w.summarizeTimes(answered);
check('times: median hidden below 7 answers', t2.median === null);
const many = Array.from({ length: 8 }, (_, i) => ({ groupId: `g${i % 3}`, minutes: (i + 1) * 10, by: i % 2 ? 'Valeria' : 'Gerald' }));
const t8 = w.summarizeTimes(many);
check('times: median shown at 8 answers', t8.median === 45, String(t8.median));

// ── quiet groups ──
const groups = [{ group_id: 'g1', monitored: true }, { group_id: 'g9', monitored: true }, { group_id: 'g8', monitored: false }];
const last = new Map([['g1', cr(2026, 12, 14, 10)]]);
check('quiet: null before 14 days of history', w.quietGroups(groups, last, cr(2026, 12, 10, 0), now) === null);
const q = w.quietGroups(groups, last, cr(2026, 11, 20, 0), now);
check('quiet: only the monitored group with no client message', q && q.length === 1 && q[0].group.group_id === 'g9');

// ── client voice ──
const vmsgs = [
  msg('g2', cr(2026, 12, 15, 9), { text: 'Estoy pensando en pausar el servicio, no veo resultados todavía' }),
  msg('g6', cr(2026, 12, 15, 9), { sender_name: 'Didier', text: 'Excelente, ya tuve dos reuniones de LinkedIn esta semana' }),
  msg('g6', cr(2026, 12, 15, 10), { from_me: true, sender_id: 'me', text: 'Texto del equipo que no debe ir' }),
];
const vin = w.buildVoiceInput(vmsgs, team, groupsById, clientNames);
check('voice input: team text left out', !vin.text.includes('Texto del equipo'));
check('voice input: grouped by client heading', vin.text.includes('### Acme SA') && vin.text.includes('### Didier Alcocer'));
check('voice input: no sender ids', !/@c\.us/.test(vin.text));
const raw = {
  complaints: [
    { client: 'Acme SA', summary: 'Piensa pausar por falta de resultados.', quote: 'pensando en pausar el servicio' },
    { client: 'Acme SA', summary: 'Inventado.', quote: 'quiero cancelar ya mismo' },
  ],
  questions: [], requests: [],
  praise: [{ client: 'Didier Alcocer - Inverlife', summary: 'Dos reuniones esta semana.', quote: 'ya tuve dos reuniones de LinkedIn' }],
};
const v = w.validateVoice(raw, vin.text);
check('voice: real quotes kept', v.voice.complaints.length === 1 && v.voice.praise.length === 1);
check('voice: invented quote dropped', v.dropped === 1);
check('voice: junk JSON is null', w.validateVoice(w.parseJsonObject('not json'), vin.text) === null);

const weekly = w.formatWeekly({ since, until, times: t2, unansweredCount: items.length, quiet: null, groupsById, clientNames, voice: v.voice, voiceNote: null, groupCount: 52, messageCount: msgs.length });
check('weekly: contract passes', w.checkWeeklyPost(weekly).length === 0, w.checkWeeklyPost(weekly).join('; '));
check('weekly: warmup line shown', weekly.includes('Aún sin datos suficientes'));
check('weekly: quote shown', weekly.includes('"pensando en pausar el servicio"'));
check('weekly: contract catches a missing section', w.checkWeeklyPost(weekly.replace('*Voz del cliente*', '')).length > 0);
const noVoice = w.formatWeekly({ since, until, times: t8, unansweredCount: 0, quiet: [], groupsById, clientNames, voice: null, voiceNote: 'No se pudo leer esta semana.', groupCount: 52, messageCount: 0 });
check('weekly: without voice still passes', w.checkWeeklyPost(noVoice).length === 0);
check('weekly: nothing forbidden', !/undefined|NaN|[—–]/.test(weekly + noVoice));

// ── health watch ──
const T = Date.parse('2026-12-16T14:00:00Z');
check('health: fresh ready = ok', h.classifyWaHeartbeat({ data: [{ at: new Date(T - 60e3).toISOString(), state: 'ready' }], now: T }).kind === 'ok');
check('health: 20 min old = down', h.classifyWaHeartbeat({ data: [{ at: new Date(T - 20 * 60e3).toISOString(), state: 'ready' }], now: T }).kind === 'down');
check('health: not ready = down', h.classifyWaHeartbeat({ data: [{ at: new Date(T).toISOString(), state: 'qr' }], now: T }).kind === 'down');
check('health: read error = blind', h.classifyWaHeartbeat({ error: { message: 'permission denied' }, now: T }).kind === 'blind');
let st = h.newWaWatchState(); const down = { kind: 'down', reason: 'x' };
let r1 = h.stepWaWatch(st, down, T); let r2 = h.stepWaWatch(r1.state, down, T); let r3 = h.stepWaWatch(r2.state, down, T);
check('health: alerts on the third poll only', r1.posts.length === 0 && r2.posts.length === 0 && r3.posts.length === 1);
const r4 = h.stepWaWatch(r3.state, down, T + 60e3);
check('health: no repeat inside 6 h', r4.posts.length === 0);
const r5 = h.stepWaWatch(r4.state, { kind: 'ok' }, T + 120e3);
check('health: one recovery line', r5.posts.length === 1 && /back/.test(r5.posts[0]));
check('health: no em dash in alert text', !/[—–]/.test(r3.posts[0] + r5.posts[0]));

if (failures) { console.error(`\n${failures} failure(s)`); process.exit(1); }
console.log('\nall wa report checks passed');
