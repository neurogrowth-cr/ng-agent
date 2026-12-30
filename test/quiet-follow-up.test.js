// Rules test for the went-quiet follow-up.  Run:  node test/quiet-follow-up.test.js
// Every name, phone and email is made up (public repo).
const q = require('../lib/quietFollowUp');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const H = 36e5, DAY = 24 * H;
// Wednesday 2026-12-16 11:00 CR (17:00 UTC)
const NOW = Date.parse('2026-12-16T17:00:00.000Z');
const iso = (t) => new Date(t).toISOString();
const STRIKE_1 = '92245916-0622-4f46-aabc-6091b8af5fc0';
const BOOKED = 'dc1fba03-abeb-4b47-9d29-6c308002b6c1';

// ── screen ──
const convo = (over = {}) => ({
  phone: '+50600000000', email: 'lead@example.test', tags: [], lastMessageDirection: 'outbound',
  lastInboundWhatsappMessageDate: NOW - 4 * DAY, lastManualMessageDate: NOW - 3 * DAY,
  opportunities: [{ pipelineId: 'KH1IQuaN8aNB1lfRpvP4', status: 'open', pipelineStageId: STRIKE_1 }], ...over,
});
check('screen: warm lead quiet after our answer is kept', q.screen(convo(), NOW).keep, true);
check('screen: stop tag', q.screen(convo({ tags: ['Guardian-Off'] }), NOW).reason, 'tag:guardian-off');
check('screen: campaign closed tag', q.screen(convo({ tags: ['reactivacion-cerrada'] }), NOW).reason, 'tag:reactivacion-cerrada');
check('screen: no phone', q.screen(convo({ phone: '' }), NOW).reason, 'no_phone');
check('screen: client email', q.screen(convo(), NOW, { clientEmails: new Set(['lead@example.test']) }).reason, 'client');
check('screen: never wrote on WhatsApp', q.screen(convo({ lastInboundWhatsappMessageDate: null }), NOW).reason, 'never_wrote');
check('screen: window still open (free text possible)', q.screen(convo({ lastInboundWhatsappMessageDate: NOW - 5 * H }), NOW).reason, 'window_open');
check('screen: older than 45 days', q.screen(convo({ lastInboundWhatsappMessageDate: NOW - 50 * DAY }), NOW).reason, 'too_old');
check('screen: lastManualMessageDate is the lead\'s, never a filter', q.screen(convo({ lastManualMessageDate: NOW - 4 * DAY }), NOW).keep, true);
check('screen: lead spoke last is the guardian\'s', q.screen(convo({ lastMessageDirection: 'inbound' }), NOW).reason, 'lead_spoke_last');
check('screen: booked card', q.screen(convo({ opportunities: [{ pipelineId: 'KH1IQuaN8aNB1lfRpvP4', status: 'open', pipelineStageId: BOOKED }] }), NOW).reason, 'booked_or_later');
check('screen: Hot Strike is Sebastián\'s', q.screen(convo({ opportunities: [{ pipelineId: 'KH1IQuaN8aNB1lfRpvP4', status: 'open', pipelineStageId: q.HOT_STRIKE_STAGE }] }), NOW).reason, 'hot_strike');
check('screen: Hot Strike wins over a second card in a strike stage', q.screen(convo({ opportunities: [{ pipelineId: 'KH1IQuaN8aNB1lfRpvP4', status: 'open', pipelineStageId: '92245916-0622-4f46-aabc-6091b8af5fc0' }, { pipelineId: 'KH1IQuaN8aNB1lfRpvP4', status: 'open', pipelineStageId: q.HOT_STRIKE_STAGE }] }), NOW).reason, 'hot_strike');
check('screen: no sales card is still kept', q.screen(convo({ opportunities: [] }), NOW).keep, true);

// ── threadState ──
const msg = (direction, t, over = {}) => ({ id: `m${t}`, messageType: 'TYPE_WHATSAPP', direction, dateAdded: iso(t), source: direction === 'outbound' ? 'app' : undefined, body: 'x', ...over });
const thread = [
  msg('outbound', NOW - 10 * DAY, { source: 'workflow', body: 'plantilla' }),
  msg('inbound', NOW - 4 * DAY, { body: 'Sí me interesa, cuánto cuesta?' }),
  msg('outbound', NOW - 3 * DAY, { body: 'Claro, a qué se dedica?' }),
];
const st = q.threadState(thread);
check('state: lead wrote, we answered, lead quiet', [st.leadWrote, st.leadSpokeLast, st.answeredByPerson], [true, false, true]);
check('state: anchor is our last human message', st.lastHumanAt, NOW - 3 * DAY);
check('state: lead texts kept', st.leadTexts, ['Sí me interesa, cuánto cuesta?']);
check('state: failed send is not an answer', q.threadState([thread[0], thread[1], msg('outbound', NOW - 3 * DAY, { status: 'failed' })]).leadSpokeLast, true);
check('state: workflow answer is not a person', q.threadState([thread[1], msg('outbound', NOW - 3 * DAY, { source: 'workflow' })]).answeredByPerson, false);
check('state: other channels ignored', q.threadState([msg('inbound', NOW - DAY, { messageType: 'TYPE_INSTAGRAM' })]).leadWrote, false);

// ── interest parsing ──
check('interest: parses', q.parseInterest('ok {"interesado": true, "pregunto_precio": true}'), { interested: true, askedPrice: true });
check('interest: missing field is null', q.parseInterest('{"pregunto_precio": true}'), null);
check('interest: junk is null', q.parseInterest('no sé'), null);
check('interest: reasoning first, JSON last', q.parseInterest('Analizo {mensaje 1}: pide info.\n{"interesado": true, "pregunto_precio": false}'), { interested: true, askedPrice: false });
check('interest prompt carries the lead text', q.buildInterestPrompt(['Hola, cuánto cuesta']).includes('1. Hola, cuánto cuesta'), true);

// ── decide / steps ──
check('decide: new turn needs a read', q.decide({ state: st, record: null, now: NOW }).action, 'classify');
const rec = q.newRecord(st, { interested: true, askedPrice: true });
check('record: anchored on our last message, step 0', [rec.anchorAt, rec.step, rec.inboundId], [NOW - 3 * DAY, 0, st.lastInboundId]);
check('decide: day 3 after our message, step 1 due (horarios)', q.decide({ state: st, record: rec, now: NOW }).step, { index: 0, name: 'horarios', needsSlots: true });
check('decide: not interested is left alone', q.decide({ state: st, record: { ...rec, interested: false }, now: NOW }).reason, 'not_interested');
const early = q.newRecord({ ...st, lastHumanAt: NOW - DAY }, { interested: true });
check('decide: one day after our message is not due', q.decide({ state: { ...st, lastHumanAt: NOW - DAY }, record: early, now: NOW }).reason, 'not_due');
// step 2 at anchor + 5 days
const r1 = q.afterSend(rec, { index: 0 }, NOW);
const st1 = { ...st }; // the template is automated, so lastHumanAt does not move
check('decide: step 2 not due at day 4', q.decide({ state: st1, record: r1, now: NOW + DAY }).reason, 'not_due');
check('decide: step 2 at day 5 is inversion when they asked the price', q.decide({ state: st1, record: r1, now: NOW + 2 * DAY }).step.name, 'inversion');
check('decide: step 2 is caso otherwise', q.decide({ state: st1, record: { ...r1, askedPrice: false }, now: NOW + 2 * DAY }).step.name, 'caso');
const r2 = q.afterSend(r1, { index: 1 }, NOW + 2 * DAY);
check('decide: step 3 at day 10 is cierre, no slots', q.decide({ state: st1, record: r2, now: NOW + 7 * DAY }).step, { index: 2, name: 'cierre', needsSlots: false });
const r3 = q.afterSend(r2, { index: 2 }, NOW + 7 * DAY);
check('decide: after cierre the sequence is over', q.decide({ state: st1, record: r3, now: NOW + 20 * DAY }).action, 'done');
// a person writing mid-sequence pushes the next step two days past it
const stHuman = { ...st, lastHumanAt: NOW + 1.5 * DAY };
check('decide: a person wrote mid-sequence, next step waits 2 days after it', q.decide({ state: stHuman, record: r1, now: NOW + 2 * DAY }).reason, 'not_due');
check('decide: ...and goes after', q.decide({ state: stHuman, record: r1, now: NOW + 3.6 * DAY }).action, 'send');
// the lead writes again: not quiet any more
check('decide: lead spoke last stops it', q.decide({ state: { ...st, leadSpokeLast: true }, record: r1, now: NOW + 2 * DAY }).reason, 'lead_spoke_last');
// the lead wrote, we answered, quiet again: a new turn, read again
check('decide: new lead turn resets', q.decide({ state: { ...st, lastInboundId: 'newer' }, record: r2, now: NOW + 9 * DAY }).action, 'classify');
check('decide: window open skips', q.decide({ state: { ...st, lastInboundAt: NOW - 3 * H }, record: rec, now: NOW }).reason, 'window_open');

// ── send window (CR) ──
check('window: Wednesday 11:00 CR', q.inSendWindow(NOW), true);
check('window: Wednesday 19:00 CR', q.inSendWindow(Date.parse('2026-12-17T01:00:00.000Z')), false);
check('window: Wednesday 08:59 CR', q.inSendWindow(Date.parse('2026-12-16T14:59:00.000Z')), false);
check('window: Saturday 11:00 CR', q.inSendWindow(Date.parse('2026-12-19T17:00:00.000Z')), false);

// ── fields ──
check('fields: horarios writes step + two slots', q.fieldUpdates({ name: 'horarios', needsSlots: true }, ['mañana jueves a las 10:00 am', 'el viernes a las 3:00 pm']), [
  { id: q.CONFIG.fields.step, field_value: 'horarios' },
  { id: q.CONFIG.fields.slot1, field_value: 'mañana jueves a las 10:00 am' },
  { id: q.CONFIG.fields.slot2, field_value: 'el viernes a las 3:00 pm' },
]);
check('fields: cierre writes only the step', q.fieldUpdates({ name: 'cierre', needsSlots: false }), [{ id: q.CONFIG.fields.step, field_value: 'cierre' }]);
check('key', q.knowledgeKey('abc'), 'quiet-followup:abc');
check('summary: shadow', q.summaryLine({ mode: 'shadow', candidates: 9, classified: 4, sent: { horarios: 2, caso: 1 } }), 'Seguimiento en silencio: 9 candidatos, 4 leídos, 3 se enviarían (shadow) (horarios 2, caso 1).');

if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
console.log('\nall checks passed');
