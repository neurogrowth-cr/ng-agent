// Rules test for the pipeline guardian, phase A.  Run:  node test/pipeline-guardian.test.js
// Spec: tasks/specs/pipeline-guardian-phase-a.md (sections 3.1, 3.2, 4a, 4b, 7).
//
// lib/pipelineGuardian.js is pure, so it is required directly. Messages have the
// GHL v2 conversation-message shape; every name and number is made up (public repo).
const pg = require('../lib/pipelineGuardian');
const hr = require('../lib/hotReplies');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const MIN = 60e3, H = 60 * MIN, DAY = 24 * H;
const cr = (iso) => Date.parse(`${iso}-06:00`);
const NOW = cr('2026-11-04T10:00:00'); // a Wednesday, 10:00 CR
const at = (msAgo) => new Date(NOW - msAgo).toISOString();
let seq = 0;
const inMsg = (msAgo, body, type = 'TYPE_WHATSAPP') => ({ id: `m${++seq}`, direction: 'inbound', messageType: type, body, dateAdded: at(msAgo), userId: '' });
const outMsg = (msAgo, body, type = 'TYPE_WHATSAPP', extra = {}) => ({ id: `m${++seq}`, direction: 'outbound', messageType: type, body, dateAdded: at(msAgo), source: 'app', userId: '', ...extra });
const wf = (msAgo, body, type = 'TYPE_WHATSAPP') => outMsg(msAgo, body, type, { source: 'workflow', userId: 'SETTER1' });
const stageRow = (msAgo) => ({ id: `m${++seq}`, direction: 'outbound', messageType: 'TYPE_ACTIVITY_OPPORTUNITY', body: 'Opportunity updated', dateAdded: at(msAgo), source: 'app' });

const S = pg.STAGES;
const opp = (stage, over = {}) => ({ id: 'opp1', pipelineId: pg.SALES_PIPELINE_ID, pipelineStageId: stage, status: 'open', ...over });
const convo = (over = {}) => ({
  id: 'c1', contactId: 'ct1', contactName: 'Mariana Solís', lastMessageDirection: 'inbound', lastMessageType: 'TYPE_WHATSAPP',
  lastMessageDate: NOW - 10 * MIN, tags: [], email: 'mariana@example.test', phone: '+50600000000',
  opportunities: [opp(S.INITIAL_CONTACT)], ...over,
});

// ── screen ──
const CLIENTS = new Set(['cliente@example.test']);
check('open card in Initial Contact is kept', pg.guardianScreen(convo(), { now: NOW, clientEmails: CLIENTS }), { keep: true, reason: null });
check('guardian-off tag wins', pg.guardianScreen(convo({ tags: ['Guardian-Off'] }), { now: NOW, clientEmails: CLIENTS }).reason, 'guardian_off');
check('personal tag skips', pg.guardianScreen(convo({ tags: ['personal'] }), { now: NOW, clientEmails: CLIENTS }).reason, 'personal');
check('client email skips', pg.guardianScreen(convo({ email: 'Cliente@example.test' }), { now: NOW, clientEmails: CLIENTS }).reason, 'client');
check('Call Booked skips', pg.guardianScreen(convo({ opportunities: [opp(S.CALL_BOOKED)] }), { now: NOW, clientEmails: CLIENTS }).reason, 'call_booked_or_later');
check('lost card skips', pg.guardianScreen(convo({ opportunities: [opp(S.STRIKE_1, { status: 'lost' })] }), { now: NOW, clientEmails: CLIENTS }).reason, 'lost');
check('no sales card skips', pg.guardianScreen(convo({ opportunities: [] }), { now: NOW, clientEmails: CLIENTS }).reason, 'no_sales_card');
check('webinar registrant without a card skips', pg.guardianScreen(convo({ tags: ['webinar 2026-10-27'], opportunities: [] }), { now: NOW, clientEmails: CLIENTS }).reason, 'webinar');
check('ig guide held skips', pg.guardianScreen(convo(), { now: NOW, clientEmails: CLIENTS, igHeld: new Set(['c1']) }).reason, 'ig_guide_held');
check('silent lead (team spoke last, 5 days ago) is still kept', pg.guardianScreen(convo({ lastMessageDirection: 'outbound', lastMessageDate: NOW - 5 * DAY }), { now: NOW, clientEmails: CLIENTS }).keep, true);
// Ron, 2026-12-30: Hot Strike is Sebastián's, hand picked for real signal. Max stays out.
check('Hot Strike is out of the population', pg.guardianScreen(convo({ opportunities: [opp(S.HOT_STRIKE)] }), { now: NOW, clientEmails: CLIENTS }).reason, 'hot_strike');
check('Hot Strike wins over a second card in a strike stage', pg.guardianScreen(convo({ opportunities: [opp(S.STRIKE_1), opp(S.HOT_STRIKE)] }), { now: NOW, clientEmails: CLIENTS }).reason, 'hot_strike');
check('a closed Hot Strike card does not hold the lead', pg.guardianScreen(convo({ opportunities: [opp(S.STRIKE_1), { ...opp(S.HOT_STRIKE), status: 'lost' }] }), { now: NOW, clientEmails: CLIENTS }).keep, true);
check('Hot Strike is not a guardian stage', pg.GUARDIAN_STAGE_IDS.includes(S.HOT_STRIKE), false);
check('inHotStrike reads the cards the send path gets (id and stage only)', pg.inHotStrike([{ id: 'o1', pipelineStageId: S.HOT_STRIKE }]), true);
check('inHotStrike: no card, no hold', pg.inHotStrike([{ id: 'o1', pipelineStageId: S.STRIKE_2 }]) || pg.inHotStrike(null), false);
check('an SMS inbound is another channel', pg.guardianScreen(convo({ lastMessageType: 'TYPE_SMS' }), { now: NOW, clientEmails: CLIENTS }).reason, 'other_channel');

// ── window rules per channel ──
check('Instagram 23h59 kept', pg.windowState({ channel: 'instagram', lastInboundAt: NOW - (23 * H + 59 * MIN) }, NOW).open, true);
check('Instagram 24h01 skipped', pg.windowState({ channel: 'instagram', lastInboundAt: NOW - (24 * H + 1 * MIN) }, NOW).open, false);
check('WhatsApp 24h01 skipped (templates are a later step)', pg.windowState({ channel: 'TYPE_WHATSAPP', lastInboundAt: NOW - (24 * H + 1 * MIN) }, NOW).open, false);
check('email always open', pg.windowState({ channel: 'email', lastInboundAt: NOW - 30 * DAY }, NOW), { channel: 'email', open: true, closesAt: null, remainingMs: null });
check('Messenger with no inbound ever has no window', pg.windowState({ channel: 'facebook', lastInboundAt: null }, NOW).reason, 'no_inbound');
check('window closesAt is lead message + 24h', pg.windowState({ channel: 'whatsapp', lastInboundAt: NOW - H }, NOW).closesAt, NOW - H + 24 * H);

// ── cadence ──
check('strike 1 not due at 23h', pg.strikeStep(NOW - 23 * H, 0, NOW), null);
check('strike 1 due at 1 day', pg.strikeStep(NOW - DAY, 0, NOW), 'strike_1');
check('strike 2 waits 2 days after strike 1', [pg.strikeStep(NOW - 1.5 * DAY, 1, NOW), pg.strikeStep(NOW - 2 * DAY, 1, NOW)], [null, 'strike_2']);
check('strike 3 at 3 days, strike 4 at 4, strike 5 at 7', [pg.strikeStep(NOW - 3 * DAY, 2, NOW), pg.strikeStep(NOW - 4 * DAY, 3, NOW), pg.strikeStep(NOW - 6 * DAY, 4, NOW), pg.strikeStep(NOW - 7 * DAY, 4, NOW)], ['strike_3', 'strike_4', null, 'strike_5']);
check('re-nurture 1 at 60 days after strike 5', [pg.strikeStep(NOW - 59 * DAY, 5, NOW), pg.strikeStep(NOW - 60 * DAY, 5, NOW)], [null, 'renurture_1']);
check('re-nurture 2 at 75 days (15 after re-nurture 1)', [pg.strikeStep(NOW - 14 * DAY, 6, NOW), pg.strikeStep(NOW - 15 * DAY, 6, NOW)], [null, 'renurture_2']);
check('sequence ends after re-nurture 2', pg.strikeStep(NOW - 400 * DAY, 7, NOW), null);
check('no last message, nothing due', pg.strikeStep(null, 0, NOW), null);

// cadence from a real-shaped thread: workflow first message, lead replied, our answer, then two chases
const realThread = [
  wf(9 * DAY, 'Hola, gracias por escribirnos. Para responderle con algo útil...'),
  inMsg(9 * DAY - 10 * MIN, 'Hola, me interesa saber más'),
  outMsg(9 * DAY - 40 * MIN, 'Con gusto. A quién le vende, empresas o personas?'),
  stageRow(9 * DAY - 39 * MIN),
  outMsg(7 * DAY, 'Le escribo de nuevo, seguimos aquí por si quiere retomar.'),
  outMsg(4 * DAY, 'Y hoy cómo le llegan los clientes?', 'TYPE_WHATSAPP', { userId: 'SETTER1' }),
];
const ts = pg.threadState(realThread, { isAutomatedBody: (b) => /para responderle con algo útil/i.test(b) });
check('thread state: team spoke last, two strikes sent since the lead wrote', [ts.leadSpokeLast, ts.strikesSent, ts.outboundSinceInbound, ts.channel], [false, 2, 3, 'whatsapp']);
check('thread state: last outbound is the newest chase', ts.lastOutboundAt, NOW - 4 * DAY);
check('cadence from the thread: strike 3 is due (4 days since strike 2)', pg.strikeStep(ts.lastOutboundAt, ts.strikesSent, NOW), 'strike_3');
const neverReplied = [wf(2 * DAY, 'Hola, bienvenido.')];
const ts2 = pg.threadState(neverReplied, { isAutomatedBody: () => false });
check('a workflow first message starts the clock but is not a strike', [ts2.strikesSent, ts2.lastOutboundAt, ts2.lastInboundAt], [0, NOW - 2 * DAY, null]);
check('lead spoke last reads as waiting', pg.threadState([outMsg(2 * H, 'Hola'), inMsg(H, 'Buenas')]).leadSpokeLast, true);
check('activity rows never count as messages', pg.threadState([inMsg(H, 'Buenas'), stageRow(50 * MIN)]).leadSpokeLast, true);

// ── decision table (3.1) ──
const analysisFor = (msgs) => hr.analyzeThread(msgs, { isAutomatedBody: () => false });
const waiting = analysisFor([outMsg(2 * H, 'Hola, a quién le vende?'), inMsg(30 * MIN, 'Vendo consultoría a empresas, me interesa')]);
const base = { analysis: waiting, verdict: 'normal', signals: {}, thread: null, contact: { email: 'x@example.test', phone: '+506' }, stageId: S.INITIAL_CONTACT, now: NOW };
const dec = (over) => pg.decideAction({ ...base, ...over });
const kindStep = (d) => [d.kind, d.step, d.reason, d.channel];

check('row 1: interested → draft reply', kindStep(dec({ intent: 'interested' })), ['reply', 'reply', 'interested', 'whatsapp']);
check('row 1: wants_info → reply', dec({ intent: 'wants_info' }).kind, 'reply');
check('row 1: referral → reply', dec({ intent: 'referral' }).kind, 'reply');
check('row 1: positive_not_ready → reply', dec({ intent: 'positive_not_ready' }).kind, 'reply');
check('row 1: question inside the FAQ → reply', dec({ intent: 'question', signals: { faqCovered: true } }).kind, 'reply');
const callAsk = analysisFor([outMsg(2 * H, 'Hola'), inMsg(30 * MIN, 'Sí, llámeme mañana a las 3 por favor')]);
check('row 2: call request → signal, no draft', kindStep(dec({ analysis: callAsk, intent: 'interested' })), ['signal', 'signal', 'call_request', 'whatsapp']);
const phoneShare = analysisFor([outMsg(2 * H, 'Hola'), inMsg(30 * MIN, 'Mi número es 8888 1234, escríbame ahí')]);
check('row 2: shares a phone → signal', dec({ analysis: phoneShare, intent: 'interested' }).reason, 'call_request');
check('row 2: classifier call_request flag → signal', dec({ intent: 'interested', signals: { callRequest: true } }).reason, 'call_request');
check('row 3: question outside the FAQ → signal with suggestion', kindStep(dec({ intent: 'question', signals: { faqCovered: false } })), ['signal', 'signal', 'outside_faq', 'whatsapp']);
check('row 3: objection_budget → signal', dec({ intent: 'objection_budget' }).reason, 'objection');
check('row 3: objection_timing → signal', dec({ intent: 'objection_timing' }).kind, 'signal');
check('row 3: competitor_mention → signal', dec({ intent: 'competitor_mention' }).kind, 'signal');
check('row 4: hot verdict → signal', kindStep(dec({ intent: 'interested', verdict: 'hot' })), ['signal', 'signal', 'hot', 'whatsapp']);
check('hot question the FAQ answers → reply draft, not a blank signal', kindStep(dec({ intent: 'question', verdict: 'hot', signals: { faqCovered: true } })).slice(0, 3), ['reply', 'reply', 'question']);
check('hot wants_info the FAQ answers → reply draft', dec({ intent: 'wants_info', verdict: 'hot', signals: { faqCovered: true } }).kind, 'reply');
check('hot question outside the FAQ is still a signal', dec({ intent: 'question', verdict: 'hot', signals: { faqCovered: false } }).reason, 'hot');
check('hot interest that is not a question is still a signal', dec({ intent: 'interested', verdict: 'hot', signals: { faqCovered: true } }).reason, 'hot');
check('noise (business auto-reply, thanks) → no card', kindStep(dec({ intent: 'objection_relevance', verdict: 'noise' })).slice(0, 3), ['skip', 'reply', 'noise']);
check('a call request beats noise', dec({ analysis: callAsk, intent: 'interested', verdict: 'noise' }).reason, 'call_request');
check('a stop beats noise', dec({ intent: 'unsubscribe', verdict: 'noise' }).kind, 'stop');
for (const i of ['unsubscribe', 'angry', 'already_client']) check(`row 5: ${i} → stop, Ron not paged`, kindStep(dec({ intent: i })).concat([dec({ intent: i }).ron]), ['stop', 'stop', i, 'whatsapp', false]);
for (const i of ['legal_risk', 'sensitive']) check(`row 5: ${i} → stop and DM Ron`, [dec({ intent: i }).kind, dec({ intent: i }).ron], ['stop', true]);
check('stop beats a call request', dec({ analysis: callAsk, intent: 'angry' }).kind, 'stop');
const silent = { analysis: null, thread: ts, intent: null, verdict: null };
check('row 6: silent 4 days after strike 2 → strike 3 on WhatsApp? no: window closed, email exists → email', kindStep(dec(silent)), ['strike', 'strike_3', 'silence', 'email']);
check('row 6: window closed and no email → skipped window_closed', kindStep(dec({ ...silent, contact: { email: '', phone: '+506' } })), ['skip', 'strike_3', 'window_closed', 'whatsapp']);
const freshSilent = pg.threadState([inMsg(26 * H, 'Hola'), outMsg(25 * H, 'Hola, a quién le vende?')]);
check('row 6: lead wrote 26h ago, our answer 25h ago: strike 1 due, window closed → email', kindStep(dec({ ...silent, thread: freshSilent })), ['strike', 'strike_1', 'silence', 'email']);
const insideWindow = pg.threadState([inMsg(23 * H, 'Hola'), outMsg(25 * H, 'Hola'), outMsg(24.5 * H, 'Sigue ahí?')]);
check('row 6: lead spoke last is not a strike', dec({ ...silent, thread: insideWindow }).reason, 'lead_waiting_unanalyzed');
const igSilent = pg.threadState([inMsg(30 * H, 'Hola', 'TYPE_INSTAGRAM'), outMsg(29 * H, 'Hola, a quién le vende?', 'TYPE_INSTAGRAM')]);
check('row 6: Instagram strike with closed window and no email → window_closed', kindStep(dec({ ...silent, thread: igSilent, contact: {} })), ['skip', 'strike_1', 'window_closed', 'instagram']);
check('row 6: not due yet → skip not_due', dec({ ...silent, thread: pg.threadState([outMsg(2 * H, 'Hola')]) }).reason, 'not_due');
check('row 7: silent after strike 5 → re-nurture 1 at 60 days', dec({ ...silent, thread: { ...ts, strikesSent: 5, lastOutboundAt: NOW - 61 * DAY, lastInboundAt: NOW - 70 * DAY } }).step, 'renurture_1');
check('row 8: unclear → one clarifying question', kindStep(dec({ intent: 'unclear' })), ['reply', 'clarify', 'unclear', 'whatsapp']);
const igWaiting = analysisFor([outMsg(2 * H, 'Hola', 'TYPE_INSTAGRAM'), inMsg(30 * MIN, 'Me interesa', 'TYPE_INSTAGRAM')]);
check('row 9: Instagram lead with no phone and no email → askContact', dec({ analysis: igWaiting, intent: 'interested', contact: {} }).askContact, true);
check('row 9: Instagram lead with a phone → no ask', dec({ analysis: igWaiting, intent: 'interested', contact: { phone: '+506' } }).askContact, false);
// Ron, 2026-12-08: a lead who wrote still waits after Meta's window closes, so it is a signal, not a silent skip.
check('reply window closed, no email → signal window_closed', kindStep(dec({ analysis: analysisFor([inMsg(25 * H, 'Hola, me interesa')]), intent: 'interested', contact: {} })), ['signal', 'signal', 'window_closed', 'whatsapp']);
check('a burst still settling waits', dec({ analysis: analysisFor([inMsg(MIN, 'Hola')]), intent: 'interested' }).reason, 'settling');
check('Hot Strike never gets an action', dec({ intent: 'interested', stageId: S.HOT_STRIKE }).reason, 'hot_strike');
check('Call Booked never gets an action', dec({ intent: 'interested', stageId: S.CALL_BOOKED }).reason, 'call_booked_or_later');

// ── validateDraft (4a) ──
const v = (t) => pg.validateDraft(t);
check('good usted draft passes', v('Con gusto. Para orientarlo mejor, a quién le vende hoy, empresas o personas?'), { ok: true, problems: [] });
check('placeholder fails', v('Hola [Nombre], a quién le vende?').problems.includes('placeholder'), true);
check('{{ fails', v('Hola {{name}}').problems.includes('placeholder'), true);
check('undefined fails', v('Hola undefined, qué vende?').problems.includes('placeholder'), true);
check('tú fails', v('Cuéntame qué vendes y a quién, tú decides.').problems.includes('uses tú'), true);
check('tienes as a whole word fails', v('Si tienes tiempo hablamos.').problems.includes('uses tú'), true);
check('a word containing tienes (mantienes) is not a tú form', v('Lo que usted mantienes hoy, cómo le llegan clientes?').problems.includes('uses tú'), false);
check('em dash fails', v('Perfecto \u2014 a quién le vende?').problems.includes('em dash'), true);
check('foreign URL fails', v('Mire https://example.com/oferta').problems[0].startsWith('unexpected link'), true);
check('approved booking link passes', v(`Aquí puede agendar: ${pg.APPROVED_URLS.booking}`).ok, true);
check('approved guide link passes', v(`Le dejo la guía: ${pg.APPROVED_URLS.guide}`).ok, true);
check('price with $ fails', v('Cuesta $5,000 al mes.').problems.includes('mentions a price'), true);
check('price with USD fails', v('Son 5000 USD por el sistema.').problems.includes('mentions a price'), true);
// Ron, 2026-12-18: no minimum ticket is told to a prospect. The floor passed
// until the default FAQ stopped stating it; an amount now passes only if the
// FAQ in force states it.
check('the old 1,500 floor is a price now', v('Funciona para servicios de 1,500 dólares en adelante.').problems, ['mentions a price']);
check('an amount the FAQ in force states passes', pg.validateDraft('Funciona para servicios de 1,500 dólares en adelante.', { faq: 'Califica desde 1,500 dólares por cliente.' }).ok, true);
check('4 paragraphs fail', v('Uno.\n\nDos.\n\nTres.\n\nCuatro.').problems.includes('4 paragraphs'), true);
check('over 700 chars fails', v('a'.repeat(701)).problems[0].startsWith('too long'), true);
check('empty fails', v('').ok, false);
check('guarantee fails', v('Le garantizo resultados en un mes.').problems.includes('banned word "garantizo"'), true);
check('one closing exclamation is fine', v('Hola Marco, todo bien! A qué se dedica su negocio?').ok, true);
check('opening exclamation fails', v('¡Hola! qué vende?').problems.includes('opening exclamation mark'), true);
check('two exclamations fail', v('Hola! Excelente! Qué vende?').problems.includes('more than one exclamation mark'), true);

// ── card round trip (3.2, 4a) ──
const LINK = 'https://app.gohighlevel.com/v2/location/LOC/contacts/detail/ct1';
const replyCard = pg.formatCard({
  kind: 'reply', step: 'reply', contactName: 'Mariana Solís', channel: 'whatsapp', intent: 'interested',
  leadQuote: 'Vendo consultoría a empresas, me interesa', leadAt: NOW - 30 * MIN, stageName: 'Initial Contact',
  draft: 'Con gusto. Para orientarlo mejor, cuánto cobra por cliente, más o menos?', problems: [],
  closesAt: NOW - 30 * MIN + 24 * H, contactLink: LINK,
}, { now: NOW });
const RL = replyCard.split('\n');
check('reply card header', RL[0], '🛡️ Guardián · Mariana Solís · WhatsApp · interesado');
check('reply card lead line', RL[1], 'Lead (hace 30 min): "Vendo consultoría a empresas, me interesa"');
check('reply card stage and step', RL[2], 'Etapa: Initial Contact · Paso: respuesta');
// Light reply card (Ron, 2026-11-17): no draft in the card, it goes in the thread.
check('reply card says where to answer', RL[3], pg.LIGHT_REPLY_LINE);
check('reply card carries no draft', replyCard.includes('Con gusto. Para orientarlo'), false);
check('reply card expiry is the Meta window in CR time', RL[4], 'Vence: 09:30 CR (ventana de Meta cierra 09:30)');
check('reply card controls', RL[5], '✅ envía la sugerencia del hilo · ❌ descartar · Max le recuerda a los 15 min y a la hora');
check('reply card link', RL[6], `🔗 ${LINK}`);
{
  // A card Max will send himself says so, and how to stop it (2026-12-19).
  const autoCard = pg.formatCard({
    kind: 'reply', step: 'reply', contactName: 'Mariana Solís', channel: 'whatsapp', intent: 'interested',
    leadQuote: 'Vendo consultoría a empresas, me interesa', leadAt: NOW - 30 * MIN, stageName: 'Initial Contact',
    draft: 'Con gusto. Qué vende?', problems: [], closesAt: NOW - 30 * MIN + 24 * H, contactLink: LINK, autoAfterMs: 15 * MIN,
  }, { now: NOW });
  check('reply card Max will send says when and how to stop it', autoCard.split('\n')[5], '✅ envía la sugerencia del hilo · ❌ para que no salga · si nadie contesta, Max la envía a los 15 min');
  check('that card passes validateCard', pg.validateCard(autoCard), { ok: true, problems: [] });
}
check('thread carries the draft', pg.replyDraftThread({ draft: 'Con gusto. Qué vende?', problems: [] }).endsWith('\nCon gusto. Qué vende?'), true);
check('reply card passes validateCard', pg.validateCard(replyCard), { ok: true, problems: [] });

const signalCard = pg.formatCard({
  kind: 'signal', step: 'signal', contactName: 'Diego Araya', channel: 'instagram', intent: 'objection_budget',
  leadQuote: 'Y eso cuánto cuesta? Tengo poco presupuesto', leadAt: NOW - 5 * MIN, stageName: 'New Lead',
  draft: 'El precio depende de su caso y se ve en la llamada. Qué vende y a quién?', problems: [],
  closesAt: NOW - 5 * MIN + 24 * H, ficha: { empresa: 'Araya Consultores', vende_a: 'pymes', dolor: null, urgencia: null }, contactLink: LINK,
}, { now: NOW });
const SL = signalCard.split('\n');
check('signal card header', SL[0], '🛡️ Guardián · Diego Araya · Instagram · objeción de presupuesto');
check('signal card uses Sugerencia', SL[3], 'Sugerencia:');
check('signal card ficha', SL[5], 'Ficha: empresa: Araya Consultores · a quién vende: pymes');
check('signal card booking link', SL[6], `Agendar: ${pg.APPROVED_URLS.booking}`);
check('signal card expires in 15 min', SL[7], 'Vence: 10:15 CR (ventana de Meta cierra 09:55)');
check('signal card passes validateCard', pg.validateCard(signalCard), { ok: true, problems: [] });

const strikeCard = pg.formatCard({
  kind: 'strike', step: 'strike_3', contactName: 'Lucía Mora', channel: 'email', intent: null, leadQuote: 'Hola, me interesa saber más',
  leadAt: NOW - 9 * DAY, stageName: 'Strike 2', draft: 'Le escribo por correo porque por WhatsApp no nos cruzamos.\n\nLe sirve si vemos su caso en una llamada corta esta semana?', problems: [], closesAt: null, contactLink: LINK,
}, { now: NOW });
check('strike card step and no window', [strikeCard.split('\n')[2], strikeCard.includes('(sin ventana)')], ['Etapa: Strike 2 · Paso: strike 3 de 5', true]);
check('strike card intent reads silencio', strikeCard.split('\n')[0].endsWith('· Email · silencio'), true);
check('strike card passes validateCard', pg.validateCard(strikeCard).ok, true);

const invalidCard = pg.formatCard({ kind: 'reply', step: 'reply', contactName: 'X', channel: 'whatsapp', intent: 'interested', leadQuote: 'hola', leadAt: NOW - MIN, stageName: 'New Lead', draft: 'tú', problems: ['uses tú'], closesAt: NOW + H, contactLink: LINK }, { now: NOW });
check('invalid draft: the thread shows the mark, the card still validates', [pg.replyDraftThread({ draft: 'tú', problems: ['uses tú'] }).includes(`${pg.INVALID_DRAFT_MARK} (uses tú)`), pg.validateCard(invalidCard).ok], [true, true]);
check('validateCard red on a missing link', pg.validateCard(replyCard.replace(`🔗 ${LINK}`, '')).problems, ['missing GHL link']);
check('validateCard red on an empty draft', pg.validateCard(strikeCard.replace('Le escribo por correo porque por WhatsApp no nos cruzamos.\n\nLe sirve si vemos su caso en una llamada corta esta semana?', '')).problems.includes('empty draft'), true);
check('strike card says it goes out on its own', strikeCard.includes(pg.AUTO_STRIKE_LINE), true);
check('validateCard red on a signal without Agendar', pg.validateCard(signalCard.replace(SL[6], 'Agendar: ')).problems.includes('signal without Agendar'), true);
check('validateCard red on a placeholder', pg.validateCard(replyCard.replace('Mariana Solís', 'undefined')).problems.includes('placeholder'), true);

// ── digest and verdict line (7) ──
const rows = [
  { status: 'drafted', contact_name: 'Mariana Solís', channel: 'whatsapp', step: 'reply', window_closes_at: new Date(NOW + 2 * H).toISOString() },
  { status: 'signal', contact_name: 'Diego Araya', channel: 'instagram', step: 'signal', window_closes_at: new Date(NOW + 20 * H).toISOString() },
  { status: 'drafted', contact_name: 'Lucía Mora', channel: 'email', step: 'strike_3', window_closes_at: null },
  { status: 'drafted', contact_name: 'Pedro Vega', channel: 'facebook', step: 'strike_1', window_closes_at: new Date(NOW - H).toISOString() },
  { status: 'sent', contact_name: 'Ya enviado', channel: 'whatsapp', step: 'reply', window_closes_at: null },
];
const digest = pg.formatDigest(rows, { now: NOW, stats: { leadsRead: 42, drafts: 6, signals: 2, sent: 4, expired: 1, medianMinutes: 12.4, approvalRate: 0.8 } });
check('digest header counts only waiting rows', digest.split('\n')[0], '🛡️ *Guardián · cierre del día* · 4 tarjeta(s) esperando su ✅');
check('digest groups by expiry', [digest.includes('*VENCEN HOY* (1)'), digest.includes('*VENCEN MAÑANA* (1)'), digest.includes('*SIN VENTANA* (1)'), digest.includes('*VENTANA CERRADA* (1)')], [true, true, true, true]);
check('digest verdict line', digest.split('\n').pop(), '✅ ALL GREEN · guardián: 42 leads leídos, 6 borradores, 2 señales a Sebastián, 4 enviados, 1 vencidos, mediana 12 min, aprobación 80%');
check('issues verdict line', pg.verdictLine({ issues: ['3 corridas fallaron', 'reintento automático ok', 'nada para Ron'] }), '⚠️ ISSUES · 3 corridas fallaron · reintento automático ok · nada para Ron');
check('a quiet day with nothing waiting is no post', pg.formatDigest([], { now: NOW, stats: {} }), '');
check('no em dash anywhere in the digest', /\u2014/.test(digest), false);

// ── watchdog (4b) ──
const warm = { daysActive: 7, runsToday: 52, capStreak: 0, cardsToday: 12, isWeekday: true, inboundToday: 9, approvals: 8, rejections: 1, medianMinutes: 10, unansweredShare: 0.05, sentInShadowOrOff: 0, sentWithoutApproval: 0, divergence: 0, maxDraftsPerRun: 8 };
const levels = (m) => Object.fromEntries(pg.evaluateWatchdog(m).map((r) => [r.metric, r.level]));
check('all green', Object.values(levels(warm)).every((l) => l === 'green'), true);
check('runs 50 yellow, 47 red', [levels({ ...warm, runsToday: 50 }).runs, levels({ ...warm, runsToday: 47 }).runs], ['yellow', 'red']);
check('cap hit 3 runs in a row red', levels({ ...warm, capStreak: 3 }).drafts_cap, 'red');
check('zero cards on a weekday with inbound is red', levels({ ...warm, cardsToday: 0 }).cards, 'red');
check('zero cards on a weekday with no inbound is fine', levels({ ...warm, cardsToday: 0, inboundToday: 0 }).cards, 'green');
check('61 cards red, 45 yellow', [levels({ ...warm, cardsToday: 61 }).cards, levels({ ...warm, cardsToday: 45 }).cards], ['red', 'yellow']);
check('approval 60% yellow, 40% red', [levels({ ...warm, approvals: 6, rejections: 4 }).approval, levels({ ...warm, approvals: 4, rejections: 6 }).approval], ['yellow', 'red']);
check('median 20 yellow, 31 red', [levels({ ...warm, medianMinutes: 20 }).median, levels({ ...warm, medianMinutes: 31 }).median], ['yellow', 'red']);
check('unanswered 20% yellow, 30% red', [levels({ ...warm, unansweredShare: 0.2 }).unanswered, levels({ ...warm, unansweredShare: 0.3 }).unanswered], ['yellow', 'red']);
check('warmup keeps the gated rows green', levels({ ...warm, daysActive: 2, runsToday: 3, cardsToday: 0 }).runs, 'green');
check('zero tolerance ignores warmup', [levels({ ...warm, daysActive: 0, sentInShadowOrOff: 1 }).sent_in_shadow, levels({ ...warm, daysActive: 0, sentWithoutApproval: 1 }).sent_without_approval], ['red', 'red']);
check('divergence 1 yellow, 2 red', [levels({ ...warm, divergence: 1 }).divergence, levels({ ...warm, divergence: 2 }).divergence], ['yellow', 'red']);
const crAt = (hhmm) => Date.parse(`2026-11-10T${hhmm}:00-06:00`);
check('runs due: none before 08:10, 1 at 08:10, 32 at 16:05 (the 16:00 run may still be going), 52 at night', [pg.expectedRuns(crAt('07:30')), pg.expectedRuns(crAt('08:10')), pg.expectedRuns(crAt('16:05')), pg.expectedRuns(crAt('23:00'))], [0, 1, 32, 52]);
check('runs due just after midnight: none (the new day has not opened), not yesterday\'s 52', [pg.expectedRuns(crAt('00:05')), pg.expectedRuns(crAt('00:00')), pg.expectedRuns(crAt('23:59'))], [0, 0, 52]);
check('mid-day runs on schedule are green, not red', levels({ ...warm, runsToday: 33, expectedRuns: 33 }).runs, 'green');
check('mid-day runs: 2 missed yellow, 5 missed red', [levels({ ...warm, runsToday: 31, expectedRuns: 33 }).runs, levels({ ...warm, runsToday: 28, expectedRuns: 33 }).runs], ['yellow', 'red']);
check('overnight message lag counts from 08:00', Math.round(pg.cardLagMinutes(crAt('22:00') - 24 * 3600000, crAt('08:07'))), 7);
check('daytime message lag is the plain gap', Math.round(pg.cardLagMinutes(crAt('10:00'), crAt('10:12'))), 12);
check('median helper', [pg.median([5, 1, 3]), pg.median([1, 2, 3, 4]), pg.median([])], [3, 2.5, null]);

// ── prompts and parsing ──
const prompt = pg.buildDraftPrompt({ action: { kind: 'strike', step: 'strike_5', askContact: true }, thread: 'NOSOTROS: hola', contactName: 'Ana', intentLabel: 'silencio', stageName: 'Strike 3', channel: 'whatsapp' });
check('system prompt carries usted, the playbook and both links', [prompt.system.includes('siempre de usted'), prompt.system.includes('PLAYBOOK'), prompt.system.includes(pg.APPROVED_URLS.booking), prompt.system.includes(pg.APPROVED_URLS.guide)], [true, true, true, true]);
check('user prompt names the step and the move-off-channel ask', [prompt.user.includes('Strike 5 de 5'), prompt.user.includes('pídale su WhatsApp para confirmarle la hora')], [true, true]);
check('no em dash in the prompts', /\u2014/.test(prompt.system + prompt.user), false);
check('draft parse with text around', pg.parseDraft('Aquí va:\n{"draft":"Hola, a quién le vende?","reason_es":"falta el cliente"}'), { ok: true, draft: 'Hola, a quién le vende?', reason_es: 'falta el cliente', known_es: '' });
check('broken draft JSON never throws', pg.parseDraft('nope').ok, false);
const cls = pg.parseClassification('{"verdict":"hot","intent":"question","call_request":false,"faq_covered":true,"reason_es":"pregunta cómo funciona","summary_es":"quiere saber el proceso","ficha":{"empresa":"Vega SA","vende_a":null,"dolor":"","urgencia":"null"}}');
check('classification parses intent, flags and ficha', [cls.verdict, cls.intent, cls.faqCovered, cls.ficha], ['hot', 'question', true, { empresa: 'Vega SA', vende_a: null, dolor: null, urgencia: null }]);
check('unknown intent becomes unclear, bad JSON is normal/unclear', [pg.parseClassification('{"intent":"foo","verdict":"hot"}').intent, pg.parseClassification('x').verdict], ['unclear', 'normal']);
check('classifier prompt lists every intent class', pg.INTENT_CLASSES.every((i) => pg.buildClassifierPrompt({ contactName: 'A', tail: [] }).includes(i)), true);
check('thread for prompt labels the workflow send as automatic', /^\[\d\d\/\d\d\] NOSOTROS \(automático\): Hola, gracias/.test(pg.threadForPrompt(realThread)), true);

// ── send text ──
check('no thread reply sends the draft', pg.pickSendText({ draft: 'Hola', threadReplies: [{ user: 'B', text: 'x', ts: '1' }], approverIds: ['SETTER'] }), { text: 'Hola', edited: false });
check('the approver\'s latest thread reply wins', pg.pickSendText({ draft: 'Hola', threadReplies: [{ user: 'SETTER', text: 'uno', ts: '2' }, { user: 'RON', text: 'dos', ts: '3' }], approverIds: ['SETTER', 'RON'] }), { text: 'dos', edited: true });
check('slack markup is unwrapped', pg.unSlack(`<${pg.APPROVED_URLS.booking}|agende> &amp; listo`), `${pg.APPROVED_URLS.booking} & listo`);

// Silent ordering and the day cap (2026-10-29: the backlog spent the 40-card cap
// by 09:00 and every lead who wrote later in the day was skipped).
{
  const card = (id, daysAgo) => ({ id, lastStageChangeAt: at(daysAgo * DAY) });
  const cards = [card('old-b', 100), card('fresh-2', 3), card('old-a', 70), card('fresh-1', 1), card('old-c', 90)];
  const r1 = pg.orderSilentCards(cards, { now: NOW, cursor: 0, max: 3 });
  check('recent silences come first, newest first, then the backlog', r1.silent.map((c) => c.id), ['fresh-1', 'fresh-2', 'old-a']);
  check('counts recent and backlog', [r1.recent, r1.backlog], [2, 3]);
  const r2 = pg.orderSilentCards(cards, { now: NOW, cursor: r1.cursor, max: 3 });
  check('the backlog rotates by cursor behind the recent ones', r2.silent.map((c) => c.id), ['fresh-1', 'fresh-2', 'old-b']);
  const r3 = pg.orderSilentCards(cards, { now: NOW, cursor: 0, max: 1 });
  check('a full run of recent cards leaves the backlog cursor where it was', [r3.silent.map((c) => c.id), r3.cursor], [['fresh-1'], 0]);
  check('no cards, no reads', pg.orderSilentCards([], { now: NOW, cursor: 5, max: 40 }).silent, []);
  check('a strike counts toward the day cap', pg.countsTowardDayCap('strike_1'), true);
  check('a re-nurture counts toward the day cap', pg.countsTowardDayCap('renurture_2'), true);
  check('a reply never counts toward the day cap', pg.countsTowardDayCap('reply'), false);
  check('a signal never counts toward the day cap', pg.countsTowardDayCap('signal'), false);
  check('a clarify never counts toward the day cap', pg.countsTowardDayCap('clarify'), false);
}

// Voice rules (Ron, 2026-11-10): no opening ¿ or ¡, only the closing sign.
{
  check('parseDraft strips opening marks from the draft', pg.parseDraft('{"draft":"¿A qué se dedica su negocio? ¿Y a quién le vende?","reason_es":"x"}').draft, 'A qué se dedica su negocio? Y a quién le vende?');
  check('validator flags an opening question mark', pg.validateDraft('¿A qué se dedica su negocio?').problems.includes('opening question mark'), true);
  check('a closing question mark alone is fine', pg.validateDraft('A qué se dedica su negocio?').ok, true);
  const p = pg.buildDraftPrompt({ action: { step: 'reply' }, thread: '', contactName: 'Ana', intentLabel: 'pregunta', stageName: 'New Lead', faq: '', channel: 'instagram' });
  check('drafter prompt states the opening-mark rule', /nunca ponga ¿ ni ¡ al inicio/.test(p.system), true);
  check('drafter prompt carries the qualification order', /su negocio es de coaching o servicios/.test(p.system) && /perfil de su cliente ideal/.test(p.system), true);
  check('drafter prompt has no em dash', /—/.test(p.system), false);
}

// Open cards get closed (2026-11-12): phone/GHL answer, deadline, shadow.
{
  const H = 3600 * 1000, now = Date.parse('2026-11-13T18:00:00Z');
  const row = (o) => ({ status: 'drafted', kind: 'reply', mode: 'draft', created_at: '2026-11-13T14:00:00Z', window_closes_at: '2026-11-14T13:00:00Z', ...o });
  const ans = Date.parse('2026-11-13T14:05:00Z');
  check('draft answered from the phone is handled', pg.closeDecision(row(), now, ans).status, 'handled');
  check('handled keeps the answer time', pg.closeDecision(row(), now, ans).approvedAt, ans);
  check('an answer before the card does not count', pg.closeDecision(row(), now, Date.parse('2026-11-13T13:00:00Z')), null);
  check('open draft inside its window stays open', pg.closeDecision(row(), now, null), null);
  check('draft past its Meta window expires', pg.closeDecision(row({ window_closes_at: '2026-11-13T17:00:00Z' }), now, null).status, 'expired');
  check('email strike (no window) expires after 24 h', pg.closeDecision(row({ kind: 'strike', window_closes_at: null, created_at: '2026-11-12T17:00:00Z' }), now, null).status, 'expired');
  check('signal stays open under 72 h', pg.closeDecision(row({ kind: 'signal', status: 'signal', window_closes_at: null, created_at: '2026-11-12T17:00:00Z' }), now, null), null);
  check('signal answered is handled', pg.closeDecision(row({ kind: 'signal', status: 'signal', window_closes_at: null }), now, ans).status, 'handled');
  check('signal closes after 72 h', pg.closeDecision(row({ kind: 'signal', status: 'signal', window_closes_at: null, created_at: new Date(now - 73 * H).toISOString() }), now, null).status, 'expired');
  check('shadow card past deadline is skipped, never expired', pg.closeDecision(row({ mode: 'shadow', window_closes_at: '2026-11-13T17:00:00Z' }), now, null).status, 'skipped');
  check('shadow card answered is not credited', pg.closeDecision(row({ mode: 'shadow' }), now, ans), null);
  check('a sent card is never touched', pg.closeDecision(row({ status: 'sent' }), now, ans), null);
}

// What Max did on his own (Ron, 2026-11-21).
{
  const T = Date.parse('2026-11-20T15:00:00Z');
  const msgs = [{ direction: 'outbound', dateAdded: '2026-11-20T15:00:00Z' }, { direction: 'inbound', dateAdded: '2026-11-20T16:00:00Z' }];
  check('lead answered after Max', pg.leadAnsweredAfter(msgs, T), true);
  check('an older lead message does not count', pg.leadAnsweredAfter(msgs, Date.parse('2026-11-20T17:00:00Z')), false);
  const o = pg.autoOutcomes([
    { kind: 'reply', answered: true, booked: true }, { kind: 'reply', answered: false, booked: false },
    { kind: 'strike', answered: true, booked: false }, { kind: 'strike', answered: false, booked: false }, { kind: 'strike', answered: null, booked: null },
  ]);
  check('replies and follow-ups counted apart', [o.reply.sent, o.reply.answered, o.reply.booked, o.strike.sent, o.strike.judged, o.strike.answered], [2, 1, 1, 3, 2, 1]);
  const lines = pg.formatMaxSections({ outcomes: o, review: { reviewed: 10, redrafts: 2, doubts: 1 } });
  check('caps headers on both sections', [lines.includes('*MAX ENVIÓ SOLO · últimos 7 días*'), lines.includes('*SEGUNDA REVISIÓN · hoy*')], [true, true]);
  check('replies line', lines.includes('• Respuestas: 2, el lead contestó 1 (50%), agendaron llamada 1'), true);
  check('follow-ups line says what was not read', lines.includes('• Seguimientos: 3, el lead contestó 1 (50%), agendaron llamada 0 (1 sin leer)'), true);
  check('second read line', lines.includes('• Revisados 10, reescritos 2, con duda 1 (10%)'), true);
  check('nothing on his own and nothing reviewed is no lines', pg.formatMaxSections({ outcomes: pg.autoOutcomes([]), review: { reviewed: 0 } }), []);
  check('an unreadable week says so', pg.formatMaxSections({ outcomes: null })[1], 'No se pudo leer hoy');
  const d = pg.formatDigest([{ status: 'drafted', contact_name: 'A', channel: 'whatsapp', step: 1, window_closes_at: null, created_at: '2026-11-20T15:00:00Z' }], { now: T, stats: { drafts: 1 }, maxStats: { outcomes: o, review: { reviewed: 3 } } });
  check('digest carries the Max sections before the verdict', d.indexOf('*MAX ENVIÓ SOLO') > 0 && d.indexOf('*MAX ENVIÓ SOLO') < d.indexOf('ALL GREEN'), true);
  check('no em dash in the Max sections', /—/.test(lines.join('\n')), false);
}

// Auto strikes, nudges, unanswered share (Ron, 2026-11-17).
{
  const H = 3600 * 1000, M = 60 * 1000, now = Date.parse('2026-11-18T16:00:00Z');
  const s = (o) => ({ kind: 'strike', status: 'drafted', mode: 'draft', problems: null, last_error: 'revisado', created_at: new Date(now - 1 * H - M).toISOString(), window_closes_at: null, ...o });
  check('untouched strike after 1 h is due', pg.autoSendDue(s(), now), true);
  check('strike under 1 h is not due', pg.autoSendDue(s({ created_at: new Date(now - 50 * M).toISOString() }), now), false);
  check('strike on the run 1 h after the card (59.5 min) is due', pg.autoSendDue(s({ created_at: new Date(now - 59.5 * M).toISOString() }), now), true);
  check('auto strike wait is 1 h (Ron, 2026-11-20)', pg.CONFIG.autoStrikeAfterMs, H);
  check('strike card tells Sebastián 1 h', pg.AUTO_STRIKE_LINE.includes('1 h'), true);
  check('a reply never auto-sends', pg.autoSendDue(s({ kind: 'reply' }), now), false);
  check('a signal never auto-sends', pg.autoSendDue(s({ kind: 'signal', status: 'signal' }), now), false);
  check('an invalid strike never auto-sends', pg.autoSendDue(s({ problems: 'uses tú' }), now), false);
  check('shadow strike never auto-sends', pg.autoSendDue(s({ mode: 'shadow' }), now), false);
  check('window closing in 5 min: no auto-send', pg.autoSendDue(s({ window_closes_at: new Date(now + 5 * M).toISOString() }), now), false);
  check('window open 3 h: auto-send', pg.autoSendDue(s({ window_closes_at: new Date(now + 3 * H).toISOString() }), now), true);
  const r = (ageMin, o) => ({ kind: 'reply', status: 'drafted', mode: 'draft', contact_name: 'Ana', created_at: new Date(now - ageMin * M).toISOString(), ...o });
  check('nudge at 15 min', pg.nudgeDue(r(16), now), 15);
  check('no nudge at 10 min', pg.nudgeDue(r(10), now), null);
  check('no second nudge at 31 min', pg.nudgeDue(r(31), now), null);
  check('nudge at 1 h', pg.nudgeDue(r(62), now), 60);
  check('nudge on the run 15 min after the card (14.5 min)', pg.nudgeDue(r(14.5), now), 15);
  check('no repeat on the run after (29.5 min)', pg.nudgeDue(r(29.5), now), null);
  check('nudge on the run 1 h after the card (59.5 min)', pg.nudgeDue(r(59.5), now), 60);
  check('no repeat on the run after (74.5 min)', pg.nudgeDue(r(74.5), now), null);
  check('signal cards are nudged too', pg.nudgeDue(r(16, { kind: 'signal', status: 'signal' }), now), 15);
  check('strikes are not nudged', pg.nudgeDue(r(16, { kind: 'strike' }), now), null);
  check('nudge text', pg.nudgeText({ contact_name: 'Ana' }, 60), '⏰ Ana sigue esperando respuesta (1 h desde la tarjeta). Contéstele desde su teléfono o GHL.');
  // Daytime clock for the share: 16:00 CR, cards made at 11:00 CR.
  const day = Date.parse('2026-11-18T22:00:00Z');
  const u = (o) => ({ kind: 'reply', mode: 'draft', created_at: new Date(day - 5 * H).toISOString(), ...o });
  const rows = [
    u({ status: 'handled', approved_at: new Date(day - 4.5 * H).toISOString() }),   // 30 min: on time
    u({ status: 'handled', approved_at: new Date(day - 2 * H).toISOString() }),     // 3 h: late
    u({ status: 'expired' }),                                                      // never: late
    u({ status: 'sent', sent_at: new Date(day - 4.9 * H).toISOString() }),         // on time
    u({ status: 'drafted', created_at: new Date(day - 30 * M).toISOString() }),    // too young: not judged
    u({ status: 'rejected' }),                                                     // he chose: not judged
    u({ kind: 'strike', status: 'expired' }),                                      // strikes: not judged
  ];
  check('unanswered share counts leads who wrote and waited over 2 h', pg.unansweredShare(rows, day), 0.5);

  // Open hours, 08:00 to 20:00 CR every day (Ron, 2026-11-18).
  const cr = (iso) => Date.parse(`${iso}-06:00`);
  check('open hours: 19:50 to 08:15 next day is 25 min', pg.openMsBetween(cr('2026-11-17T19:50:00'), cr('2026-11-18T08:15:00')) / M, 25);
  check('open hours: 10:00 to 13:00 is 3 h', pg.openMsBetween(cr('2026-11-18T10:00:00'), cr('2026-11-18T13:00:00')) / H, 3);
  check('open hours: Sunday counts like any day', pg.openMsBetween(cr('2026-11-15T09:00:00'), cr('2026-11-15T12:00:00')) / H, 3);
  check('open hours: overnight only is 0', pg.openMsBetween(cr('2026-11-17T21:00:00'), cr('2026-11-18T07:00:00')), 0);
  check('open hours: two days', pg.openMsBetween(cr('2026-11-16T19:00:00'), cr('2026-11-18T09:00:00')) / H, 1 + 12 + 1);
  const evening = { kind: 'reply', mode: 'draft', contact_id: 'c1', lead_message_at: new Date(cr('2026-11-17T19:45:00')).toISOString(), created_at: new Date(cr('2026-11-17T19:50:00')).toISOString() };
  check('a 19:50 card answered 08:15 is on time', pg.unansweredShare([{ ...evening, status: 'handled', approved_at: new Date(cr('2026-11-18T08:15:00')).toISOString() }], cr('2026-11-18T12:00:00')), 0);
  check('a 19:50 card still open at 09:00 is not judged yet', pg.unansweredShare([{ ...evening, status: 'drafted' }], cr('2026-11-18T09:00:00')), null);
  check('a 19:50 card still open at 10:30 is late', pg.unansweredShare([{ ...evening, status: 'drafted' }], cr('2026-11-18T10:30:00')), 1);
  // One lead message, two cards (WhatsApp, then email 24 h later): counted once.
  const wa = { kind: 'reply', mode: 'draft', contact_id: 'c2', lead_message_at: new Date(cr('2026-11-13T09:35:00')).toISOString(), created_at: new Date(cr('2026-11-13T09:45:00')).toISOString(), status: 'expired' };
  const mail = { ...wa, created_at: new Date(cr('2026-11-14T09:45:00')).toISOString(), status: 'handled', approved_at: new Date(cr('2026-11-14T10:00:00')).toISOString() };
  const other = { kind: 'reply', mode: 'draft', contact_id: 'c3', lead_message_at: new Date(cr('2026-11-14T09:00:00')).toISOString(), created_at: new Date(cr('2026-11-14T09:10:00')).toISOString(), status: 'handled', approved_at: new Date(cr('2026-11-14T09:20:00')).toISOString() };
  check('the email re-card of the same message counts once (and late, from the first card)', pg.unansweredShare([wa, mail, other], cr('2026-11-14T18:00:00')), 0.5);

  // The lead's own WhatsApp Business greeting is not a reply (2026-11-12).
  const t0 = cr('2026-11-12T09:34:56');
  const ours = { direction: 'outbound', dateAdded: new Date(t0).toISOString(), body: 'Hola, sigue buscando clientes?' };
  const greet = (body, gapMs, extra = {}) => ({ waitingCount: 1, quote: body, anchorAt: t0 + gapMs, tail: [ours, { direction: 'inbound', dateAdded: new Date(t0 + gapMs).toISOString(), body }], ...extra });
  check('greeting 8 s after our message is an auto-reply', pg.isBusinessAutoReply(greet('Gracias por comunicarte con Gonzalo, ¿Cómo podemos ayudarte?', 8000)), true);
  check('same words 20 min later are a person', pg.isBusinessAutoReply(greet('Gracias por comunicarte, me interesa', 20 * M)), false);
  check('"mensaje automático" counts at any gap', pg.isBusinessAutoReply(greet('Este es un mensaje automático, le responderemos pronto', 3 * H)), true);
  check('a fast real reply is not an auto-reply', pg.isBusinessAutoReply(greet('Hola buenos dias', 60 * 1000)), false);
  check('auto-reply plus a real message still gets a card', pg.isBusinessAutoReply(greet('Gracias por comunicarte con Gonzalo / Sí me interesa', 8000, { waitingCount: 2 })), false);
  const base = { analysis: { ...greet('Gracias por comunicarte con Gonzalo, ¿Cómo podemos ayudarte?', 8000), newestAt: t0 + 8000, channel: 'TYPE_WHATSAPP' }, intent: 'unclear', verdict: 'normal', thread: {}, contact: {}, now: t0 + H };
  check('decideAction skips the auto-reply', pg.decideAction(base).reason, 'auto_reply');
}

// Human voice, media, calendar, auto replies (Ron, 2026-11-18).
{
  const H = 3600 * 1000, M = 60 * 1000;
  const v2 = (t, channel) => pg.validateDraft(t, { channel });
  check('template phrase is flagged', v2('Gracias por escribir. Qué vende?', 'whatsapp').problems.some((p) => p.startsWith('sounds like a template')), true);
  check('long chat message is flagged', v2('Hola Marco. ' + 'Ayudamos a negocios a conseguir reuniones con quien decide. '.repeat(6) + 'Qué vende?', 'whatsapp').problems.some((p) => p.startsWith('too long for chat')), true);
  check('the qualification list may run longer', v2('Excelente! Para entender mejor su situación y ayudarle de la mejor forma posible, me podría compartir esta información:\n• nicho del servicio\n• el servicio que usted vende\n• precio por venta del servicio\n• perfil de su cliente ideal\nCon esta información puedo revisar su caso y ver si realmente le podemos ayudar con nuestro método.', 'whatsapp').ok, true);
  check('email may run longer than chat', v2('Hola Marco. ' + 'Le escribo por correo porque por WhatsApp no nos cruzamos. '.repeat(5) + 'Qué vende?', 'email').problems.some((p) => p.startsWith('too long for chat')), false);
  const p = pg.buildDraftPrompt({ action: { step: 'reply' }, thread: '', contactName: 'Ana', intentLabel: 'quiere información', stageName: 'New Lead', faq: '', channel: 'whatsapp', slots: ['mañana jueves a las 10:00 am', 'el viernes a las 3:00 pm'] });
  check('slots reach the drafter', p.user.includes('mañana jueves a las 10:00 am · el viernes a las 3:00 pm'), true);
  check('drafter is told never to ask WhatsApp on WhatsApp', /Nunca pida WhatsApp ni correo si el prospecto ya escribe por WhatsApp/.test(p.system), true);
  check('no em dash in the new prompt', /\u2014/.test(p.system + p.user), false);
  // Media goes straight to Sebastián.
  const now = Date.parse('2026-11-19T16:00:00Z');
  const media = { anchorAt: now - 5 * M, newestAt: now - 30 * 1000, channel: 'TYPE_WHATSAPP', quote: '', lastAnswerAt: now - H,
    tail: [{ direction: 'outbound', dateAdded: new Date(now - H).toISOString(), body: 'Hola' }, { direction: 'inbound', dateAdded: new Date(now - 30 * 1000).toISOString(), body: '', attachments: ['https://x/audio.ogg'], messageType: 'TYPE_WHATSAPP' }] };
  const dm = pg.decideAction({ analysis: media, intent: 'unclear', verdict: 'normal', thread: { channel: 'whatsapp' }, now });
  check('a voice note is a signal at once, even while settling', [dm.kind, dm.reason], ['signal', 'media']);
  const text = { ...media, tail: [media.tail[0], { ...media.tail[1], body: 'Hola, info?', attachments: [] }] };
  check('text is not media', pg.waitingHasMedia(text), false);
  // Calendar.
  const nowCal = Date.parse('2026-11-18T21:00:00Z'); // Wed 15:00 CR
  const slotsByDay = { '2026-11-19': { slots: ['2026-11-19T10:00:00-06:00', '2026-11-19T15:00:00-06:00'] }, '2026-11-20': { slots: ['2026-11-20T10:00:00-06:00', '2026-11-20T15:00:00-06:00'] }, traceId: 'x' };
  const two = pg.pickTwoSlots(slotsByDay, nowCal);
  check('two slots: first free, then another day in the other half', two.map((ms) => pg.slotLabel(ms, nowCal)), ['mañana jueves a las 10:00 am', 'el viernes a las 3:00 pm']);
  check('a slot under 3 h out is skipped', pg.pickTwoSlots({ '2026-11-18': { slots: ['2026-11-18T16:00:00-06:00'] } }, nowCal), []);
  check('first name only', [pg.firstName('Marco-vinicio Pérez'), pg.firstName('TATI'), pg.firstName('')], ['Marco', 'Tati', '']);
  const greetedThread = [{ direction: 'outbound', messageType: 'TYPE_WHATSAPP', body: 'Hola Cinthia, me quedé pensando en lo que me contó', dateAdded: new Date(now - 2 * 24 * H).toISOString() }];
  check('a greeting from us in 14 days counts as greeted', pg.alreadyGreeted(greetedThread, now), true);
  check('an old greeting does not', pg.alreadyGreeted([{ ...greetedThread[0], dateAdded: new Date(now - 20 * 24 * H).toISOString() }], now), false);
  check('exclamation on cómo le va is flagged', pg.validateDraft('Hola Marco, cómo le va! Qué vende?').problems.includes('exclamation on a question'), true);
  const pg2 = pg.buildDraftPrompt({ action: { step: 'reply' }, thread: '', contactName: 'Marco-vinicio Pérez', intentLabel: 'x', stageName: '', faq: '', channel: 'whatsapp', greeted: true });
  check('greeted lead: told not to greet, first name given', [pg2.user.includes('NO vuelva a saludar'), pg2.user.includes('llámelo solo "Marco"')], [true, true]);
  // Auto replies (built, off by default).
  const r = (o) => ({ kind: 'reply', status: 'drafted', mode: 'draft', intent: 'wants_info', problems: null, last_error: 'revisado:primera', created_at: new Date(now - 16 * M).toISOString(), window_closes_at: new Date(now + 20 * H).toISOString(), ...o });
  check('wants_info after 15 min is due', pg.autoReplyDue(r(), now), true);
  check('unclear after 15 min is due', pg.autoReplyDue(r({ intent: 'unclear' }), now), true);
  check('under 15 min is not due', pg.autoReplyDue(r({ created_at: new Date(now - 10 * M).toISOString() }), now), false);
  // Ron, 2026-12-19: every reply draft, whatever its intent. The two simple
  // intents are still the scope with allIntents off (GUARDIAN_AUTO_REPLIES_ALL=off).
  check('every reply intent is due after 15 min', ['question', 'interested', 'positive_not_ready', 'referral'].map((intent) => pg.autoReplyDue(r({ intent }), now)), [true, true, true, true]);
  check('with allIntents off only the two simple intents go out', ['question', 'positive_not_ready', 'wants_info', 'unclear'].map((intent) => pg.autoReplyDue(r({ intent }), now, { allIntents: false })), [false, false, true, true]);
  check('a draft that tells the lead he is booked is never auto', ['Perfecto, se lo agendo para el martes a las 10:00.', 'Listo, queda agendada la llamada para mañana.', 'Le confirmo la llamada para el jueves a las 3.'].map((draft) => pg.autoReplyDue(r({ draft }), now)), [false, false, false]);
  check('a draft that proposes two times is still auto', pg.autoReplyDue(r({ draft: 'Con eso ya tengo una idea. Le propongo revisar su caso en una llamada corta: mañana martes a las 10:00 o el miércoles a las 15:00, cuál le queda mejor?' }), now), true);
  check('an invalid draft is never auto', pg.autoReplyDue(r({ problems: 'uses tú' }), now), false);
  check('a signal is never auto', pg.autoReplyDue(r({ kind: 'signal', status: 'signal' }), now), false);
  // Email replies are never sent on Max's own (2026-12-03).
  check('an email reply card is never auto', [pg.autoReplyDue(r({ channel: 'email' }), now), pg.autoReplyWaitMs(r({ channel: 'email' }))], [false, null]);
  check('a WhatsApp reply card is still auto', pg.autoReplyDue(r({ channel: 'whatsapp' }), now), true);
  // Second read and first reply only (Ron, 2026-11-19).
  // Running chats (Ron, 2026-11-24; 15 min like a first reply since 2026-12-19, 1 h before), same gates.
  check('running chat at 16 min is due', pg.autoReplyDue(r({ last_error: 'revisado' }), now), true);
  check('running chat at 10 min is not due yet', pg.autoReplyDue(r({ last_error: 'revisado', created_at: new Date(now - 10 * M).toISOString() }), now), false);
  check('running chat on the run 15 min after the card (14.5 min) is due', pg.autoReplyDue(r({ last_error: 'revisado', created_at: new Date(now - 14.5 * M).toISOString() }), now), true);
  check('running chat with the running switch off is never auto', pg.autoReplyDue(r({ last_error: 'revisado', created_at: new Date(now - 3 * H).toISOString() }), now, { running: false }), false);
  check('running chat Max doubts is never auto', pg.autoReplyDue(r({ last_error: 'duda: no sigue', created_at: new Date(now - 3 * H).toISOString() }), now), false);
  check('running chat, any reply intent, is auto; not with allIntents off', [pg.autoReplyDue(r({ last_error: 'revisado', intent: 'positive_not_ready', created_at: new Date(now - 3 * H).toISOString() }), now), pg.autoReplyDue(r({ last_error: 'revisado', intent: 'positive_not_ready', created_at: new Date(now - 3 * H).toISOString() }), now, { allIntents: false })], [true, false]);
  check('running chat, window closing in 5 min: no auto', pg.autoReplyDue(r({ last_error: 'revisado', created_at: new Date(now - 3 * H).toISOString(), window_closes_at: new Date(now + 5 * M).toISOString() }), now), false);
  check('wait is 15 min for a first reply and for a running chat', [pg.autoReplyWaitMs(r()), pg.autoReplyWaitMs(r({ last_error: 'revisado' }))], [15 * M, 15 * M]);
  // Timers fire on the run they are due, not the one after (card written ~30 s into a run).
  check('first reply on the run 15 min after the card (14.5 min) is due', pg.autoReplyDue(r({ created_at: new Date(now - 14.5 * M).toISOString() }), now), true);
  const runningNudge = pg.nudgeText({ kind: 'reply', contact_name: 'Ana', draft: 'Hola', intent: 'wants_info', status: 'drafted', mode: 'draft', last_error: 'revisado' }, 15, { autoReplies: true });
  check('15 min reminder: Max has sent by then, so it promises nothing later', runningNudge.includes('Si nadie'), false);
  // The card's thread tells Sebastián before Max sends (2026-12-19).
  const autoThread = pg.replyDraftThread({ draft: 'Hola, qué vende?', problems: [] }, { autoAfterMs: pg.autoReplyWaitMs(r()) });
  check('thread says Max sends it in 15 min and how to stop it', autoThread.endsWith('\nSi nadie contesta en 15 min, Max la envía sola (❌ en la tarjeta para que no salga).'), true);
  check('no such line for a draft Max doubts, an email card or with auto replies off', [
    pg.replyDraftThread({ draft: 'Hola', problems: [], doubt: 'no sigue' }, { autoAfterMs: 15 * M }).includes('Max la envía sola'),
    pg.replyDraftThread({ draft: 'Hola', problems: [] }, { autoAfterMs: pg.autoReplyWaitMs(r({ channel: 'email' })) }).includes('Max la envía sola'),
    pg.replyDraftThread({ draft: 'Hola', problems: [] }).includes('Max la envía sola'),
  ], [false, false, false]);
  {
    // The open-cards read must carry `channel`: without it the email rule above
    // never fired in production and one email reply went out on 2026-12-08.
    const SRC_AUTO = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
    const at = SRC_AUTO.indexOf('async function guardianCloseOpenCards');
    check('index: the open-cards read selects channel', /\.select\('[^']*\bintent, channel\b[^']*'\)/.test(SRC_AUTO.slice(at, at + 600)), true);
    check('index: the all-intents switch reaches the auto-reply options', /GUARDIAN_AUTO_REPLY_OPTS = \{ running: GUARDIAN_AUTO_REPLIES_RUNNING, allIntents: GUARDIAN_AUTO_REPLIES_ALL \}/.test(SRC_AUTO), true);
    check('index: the thread is told when Max will send', /replyDraftThread\(\{[^}]*\}, \{ autoAfterMs \}\)/.test(SRC_AUTO), true);
  }
  check('no such line when auto replies are off', pg.nudgeText({ kind: 'reply', contact_name: 'Ana', draft: 'Hola', intent: 'wants_info', status: 'drafted', mode: 'draft', last_error: 'revisado' }, 15).includes('Si nadie'), false);
  check('no such line at the 1 h reminder', pg.nudgeText({ kind: 'reply', contact_name: 'Ana', draft: 'Hola', intent: 'wants_info', status: 'drafted', mode: 'draft', last_error: 'revisado' }, 60, { autoReplies: true }).includes('Si nadie'), false);
  check('a reply Max doubts is never auto', pg.autoReplyDue(r({ last_error: 'duda: pregunta algo que ya contestó' }), now), false);
  check('a reply drafted before the second read is never auto', pg.autoReplyDue(r({ last_error: null }), now), false);
  check('a strike Max doubts never auto-sends', pg.autoSendDue({ kind: 'strike', status: 'drafted', mode: 'draft', problems: null, last_error: 'duda: no sigue', created_at: new Date(now - 3 * H).toISOString() }, now), false);
  check('a strike drafted before the second read never auto-sends', pg.autoSendDue({ kind: 'strike', status: 'drafted', mode: 'draft', problems: null, last_error: null, created_at: new Date(now - 3 * H).toISOString() }, now), false);
}

// Second read: parsing, marks, first reply, full thread.
{
  const ok = pg.parseReview('Listo:\n{"ya_sabemos":"servicios, vende a pymes","repite":false,"malinterpreta":false,"palabra_rara":false,"contexto":false,"confianza":"alta","nota_es":""}');
  check('clean review passes', [ok.parsed, ok.pass, ok.note_es, ok.known_es], [true, true, '', 'servicios, vende a pymes']);
  const rep = pg.parseReview('{"repite":true,"confianza":"alta","nota_es":"ya dijo que sus clientes son empresas"}');
  check('a repeated question fails with the note', [rep.pass, rep.repeats, rep.note_es], [false, true, 'ya dijo que sus clientes son empresas']);
  check('odd word without note gets a default note', pg.parseReview('{"palabra_rara":true,"confianza":"alta"}').note_es, 'hay una palabra rara sin resolver');
  check('medium confidence is a doubt', pg.parseReview('{"confianza":"media"}').pass, false);
  check('missing confidence is low, a doubt', pg.parseReview('{"repite":false}').confidence, 'baja');
  check('broken review JSON is a doubt, never throws', [pg.parseReview('nope').pass, pg.parseReview('nope').note_es], [false, 'no se pudo revisar']);
  check('marks', [pg.reviewMark({ pass: true }, { firstReply: true }), pg.reviewMark({ pass: true }), pg.reviewMark({ pass: false, note_es: 'x' })], ['revisado:primera', 'revisado', 'duda: x']);
  check('reviewPassed / reviewDoubt', [pg.reviewPassed({ last_error: 'revisado:primera' }), pg.reviewPassed({ last_error: 'duda: x' }), pg.reviewDoubt({ last_error: 'duda: x' }), pg.reviewDoubt({ last_error: 'revisado' })], [true, false, 'x', null]);
  const t0 = Date.parse('2026-11-01T15:00:00Z');
  const msg = (i, direction, body, o = {}) => ({ id: `m${i}`, messageType: 'TYPE_WHATSAPP', direction, body, dateAdded: new Date(t0 + i * 60000).toISOString(), ...o });
  check('lead who only got the workflow welcome: first reply', pg.isFirstReply([msg(1, 'outbound', 'Bienvenido', { source: 'workflow' }), msg(2, 'inbound', 'Buenas, más info')]), true);
  check('Sebastián already wrote: not a first reply', pg.isFirstReply([msg(1, 'inbound', 'hola'), msg(2, 'outbound', 'Hola Ana, cómo le va?', { source: 'app' }), msg(3, 'inbound', 'bien')]), false);
  check('template body counts as automated', pg.isFirstReply([msg(1, 'outbound', 'TEMPLATE', { source: 'app' }), msg(2, 'inbound', 'sí')], { isAutomatedBody: (b) => b === 'TEMPLATE' }), true);
  const long = [];
  for (let i = 0; i < 40; i++) long.push(msg(i, i % 2 ? 'outbound' : 'inbound', i === 0 ? 'Mis clientes son empresas de logística' : `mensaje ${i}`, { source: 'app' }));
  check('the drafter now sees the first message of a 40-message chat', pg.threadForPrompt(long).includes('Mis clientes son empresas de logística'), true);
  const rp = pg.buildReviewPrompt({ thread: 'PROSPECTO: Ok te abuso', draft: 'No hay ningún abuso!', contactName: 'Alejandra', channel: 'whatsapp' });
  check('review prompt carries thread, draft and the four questions', [rp.user.includes('Ok te abuso'), rp.user.includes('No hay ningún abuso!'), ['repite', 'malinterpreta', 'palabra_rara', 'contexto'].every((k) => rp.system.includes(k))], [true, true, true]);
  check('no em dash in the review prompt', /\u2014/.test(rp.system + rp.user), false);
  check('drafter prompt asks for ya_sabemos and reads typos by meaning', (() => { const d = pg.buildDraftPrompt({ action: { step: 'reply' }, thread: '', contactName: 'Ana', channel: 'whatsapp' }); return [d.system.includes('"ya_sabemos"'), d.system.includes('te abuso')]; })(), [true, true]);
  // Reminder and thread carry the suggestion (Ron, 2026-11-19).
  const nudge = pg.nudgeText({ kind: 'reply', contact_name: 'Ana', draft: 'Hola Ana, cómo le va?', last_error: 'revisado:primera' }, 15);
  check('reminder carries the suggestion and the one-tap send', [nudge.includes('Sugerencia de Max: Hola Ana, cómo le va?'), nudge.includes('✅ en la tarjeta la envía')], [true, true]);
  check('reminder warns when Max doubts', pg.nudgeText({ kind: 'reply', contact_name: 'Ana', draft: 'x', last_error: 'duda: no sigue' }, 60).includes('⚠️ Max no está seguro: no sigue'), true);
  check('signal reminder stays short', pg.nudgeText({ kind: 'signal', contact_name: 'Ana', draft: 'x' }, 15).includes('Sugerencia'), false);
  check('a hand-written message without Hola still counts as greeted', pg.alreadyGreeted([msg(1, 'outbound', 'Como vamos brother?', { source: 'app' })], t0 + 3600e3), true);
  check('a workflow send without Hola does not', pg.alreadyGreeted([msg(1, 'outbound', 'Bienvenido al canal', { source: 'workflow' })], t0 + 3600e3), false);
  check('thread shows the doubt', pg.replyDraftThread({ draft: 'Hola', problems: [], doubt: 'pregunta algo que ya contestó' }).includes('⚠️ Max no está seguro: pregunta algo que ya contestó'), true);
}

// ── email replies from backlog leads (2026-12-03) ──
{
  // GHL keeps the email thread as one message; when the lead answers it turns
  // inbound, keeps source 'workflow' and carries the reply above the quote.
  const html = '<div dir="ltr">Buen dia<br>Si estoy interesado. A cambio de que?</div><br><div class="gmail_quote"><div dir="ltr" class="gmail_attr">El jue, 3 dic 2026 a las 9:32, Sebastián de NeuroGrowth (&lt;contact@example.test&gt;) escribió:<br></div><blockquote>Una pregunta corta. Hola Abel, me gustaría entender si usted sigue estando interesado</blockquote></div>';
  check('email reply text: reply only, no quote, no HTML', pg.emailReplyText(html), 'Buen dia\nSi estoy interesado. A cambio de que?');
  check('email reply text: plain one-line body with the header inline', pg.emailReplyText('si claro es de mi total interes El mié, 25 nov 2026 a las 9:33, Sebastián de NeuroGrowth ( a@example.test ) escribió: Una pregunta corta.'), 'si claro es de mi total interes');
  check('email reply text: English header and > lines', pg.emailReplyText('Not now, thanks\n\nOn Wed, Dec 3, 2026 at 9:33 AM Sebastián wrote:\n> Hola'), 'Not now, thanks');
  check('email reply text: Outlook header', pg.emailReplyText('Por el momento no\nDe: Sebastián de NeuroGrowth\nEnviado: jueves\nAsunto: Sigue interesado?'), 'Por el momento no');
  check('email reply text: nothing to cut stays as is', pg.emailReplyText('<p>Hola, me interesa</p>'), 'Hola, me interesa');
  const thread = pg.cleanEmailBodies([
    { id: 'e1', direction: 'inbound', messageType: 'TYPE_EMAIL', source: 'workflow', body: html, dateAdded: at(40 * MIN) },
    { id: 'w1', direction: 'outbound', messageType: 'TYPE_WHATSAPP', source: 'app', body: 'Hola <b>x</b>', dateAdded: at(3 * DAY) },
  ]);
  check('clean bodies: only email bodies change', [thread[0].body, thread[1].body], ['Buen dia\nSi estoy interesado. A cambio de que?', 'Hola <b>x</b>']);
  const ts = pg.threadState(thread, { isAutomatedBody: () => false });
  check('an email reply with source workflow is the lead speaking last', [ts.leadSpokeLast, ts.channel], [true, 'email']);
  const an = hr.analyzeThread(thread, { isAutomatedBody: () => false, leadChannels: pg.GUARDIAN_LEAD_CHANNELS });
  check('the guardian analyzes it and quotes the reply only', [an && an.channel, an && an.quote], ['TYPE_EMAIL', 'Buen dia\nSi estoy interesado. A cambio de que?']);
  const d = (o) => pg.decideAction({ analysis: an, signals: {}, thread: ts, contact: { email: 'x@example.test', phone: '+506' }, stageId: S.STRIKE_1, now: NOW, ...o });
  check('hot email reply → signal to Sebastián on email', [d({ verdict: 'hot', intent: 'interested' }).kind, d({ verdict: 'hot', intent: 'interested' }).channel], ['signal', 'email']);
  check('"not for now" by email → signal to Sebastián', [d({ verdict: 'normal', intent: 'objection_timing' }).kind, d({ verdict: 'normal', intent: 'objection_timing' }).channel], ['signal', 'email']);
  check('an unsubscribe by email → stop', d({ verdict: 'normal', intent: 'unsubscribe' }).kind, 'stop');
  check('a reply that starts with "El" is not cut', pg.emailReplyText('El precio me interesa, cuánto cuesta?'), 'El precio me interesa, cuánto cuesta?');
  check('an interested email reply drafts on the email channel', [d({ verdict: 'normal', intent: 'interested' }).kind, d({ verdict: 'normal', intent: 'interested' }).channel], ['reply', 'email']);
  // The conversation message of an answered thread carries OUR email as its body;
  // the reply is only in the records (real shape, 2026-12-03).
  const ours = 'Una pregunta corta. Hola Abel, me gustaría entender si usted sigue estando interesado en adquirir clientes por LinkedIn sin pagar anuncios?';
  const flipped = { id: 'conv-email', direction: 'inbound', messageType: 'TYPE_EMAIL', source: 'workflow', body: ours, dateAdded: at(40 * MIN), meta: { email: { messageIds: ['r1', 'r2'], subject: 'Sigue interesado?' } } };
  const single = { id: 'reminder', direction: 'outbound', messageType: 'TYPE_EMAIL', source: 'workflow', body: '<p>Su llamada quedó confirmada</p>', dateAdded: at(5 * DAY), meta: { email: { messageIds: ['r9'] } } };
  const records = new Map([
    ['r1', { id: 'r1', direction: 'outbound', source: 'workflow', userId: 'SETTER1', dateAdded: at(7 * H), body: `<html><body><div style="display:none;max-height:0">Una pregunta corta.</div><p>${ours}</p></body></html>` }],
    ['r2', { id: 'r2', direction: 'inbound', dateAdded: at(40 * MIN), body: html }],
  ]);
  check('only answered threads need records', pg.emailThreadIds([single, flipped]), ['r1', 'r2']);
  const expanded = pg.expandEmailThreads([single, flipped], records);
  check('the answered thread becomes our email then the reply', expanded.map((m) => [m.id, m.direction, m.source]), [['reminder', 'outbound', 'workflow'], ['r1', 'outbound', 'workflow'], ['r2', 'inbound', '']]);
  check('the reply record holds the lead words, quote cut', expanded[2].body, 'Buen dia\nSi estoy interesado. A cambio de que?');
  check('our record loses the hidden preheader', expanded[1].body, ours);
  check('a missing record means do not guess', pg.expandEmailThreads([flipped], new Map([['r1', records.get('r1')]])), null);
  const tsx = pg.threadState(pg.cleanEmailBodies(expanded), { isAutomatedBody: () => false });
  const anx = hr.analyzeThread(pg.cleanEmailBodies(expanded), { isAutomatedBody: () => false, leadChannels: pg.GUARDIAN_LEAD_CHANNELS });
  check('expanded thread: lead spoke last, the quote is the reply', [tsx.leadSpokeLast, anx.quote], [true, 'Buen dia\nSi estoy interesado. A cambio de que?']);
  check('the reply is not read as a call request', pg.decideAction({ analysis: anx, verdict: 'hot', intent: 'interested', signals: {}, thread: tsx, contact: { email: 'x@example.test' }, stageId: S.STRIKE_1, now: NOW }).reason, 'hot');
  check('without the email channel it stays unanalyzed (the old skip)', pg.decideAction({ analysis: hr.analyzeThread(thread, {}), thread: ts, contact: {}, stageId: S.STRIKE_1, now: NOW }).reason, 'lead_waiting_unanalyzed');
}

// ── a failed send is not our answer (2026-12-05) ──
{
  const failed = (msAgo, body, type = 'TYPE_WHATSAPP') => outMsg(msAgo, body, type, { status: 'failed' });
  const thread = [wf(10 * DAY + H, 'Hola, sigue interesado?', 'TYPE_EMAIL'), inMsg(10 * DAY, 'si claro, me interesa', 'TYPE_EMAIL'), failed(10 * DAY - 3 * MIN, 'Hola!')];
  const ts = pg.threadState(thread, { isAutomatedBody: () => false });
  check('failed send after a reply: the lead spoke last', [ts.leadSpokeLast, ts.channel, ts.outboundSinceInbound], [true, 'email', 0]);
  const a = hr.analyzeThread(thread, { leadChannels: pg.GUARDIAN_LEAD_CHANNELS });
  check('failed send after a reply: the reply is still waiting', [!!a, a && a.channel], [true, 'TYPE_EMAIL']);
  const d = pg.decideAction({ analysis: a, intent: 'interested', verdict: 'hot', thread: ts, contact: { email: 'lead@example.test', phone: '+50600000000' }, stageId: S.STRIKE_3, now: NOW });
  check('failed send after a reply: card on email, not WhatsApp', [d.kind, d.channel], ['signal', 'email']);
  const delivered = [inMsg(2 * H, 'Hola'), outMsg(H, 'Hola, a quién le vende?', 'TYPE_WHATSAPP', { status: 'delivered' })];
  check('a delivered send is still our last message', pg.threadState(delivered).leadSpokeLast, false);
  const failedStrike = [inMsg(5 * DAY, 'Hola'), outMsg(4 * DAY, 'a quién le vende?'), failed(DAY, 'Sigue ahí?')];
  const fs2 = pg.threadState(failedStrike);
  check('a failed strike is not a strike and not our last message', [fs2.strikesSent, fs2.lastOutboundAt], [0, NOW - 4 * DAY]);
  check('campaign: silent lead still skipped', pg.campaignSkip({ fromSilentPath: true, inCampaign: true, leadSpokeLast: false }), true);
  check('campaign: lead who replied is not skipped', pg.campaignSkip({ fromSilentPath: true, inCampaign: true, leadSpokeLast: true }), false);
  check('campaign: inbound path is never skipped', pg.campaignSkip({ fromSilentPath: false, inCampaign: true, leadSpokeLast: false }), false);
  check('campaign: non-campaign silent card unaffected', pg.campaignSkip({ fromSilentPath: true, inCampaign: false, leadSpokeLast: false }), false);
  const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  const i = SRC.indexOf('const campaignSilent = !convo && backlogReact.inCampaign(c.tags);');
  check('index: campaign cards are skipped only after the thread is read', i > 0 && SRC.indexOf('guardian.threadState(messages', i) < SRC.indexOf('guardian.campaignSkip(', i), true);
  check('index: the old pre-read campaign skip is gone', /if \(!convo && backlogReact\.inCampaign\(c\.tags\)\) \{ skip\('backlog_campaign'\)/.test(SRC), false);
}

// Lead has the last word for longer than 48 h (Ron, 2026-12-08).
{
  const row = (id, daysAgo) => ({ id, contactId: `ct-${id}`, lastMessageDate: NOW - daysAgo * DAY });
  const rows = [row('fresh', 1), row('d3', 3), row('d10', 10), row('d29', 29), row('d31', 31)];
  check('old waiting: 48 h to 30 days, newest first', pg.pickOldWaiting(rows, { now: NOW }).map((c) => c.id), ['d3', 'd10', 'd29']);
  const seenToday = new Map([['d3', `${pg.crDay(NOW)}|${NOW - 3 * DAY}`]]);
  check('old waiting: at most once a CR day', pg.pickOldWaiting(rows, { now: NOW, seen: seenToday }).map((c) => c.id), ['d10', 'd29']);
  const wroteAgain = new Map([['d3', `${pg.crDay(NOW)}|${NOW - 4 * DAY}`]]);
  check('old waiting: the lead writing again makes it new', pg.pickOldWaiting(rows, { now: NOW, seen: wroteAgain }).map((c) => c.id)[0], 'd3');
  const yesterday = new Map([['d3', `${pg.crDay(NOW - DAY)}|${NOW - 3 * DAY}`]]);
  check('old waiting: read again the next day', pg.pickOldWaiting(rows, { now: NOW, seen: yesterday }).map((c) => c.id)[0], 'd3');
  check('old waiting: capped per run', pg.pickOldWaiting(rows, { now: NOW, max: 2 }).length, 2);
  const kv = (o) => ({ value: JSON.stringify(o) });
  const reps = pg.emailRepliersFromSeqRows([kv({ s: 'posted', cid: 'a', replyAt: NOW - 13 * DAY }), kv({ s: 'skipped', cid: 'b', replyAt: NOW - DAY }), kv({ s: 'posted', cid: 'c', replyAt: NOW - 40 * DAY }), { value: 'not json' }, kv({ s: 'posted', cid: 'a', replyAt: NOW - 2 * DAY })], NOW);
  check('email repliers: posted replies in 30 days, newest per contact', [...reps.entries()], [['a', NOW - 2 * DAY]]);
  // The real case: an email reply, then our WhatsApp failed; the lead still has the last word.
  const failedAfter = [wf(13 * DAY + H, 'Hola, sigue interesado?', 'TYPE_EMAIL'), inMsg(13 * DAY, 'si claro es de mi total interes', 'TYPE_EMAIL'), outMsg(13 * DAY - 5 * MIN, 'Hola!', 'TYPE_WHATSAPP', { status: 'failed' })];
  const lw = pg.threadState(failedAfter);
  check('failed send after an email reply: the lead spoke last', [lw.leadSpokeLast, lw.channel], [true, 'email']);
  const SRC2 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: inbound search covers 30 days', /hotSearchConversations\(now - guardian\.CONFIG\.lastWordLookbackMs, '&lastMessageDirection=inbound'\)/.test(SRC2), true);
  check('index: old waiting marked read only after handling', /await handle\(w\.convo, w\.card\);\s*if \(w\.memoKey\) _guardianOldSeen\.set/.test(SRC2), true);
  check('index: email repliers are not held by the silent day cap', /!lastWordIds\.has\(card\.contactId\) && cardsToday >= GUARDIAN_MAX_CARDS_PER_DAY/.test(SRC2), true);
  const cw = SRC2.indexOf("if (openConvos.has(c.id)) { skip('card_waiting'); return; }");
  // `let` since 2026-12-20: a transcribed voice note replaces the thread read here.
  check('index: card_waiting still checked before reading', cw > 0 && cw < SRC2.indexOf('let messages = await guardianExpandEmail(await guardianMessages(c));'), true);
}

// Price by chat (Ron, 2026-12-18): a lead who asks the price gets the range by
// level of accompaniment and the conversation goes on. The switch is the FAQ in
// force: Max answers only when it carries the approved range.
{
  const OLD_FAQ = '**Cuánto cuesta?**\nLa inversión la vemos en la llamada con sus números.\nCalifica desde 1,500 dólares por cliente.\nUn cliente cobró 71,000 dólares en 42 días.';
  const NEW_FAQ = `**Cuánto cuesta?**\nDepende del nivel de acompañamiento que necesite. Para darle una idea, va ${pg.PRICE_RANGE}.\nUn cliente cobró 71,000 dólares en 42 días.`;
  const ANSWER = 'Depende del nivel de acompañamiento que necesite. Para darle una idea, va de 3,000 a 7,500 dólares; el monto exacto lo vemos en la llamada con su caso. Pregunta, su negocio es de coaching o servicios?';

  // the switch
  check('price: the default FAQ carries the range', pg.priceByChat(pg.DEFAULT_FAQ), true);
  check('price: a FAQ without the range is off', pg.priceByChat(OLD_FAQ), false);
  check('price: a FAQ with the range is on', pg.priceByChat(NEW_FAQ), true);
  check('price: an empty FAQ is off', [pg.priceByChat(''), pg.priceByChat(null)], [false, false]);
  check('price: the range is read with or without separators', ['de 3000 a 7500 dolares', 'de 3.000 a 7.500 dólares', 'De 3,000 a 7,500 Dólares'].map((t) => pg.PRICE_RANGE_RE.test(t)), [true, true, true]);
  check('price: another range is not the approved one', ['de 3,000 a 7,000 dólares', 'de 2,000 a 7,500 dólares', 'entre 3,000 y 7,500 dólares'].map((t) => pg.PRICE_RANGE_RE.test(t)), [false, false, false]);
  check('price: the default FAQ no longer states a floor or companies only', /1,?500|otras empresas/.test(pg.DEFAULT_FAQ), false);

  // the decision
  const ask = analysisFor([outMsg(2 * H, 'Hola, cómo le va?'), inMsg(30 * MIN, 'Hola, cuánto cuesta?')]);
  const on = { priceQuestion: true, priceInFaq: true };
  const pdec = (over) => pg.decideAction({ ...base, analysis: ask, ...over });
  check('price: hot price question → reply with the price flag', [pdec({ intent: 'question', verdict: 'hot', signals: on }).kind, pdec({ intent: 'question', verdict: 'hot', signals: on }).step, pdec({ intent: 'question', verdict: 'hot', signals: on }).price], ['reply', 'reply', true]);
  check('price: FAQ without the range → still the setter, as before', kindStep(pdec({ intent: 'question', verdict: 'hot', signals: { priceQuestion: true, priceInFaq: false } })), ['signal', 'signal', 'hot', 'whatsapp']);
  check('price: FAQ without the range, normal verdict → outside the FAQ', pdec({ intent: 'question', signals: { priceQuestion: true, priceInFaq: false } }).reason, 'outside_faq');
  check('price: no price question → the range is never unlocked', [pdec({ intent: 'question', verdict: 'hot', signals: { priceQuestion: false, priceInFaq: true } }).reason, 'price' in pdec({ intent: 'question', signals: { faqCovered: true, priceInFaq: true } })], ['hot', false]);
  check('price: a missing flag (verdict cached before this rule) is not a price question', pdec({ intent: 'question', verdict: 'hot', signals: { priceInFaq: true } }).reason, 'hot');
  check('price: interested and asks the price → reply, not a hot signal', [pdec({ intent: 'interested', verdict: 'hot', signals: on }).kind, pdec({ intent: 'interested', verdict: 'hot', signals: on }).price], ['reply', true]);
  check('price: normal-verdict price question outside the FAQ → reply', pdec({ intent: 'question', signals: { ...on, faqCovered: false } }).kind, 'reply');
  check('price: unplaced intent with a price question → reply step, not clarify', [pdec({ intent: 'unclear', signals: on }).step, pdec({ intent: 'unclear', signals: on }).price], ['reply', true]);
  check('price: unclear with no price question is still clarify', [pdec({ intent: 'unclear', signals: { priceInFaq: true } }).step, 'price' in pdec({ intent: 'unclear', signals: { priceInFaq: true } })], ['clarify', false]);
  check('price: a budget objection still goes to the setter, suggestion may carry the range', [pdec({ intent: 'objection_budget', signals: on }).kind, pdec({ intent: 'objection_budget', signals: on }).reason, pdec({ intent: 'objection_budget', signals: on }).price], ['signal', 'objection', true]);
  check('price: a call request still beats a price question', pdec({ intent: 'question', signals: { ...on, callRequest: true } }).reason, 'call_request');
  check('price: a stop still beats a price question', pdec({ intent: 'angry', signals: on }).kind, 'stop');
  check('price: noise still makes no card', pdec({ intent: 'question', verdict: 'noise', signals: on }).reason, 'noise');
  check('price: a closed window with no email is still a signal', pdec({ analysis: analysisFor([inMsg(25 * H, 'cuánto cuesta?')]), intent: 'question', signals: on, contact: {} }).reason, 'window_closed');
  check('price: actions without a price question carry no price key', 'price' in dec({ intent: 'interested' }), false);

  // the classifier
  const cp = pg.buildClassifierPrompt({ contactName: 'Ana', tail: ask.tail, faq: NEW_FAQ });
  check('price: the classifier is asked for price_question', [cp.includes('"price_question":true|false'), cp.includes('price_question: true when the lead asks what the service costs')], [true, true]);
  check('price: faq_covered keeps its meaning (no price), so the old FAQ changes nothing', cp.includes('without a price, a promise or a guess'), true);
  check('price: the flag parses', pg.parseClassification('{"verdict":"hot","intent":"question","call_request":false,"faq_covered":false,"price_question":true}').priceQuestion, true);
  check('price: only a real true counts', ['"true"', 'false', '1', 'null'].map((x) => pg.parseClassification(`{"verdict":"hot","intent":"question","price_question":${x}}`).priceQuestion), [false, false, false, false]);
  check('price: an answer without the flag, or unreadable, is not a price question', [pg.parseClassification('{"verdict":"hot","intent":"question"}').priceQuestion, pg.parseClassification('no json').priceQuestion], [false, false]);

  // the validator
  const vp = (t, o = {}) => pg.validateDraft(t, { channel: 'whatsapp', faq: NEW_FAQ, ...o });
  check('price: the approved answer passes when the lead asked', vp(ANSWER, { priceAsked: true }), { ok: true, problems: [] });
  check('price: the same answer unasked is blocked', vp(ANSWER).problems, ['gives the price unasked']);
  check('price: with a FAQ that has no range, the range is a price like any other', pg.validateDraft(ANSWER, { channel: 'whatsapp', faq: OLD_FAQ, priceAsked: true }).problems, ['mentions a price']);
  check('price: another amount is blocked even when asked', vp('Depende de su caso, pero ronda los 5,000 dólares. Qué vende hoy?', { priceAsked: true }).problems, ['mentions a price']);
  check('price: an amount with no sign and the word dólares is caught now', vp('Cuesta 5000 dólares.').problems, ['mentions a price']);
  check('price: the range plus another amount is blocked', vp('Va de 3,000 a 7,500 dólares, o 500 dólares al mes. Qué vende hoy?', { priceAsked: true }).problems, ['mentions a price']);
  check('price: the range reworded is blocked', ['Va entre 3,000 y 7,500 dólares. Qué vende hoy?', 'Va de 3000 a 7500 según el caso. Qué vende hoy?', 'Va de 3k a 7.5k. Qué vende hoy?', 'Desde 3,000 dólares. Qué vende hoy?'].map((t) => vp(t, { priceAsked: true }).problems.join()), ['mentions a price', 'mentions a price', 'mentions a price', 'mentions a price']);
  check('price: the dollar sign is blocked even on the right numbers', vp('Va de $3,000 a $7,500. Qué vende hoy?', { priceAsked: true }).problems, ['mentions a price']);
  check('price: amounts in words and other currencies are caught', ['Son tres mil dólares.', 'Son 50,000 pesos.', 'Son USD 4,000.', 'Son ₡500,000.'].map((t) => vp(t).problems.join()), ['mentions a price', 'mentions a price', 'mentions a price', 'mentions a price']);
  check('price: the top of the range alone is not whitelisted by the FAQ', vp('Lo más completo son 7,500 dólares.', { priceAsked: true }).problems, ['mentions a price']);
  check('price: a case study amount the FAQ states passes', vp('Un ejemplo: Un cliente cobró 71,000 dólares en 42 días. Qué vende usted?').ok, true);
  check('price: the lead\'s own figure is not repeated', vp('Perfecto, con proyectos de 2,500 dólares su caso vale la pena. Qué vende hoy?').problems, ['mentions a price']);
  check('price: the old floor is blocked once the FAQ drops it', [vp('Esto funciona desde 1,500 dólares por cliente.').ok, pg.validateDraft('Esto funciona desde 1,500 dólares por cliente.', { faq: OLD_FAQ }).ok], [false, true]);
  check('price: plain numbers are not money', vp('Son 14 días hábiles y de 10 a 30 reuniones al mes. Le sirve mañana a las 10:00 am?').ok, true);
  check('price: what money figures are read', pg.moneyFigures('$5,000 y 71,000 dólares, 7.5k, mil dólares, 30 reuniones').map((f) => f.digits), ['5000', '71000', '75', '']);

  // the drafter and the second read
  const pr = (faq, action = { step: 'reply' }) => pg.buildDraftPrompt({ action, thread: '', contactName: 'Ana', intentLabel: 'pregunta', stageName: 'New Lead', faq, channel: 'whatsapp' });
  const onP = pr(NEW_FAQ);
  const offP = pr(OLD_FAQ);
  check('price on: the drafter is told the exact range, three times (playbook, example, fixed rule)', (onP.system.match(/de 3,000 a 7,500 dólares/g) || []).length >= 3, true);
  check('price on: no line still deflects the price to the call', /no se dice un número por chat|Nunca diga precios|El precio se ve en la llamada\./.test(onP.system), false);
  check('price on: no plans, instalments or discounts', onP.system.includes('nunca planes, cuotas, formas de pago ni descuentos'), true);
  check('price on: promises of results stay forbidden', onP.system.includes('Nunca diga garantías ni promesas de resultados o de clientes.'), true);
  check('price off: the prompt is the one before this rule', [offP.system.includes('Nunca diga precios, planes, descuentos, garantías ni promesas de resultados o de clientes. El precio se ve en la llamada.'), offP.system.includes('no se dice un número por chat'), /3,000 a 7,500/.test(offP.system)], [true, true, false]);
  check('price: the FAQ in force is the one in the prompt', [onP.system.includes(NEW_FAQ), offP.system.includes(OLD_FAQ)], [true, true]);
  check('price: the lead asked → the drafter is told to answer it first', [pr(NEW_FAQ, { step: 'reply', price: true }).user.includes('El prospecto pregunta el precio: conteste primero eso'), onP.user.includes('pregunta el precio')], [true, false]);
  check('price: the example answer in the prompt passes the validator', vp(/NOSOTROS: (Depende del nivel[^\n]+)/.exec(onP.system)[1], { priceAsked: true }).ok, true);
  check('price: playbook rules swap one line and keep the count', [pg.playbookRules(true).length, pg.playbookRules(false).join('|') === pg.PLAYBOOK_RULES.join('|'), pg.playbookRules(true).filter((r, i) => r !== pg.PLAYBOOK_RULES[i]).length], [pg.PLAYBOOK_RULES.length, true, 1]);
  const rOn = pg.buildReviewPrompt({ thread: 'PROSPECTO: cuánto cuesta?', draft: ANSWER, contactName: 'Ana', channel: 'whatsapp', priceOn: true });
  const rOff = pg.buildReviewPrompt({ thread: 'PROSPECTO: cuánto cuesta?', draft: 'Eso lo vemos en la llamada.', contactName: 'Ana', channel: 'whatsapp' });
  check('price on: the second read knows the range is the house rule', [rOn.system.includes('lo correcto es contestar con el rango aprobado (de 3,000 a 7,500 dólares'), rOn.system.includes('Un borrador que esquiva esa pregunta')], [true, true]);
  check('price off: the second read is unchanged', /rango aprobado/.test(rOff.system), false);

  // wiring
  const SRC3 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: the switch is read from the FAQ in force', /const GUARDIAN_PRICE_BY_CHAT = guardian\.priceByChat\(GUARDIAN_FAQ\);/.test(SRC3), true);
  check('index: the decision gets the classifier flag and the switch', /priceQuestion: cls\.priceQuestion, priceInFaq: GUARDIAN_PRICE_BY_CHAT/.test(SRC3), true);
  check('index: the validator gets the FAQ in force and whether the lead asked', /validateDraft\(parsed\.draft, \{[^}]*faq: GUARDIAN_FAQ, priceAsked: action\.price === true \}\)/.test(SRC3), true);
  check('index: the second read is told when price by chat is on, and gets the FAQ in force', /buildReviewPrompt\(\{ thread, draft, contactName, channel, priceOn: GUARDIAN_PRICE_BY_CHAT, faq: GUARDIAN_FAQ \}\)/.test(SRC3), true);
  check('index: the stored verdict keeps the flag', /faqCovered: cls\.faqCovered, priceQuestion: cls\.priceQuestion, reason_es/.test(SRC3), true);
  check('index: each run logs the switch and the price questions it took', [/priceByChat: GUARDIAN_PRICE_BY_CHAT, closeRules: GUARDIAN_CLOSE_RULES \}/.test(SRC3), /if \(action\.price\) \{ out\.price = true; stats\.priceAnswers/.test(SRC3)], [true, true]);
}

// ── The second read knows the qualifying rules (Ron, 2026-12-24) ────────────
// The honest close goes out on Max's own only if the second read passes it, and
// the second read doubted every close because it never saw the rules. It now
// reads the "Calificación" section of the FAQ in force. Made-up FAQ text.
{
  const QUAL = [
    '1. A quién le vende: empresas o personas.',
    '2. Qué vende y cuánto cobra por cliente. Califica desde 1,000 dólares por cliente. Quien cobra entre 600 y 1,000 también va a la llamada.',
    'Solo si cobra menos de 600 por cliente, o no tiene oferta ni clientes: honesto y corto. "Le soy honesto: esto funciona para servicios de 1,000 dólares en adelante y hoy no es su caso."',
  ].join('\n');
  const FAQ_Q = `# FAQ\n\n## Qué hacemos\nUn sistema en su LinkedIn.\n\n## Calificación (lo que el guardián quiere saber antes de proponer llamada)\n${QUAL}\n\n## Preguntas frecuentes\n**Cuánto cuesta?**\nDepende.`;
  check('qualification: the section body, without its heading, up to the next heading', pg.qualificationRules(FAQ_Q), QUAL);
  check('qualification: the last section runs to the end, accent or not', pg.qualificationRules(`## Calificacion\r\n${QUAL}\r\n`), QUAL);
  check('qualification: no section, nothing', [pg.qualificationRules('**Cuánto cuesta?**\nDepende.'), pg.qualificationRules(''), pg.qualificationRules(null), pg.qualificationRules('La calificación se ve en la llamada.')], ['', '', '', '']);
  const base = { thread: 'PROSPECTO: cobro 400 dólares por logo', draft: 'Le soy honesto: hoy no es su caso.', contactName: 'Sara', channel: 'whatsapp' };
  const withRules = pg.buildReviewPrompt({ ...base, faq: FAQ_Q });
  const without = pg.buildReviewPrompt(base);
  check('second read: with the section it gets the rules and when a close is right', [withRules.system.includes(QUAL), withRules.system.includes('es correcto SOLO si el prospecto mismo dijo'), withRules.system.includes('no exija completar la lista de calificación')], [true, true, true]);
  check('second read: the quoted close is approved with the amount it states, even if the cut is another one', withRules.system.includes('está aprobada con la cifra que dice, aunque esa cifra no sea la del corte'), true);
  // Live check 2026-12-24: without this the reviewer put a lead at 550 "in the band of 600 to 1,000".
  check('second read: it writes the amount and the cut down and compares them before judging a close', withRules.system.includes('anote en ya_sabemos el monto que dijo el prospecto y el corte de la regla, y compare los dos números'), true);
  // Live check 2026-12-24: with an amount in colones the reviewer converted it itself and let a close through once in three.
  check('second read: an amount in another currency is never converted, a close on it waits for a person', withRules.system.includes('Si el monto no está en dólares, no lo convierta usted: un cierre apoyado en un monto en otra moneda siempre se marca contexto'), true);
  check('second read: the code names no amount of its own, the FAQ is the only place', /\b(600|1,000|1,500)\b/.test(withRules.system.replace(QUAL, '')), false);
  check('second read: a close with no stated price, or a floor told to someone who goes to the call, is an error', [withRules.system.includes('Si el prospecto no dijo cuánto cobra'), withRules.system.includes('cerrar es un error: marque contexto'), withRules.system.includes('por debajo de algún mínimo')], [true, true, true]);
  check('second read: the rules sit before the four questions', withRules.system.indexOf('REGLAS DE CALIFICACIÓN (aprobadas') > 0 && withRules.system.indexOf('REGLAS DE CALIFICACIÓN (aprobadas') < withRules.system.indexOf('Responda cuatro preguntas'), true);
  check('second read: a FAQ with no such section leaves the prompt as it was', [pg.buildReviewPrompt({ ...base, faq: '**Cuánto cuesta?**\nDepende.' }).system === without.system, /REGLAS DE CALIFICACIÓN/.test(without.system), /Calificación y cierre/.test(without.system)], [true, false, false]);
  check('second read: only the qualifying section goes in, not the rest of the FAQ', [withRules.system.includes('Un sistema en su LinkedIn.'), withRules.system.includes('Preguntas frecuentes')], [false, false]);
  check('second read: the price rule and the qualifying rules can both be on', (() => { const s = pg.buildReviewPrompt({ ...base, faq: FAQ_Q, priceOn: true }).system; return [s.includes('rango aprobado'), s.includes(QUAL)]; })(), [true, true]);
  const SRC4 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: each run logs whether the second read has the qualifying rules', [/const GUARDIAN_CLOSE_RULES = !!guardian\.qualificationRules\(GUARDIAN_FAQ\);/.test(SRC4), /closeRules: GUARDIAN_CLOSE_RULES \}/.test(SRC4)], [true, true]);
  check('second read: the chat and the draft still go in the user turn', [withRules.user.includes('cobro 400 dólares por logo'), withRules.user.includes('hoy no es su caso'), withRules.user === without.user], [true, true, true]);
}

if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
console.log('\nall checks passed');
