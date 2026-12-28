// Run: node test/guardian-owner.test.js
// Rules test for the guardian's conversation-owner pilot, shadow build
// (lib/guardianOwner.js; spec tasks/specs/guardian-conversation-owner.md).
// Every row of the decision table (3.1) and every rule of 4a goes red here on a
// planted fault. Names and chats are made up: this repo is public.
const fs = require('fs');
const path = require('path');
const O = require('../lib/guardianOwner');
const G = require('../lib/pipelineGuardian');
const triageFicha = require('../lib/triageFicha');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const MIN = 60 * 1000;
const H = 60 * MIN;
const DAY = 24 * H;
const NOW = Date.parse('2026-12-27T18:00:00Z'); // 12:00 in Costa Rica
const BOOKING = G.APPROVED_URLS.booking;
const MAX_ID = 'MaxAiUser01';
let seq = 0;
const msg = (direction, minAgo, body, extra = {}) => ({ id: `m${++seq}`, direction, messageType: 'TYPE_INSTAGRAM', dateAdded: new Date(NOW - minAgo * MIN).toISOString(), body, ...extra });
const lead = (minAgo, body, extra) => msg('inbound', minAgo, body, extra);
const us = (minAgo, body, extra) => msg('outbound', minAgo, body, { source: 'app', userId: 'setter01', ...extra });
const max = (minAgo, body) => us(minAgo, body, { userId: MAX_ID.toLowerCase() });
const wf = (minAgo, body) => msg('outbound', minAgo, body, { source: 'workflow', userId: 'owner01' });
const linesOf = (messages, opts = {}) => O.ownerLines(messages, { maxUserId: MAX_ID, ...opts });
const lastTurn = (lines) => { const t = O.leadTurns(lines); return t[t.length - 1]; };

// ── Switches ────────────────────────────────────────────────────────────────
check('mode: off by default', O.ownerMode(undefined), { mode: 'off', note: null });
check('mode: shadow', O.ownerMode(' Shadow '), { mode: 'shadow', note: null });
check('mode: live is not built, it runs shadow and says so', [O.ownerMode('live').mode, /not built/.test(O.ownerMode('live').note)], ['shadow', true]);
check('mode: any other value is off, and says so', [O.ownerMode('on').mode, /not a mode/.test(O.ownerMode('on').note)], ['off', true]);
check('since: a day is that Costa Rica day at 00:00', O.parseSince('2026-12-27'), Date.parse('2026-12-27T06:00:00Z'));
check('since: an ISO time is taken as written', O.parseSince('2026-12-27T15:30:00Z'), Date.parse('2026-12-27T15:30:00Z'));
check('since: missing or unreadable is null', [O.parseSince(''), O.parseSince(undefined), O.parseSince('mañana')], [null, null, null]);
// A dead GHL conversation (seen in production 2026-12-27 on the guardian's close) answers 400 for ever.
check('gone conversation: the messages read refused with 400, 404, 410 or 422',
  ['GHL 400 on abc123/messages', 'GHL 404 on abc123/messages', 'GHL 410 on abc123/messages', 'GHL 422 on abc123/messages'].map((m) => O.isGoneConversation(new Error(m))), [true, true, true, true]);
check('gone conversation: a bad moment of GHL, another endpoint or no error is not one',
  ['GHL 429 on abc123/messages', 'GHL 500 on abc123/messages', 'GHL 401 on abc123/messages', 'GHL 400 on contacts/abc123', 'GHL 400 on conversations/search', 'fetch failed', 'conversation paging stalled'].map((m) => O.isGoneConversation(new Error(m))).concat(O.isGoneConversation(null)),
  [false, false, false, false, false, false, false, false]);

// ── Segment (step 1) ────────────────────────────────────────────────────────
{
  const sinceMs = NOW - 2 * DAY;
  const fresh = new Date(NOW - H).toISOString();
  const seg = (o, opts = {}) => O.inSegment({ createdAt: fresh, ...o }, { sinceMs, now: NOW, ...opts });
  const ad = (campaign) => ({ adId: '1', adName: 'video', campaign, adSet: 'set' });
  check('segment: the ad GHL kept, of the campaign', seg({ ad: ad('Final Boss Campaign - IG DM') }), { in: true, reason: null, final: true, by: 'ad' });
  check('segment: campaign compared without case or spaces', seg({ ad: ad(' final boss campaign - ig dm ') }).in, true);
  check('segment: the ad field carries the campaign', seg({ adField: 'video casa | Final Boss Campaign - IG DM | set 2' }), { in: true, reason: null, final: true, by: 'field' });
  check('segment: no ad from GHL, the chat opened with an ad button', seg({ marked: true }), { in: true, reason: null, final: true, by: 'mark' });
  check('segment: an ad of another campaign is out for good', seg({ ad: ad('Lead form - LATAM'), marked: true }), { in: false, reason: 'other_campaign', final: true });
  check('segment: organic, still young: it may be marked later', seg({}), { in: false, reason: 'no_ad', final: false });
  check('segment: organic, past the wait for the mark: out for good', O.inSegment({ createdAt: new Date(NOW - 49 * H).toISOString() }, { sinceMs: NOW - 5 * DAY, now: NOW }), { in: false, reason: 'no_ad', final: true });
  check('segment: a contact older than the go-live date is never in (no backfill)', seg({ ad: ad('Final Boss Campaign - IG DM'), createdAt: new Date(NOW - 3 * DAY).toISOString() }), { in: false, reason: 'before_since', final: true });
  check('segment: no go-live date, nobody is in', O.inSegment({ marked: true, createdAt: fresh }, { sinceMs: null, now: NOW }).reason, 'no_since_date');
  check('segment: no creation date, not in', seg({ marked: true, createdAt: null }).reason, 'no_created_date');
  check('segment: "not known which" in the ad field is not a campaign', seg({ adField: 'Anuncio de Instagram, no se sabe cuál' }).in, false);
}

// ── The conversation as lines (step 3) ──────────────────────────────────────
{
  const thread = [
    wf(60, 'hola, gracias por escribir'),
    lead(59, 'Quiero más información'),
    us(58, 'Hola Tomás, cómo le va?'),
    max(40, 'a qué se dedica?'),
    lead(30, '', { attachments: ['https://storage.example.com/a/voice.mp4'] }),
    lead(29, '[audio transcrito] vendo seguros a empresas', { voiceNote: true, attachments: [] }),
    lead(28, 'mire', { attachments: [{ url: 'https://storage.example.com/a/foto.jpg' }] }),
    lead(27, '', { attachments: ['https://storage.example.com/a/doc.pdf'] }),
    us(20, 'no salió', { status: 'failed' }),
    msg('inbound', 10, 'correo del prospecto', { messageType: 'TYPE_EMAIL' }),
    { id: 'act', messageType: 'TYPE_ACTIVITY_OPPORTUNITY', dateAdded: new Date(NOW).toISOString(), body: 'Opportunity created' },
  ];
  const L = linesOf(thread, { isAutomatedBody: (b) => /texto de plantilla/.test(b) });
  check('lines: who wrote, oldest first', L.map((l) => l.who), ['AUTO', 'LEAD', 'NOS', 'NOS', 'LEAD', 'LEAD', 'LEAD', 'LEAD']);
  check('lines: Max is told apart from a person by his GHL user, whatever the case', L.filter((l) => l.who === 'NOS').map((l) => l.byMax), [false, true]);
  check('lines: an audio nobody transcribed is a mark, never a guess', [L[4].text, L[4].audio], [O.UNREAD_AUDIO, true]);
  check('lines: a transcribed voice note reads as text', [L[5].text, L[5].audio, L[5].media], ['[audio transcrito] vendo seguros a empresas', true, false]);
  check('lines: an image with text keeps the text and the mark; a file alone is the mark', [L[6].text, L[6].media, L[7].text], [`mire ${O.ATTACHMENT}`, true, O.ATTACHMENT]);
  check('lines: a failed send, an email and an activity row are not part of the chat', L.some((l) => /no salió|correo del prospecto|Opportunity/.test(l.text)), false);
  const auto = linesOf([us(5, 'un texto de plantilla de Meta', { userId: '' })], { isAutomatedBody: (b) => /texto de plantilla/.test(b) });
  check('lines: an automatic reply known by its text is not a person', auto[0].who, 'AUTO');
}

// ── Turns ───────────────────────────────────────────────────────────────────
{
  const L = linesOf([
    lead(300, 'hola'), lead(299, 'quiero info'),
    us(290, 'hola Ana, a qué se dedica?'),
    lead(200, 'soy contadora'),
    us(190, 'y a quién le vende?'),
    lead(1, 'a pymes'),
  ]);
  const turns = O.leadTurns(L);
  check('turns: a run of lead messages is one turn', turns.map((t) => [t.start, t.end, t.text, t.answered]), [[0, 1, 'hola / quiero info', true], [3, 3, 'soy contadora', true], [5, 5, 'a pymes', false]]);
  const pend = (o) => O.pendingTurns(L, { now: NOW, ...o }).map((t) => t.text);
  check('pending: answered turns are read too, the unsettled last one waits', pend({}), ['hola / quiero info', 'soy contadora']);
  check('pending: once the burst is over the last turn is read', O.pendingTurns(L, { now: NOW + 2 * MIN }).map((t) => t.text).pop(), 'a pymes');
  check('pending: only turns after the last one read', pend({ afterMs: NOW - 250 * MIN }), ['soy contadora']);
  check('pending: nothing before the go-live date', pend({ sinceMs: NOW - 250 * MIN }), ['soy contadora']);
  check('pending: a turn older than a day is not replayed', O.pendingTurns(L, { now: NOW + DAY - 250 * MIN }).map((t) => t.text), ['soy contadora', 'a pymes']);
  check('unsettled: the lead is still typing', [O.hasUnsettledTurn(L, { now: NOW }), O.hasUnsettledTurn(L, { now: NOW + 2 * MIN }), O.hasUnsettledTurn(L, { now: NOW, afterMs: NOW })], [true, false, false]);
  const media = linesOf([lead(30, '', { attachments: ['https://storage.example.com/a/foto.jpg'] }), lead(29, '', { attachments: ['https://storage.example.com/a/nota.ogg'] })]);
  check('turn: only an image and an unread audio is media only', [lastTurn(media).mediaOnly, lastTurn(media).unreadAudio, lastTurn(media).hasMedia], [true, true, true]);
  check('turn: text with an image is not media only', lastTurn(linesOf([lead(5, 'vea esto', { attachments: ['https://storage.example.com/a/foto.jpg'] })])).mediaOnly, false);
  check('media only goes to Sebastián with no model call', [O.MEDIA_ONLY_DECISION.action, O.MEDIA_ONLY_DECISION.exit, O.MEDIA_ONLY_DECISION.message], ['handoff', 'B', '']);
}

// ── Human takeover (step 2) ─────────────────────────────────────────────────
{
  const took = (messages, o = {}) => { const r = O.humanTookOver(linesOf(messages), { now: NOW, ...o }); return [r.took, r.paused, r.reason]; };
  check('takeover: Max wrote last, nobody took over', took([lead(60, 'hola'), max(50, 'hola, a qué se dedica?')]), [false, false, null]);
  check('takeover: a person wrote after Max, Max is out for 24 h', took([lead(60, 'hola'), max(50, 'a qué se dedica?'), us(40, 'yo sigo con usted')]), [true, true, 'person_in_chat']);
  check('takeover: a workflow message is not a person', took([lead(60, 'hola'), max(50, 'a qué se dedica?'), wf(40, 'recordatorio')]), [false, false, null]);
  check('takeover: the 24 h pass and Max may come back', took([lead(26 * 60, 'hola'), max(25 * 60 + 30, 'a qué se dedica?'), us(25 * 60, 'yo sigo')]), [true, false, 'pause_over']);
  check('takeover: the lead writes and nobody answers in 1 h, Max comes back', took([max(300, 'a qué se dedica?'), us(200, 'yo sigo'), lead(61, 'sigue ahí?')]), [true, false, 'lead_waited_an_hour']);
  check('takeover: the lead wrote 10 minutes ago, still the person\'s', took([max(300, 'a qué se dedica?'), us(200, 'yo sigo'), lead(10, 'sigue ahí?')]), [true, true, 'person_in_chat']);
  check('takeover: Max answered after the person, the chat is his again', took([us(200, 'yo sigo'), lead(100, 'ok'), max(90, 'perfecto')]), [false, false, null]);
}

// ── Register ────────────────────────────────────────────────────────────────
check('register: usted when nobody of ours wrote', O.register(linesOf([lead(5, 'hola, tienes info?')])), 'usted');
check('register: usted when the team wrote of usted', O.register(linesOf([us(9, 'Hola, cómo le va? Cuénteme de su negocio'), lead(5, 'claro')])), 'usted');
check('register: the form the team already used', O.register(linesOf([us(9, 'Hola! cuéntame, a qué te dedicas y qué vendes?'), lead(5, 'claro')])), 'tú');
check('register: a workflow message does not set it', O.register(linesOf([wf(9, 'Hola! cuéntame, a qué te dedicas y qué vendes?'), lead(5, 'claro')])), 'usted');

// ── The yes before the calendar link ────────────────────────────────────────
{
  const gate = (messages, o) => { const L = linesOf(messages); const g = O.calendarGate(L, lastTurn(L), o); return [g.askedCal, g.leadYes, g.leadAsks, g.alreadySent, g.ok]; };
  const ASK = 'el siguiente paso sería una llamada corta. Le parece si le paso el enlace del calendario y usted agenda?';
  check('gate: we asked the calendar question and the prospect said yes', gate([us(10, ASK), lead(5, 'sí, claro')]), [true, true, false, false, true]);
  check('gate: "luego le aviso" is not a yes', gate([us(10, ASK), lead(5, 'ok, luego le aviso')]).pop(), false);
  check('gate: "no" is not a yes', gate([us(10, ASK), lead(5, 'no por ahora')]).pop(), false);
  check('gate: interest is not that yes', gate([us(10, 'a qué se dedica?'), lead(5, 'sí, me interesa mucho, vendo consultoría')]), [false, true, false, false, false]);
  check('gate: a yes to "a call" is not a yes to the link', gate([us(10, 'le gustaría verlo en una llamada?'), lead(5, 'sí')]), [false, true, false, false, false]);
  check('gate: the question must be our LAST message', gate([us(20, ASK), lead(15, 'una duda antes'), us(10, 'claro, dígame'), lead(5, 'sí')]).pop(), false);
  check('gate: an offer counts like the question', gate([us(10, 'perfecto, le paso el enlace del calendario para que agende.'), lead(5, 'dale')]).pop(), true);
  check('gate: the prospect asks for the link himself', gate([us(10, 'a qué se dedica?'), lead(5, 'me pasa el link para agendar?')]), [false, false, true, false, true]);
  check('gate: "cómo agendo" asks for it too', gate([lead(5, 'me interesa, cómo agendo?')]).pop(), true);
  check('gate: the word link inside an address is not our question', gate([us(10, 'aquí está el documento https://example.com/link/calendario-2026'), lead(5, 'sí gracias')]).pop(), false);
  check('gate: the link was already sent in this chat', gate([us(20, `le dejo el calendario: ${BOOKING}`), lead(5, 'no me abre')]), [false, false, false, true, true]);
  check('gate: a message that carries the link is not the question', gate([us(20, `le parece si agenda aquí? ${BOOKING}`), lead(5, 'sí')])[0], false);
  // Live: the question is read from state, set by Max's own proposal.
  const L = linesOf([max(10, 'le parece si lo vemos y usted escoge la hora?'), lead(5, 'sí, de una')]);
  check('gate: from state, when Max asked and the prospect has not written since', O.calendarGate(L, lastTurn(L), { calendarAskedAt: NOW - 10 * MIN }).ok, true);
  check('gate: from state, not once the prospect wrote something else in between', (() => { const L2 = linesOf([max(30, 'le paso el calendario?'), lead(25, 'espere'), us(20, 'claro'), lead(5, 'sí')]); return O.calendarGate(L2, lastTurn(L2), { calendarAskedAt: NOW - 30 * MIN }).ok; })(), false);
  const cd = (messages, o) => { const L3 = linesOf(messages); return O.callDiscussed(L3, lastTurn(L3), o); };
  check('call discussed: we proposed a call', cd([us(10, 'lo vemos en una llamada corta?'), lead(5, 'no sé')]), true);
  check('call discussed: the prospect says he booked', cd([us(10, 'a qué se dedica?'), lead(5, 'ya agendé para el martes')]), true);
  check('call discussed: nothing about a call yet', cd([us(10, 'a qué se dedica?'), lead(5, 'busco trabajo')]), false);
  check('call discussed: from state', cd([lead(5, 'hola')], { state: 'proposed' }), true);
}

// ── Prompt (step 4) ─────────────────────────────────────────────────────────
const FAQ = [
  '# FAQ de prueba',
  'Uso: texto inventado.',
  '',
  '## Reglas de voz',
  'Siempre de usted.',
  '',
  '## Calificación (lo que el guardián quiere saber antes de proponer llamada)',
  'Califica desde 1,000 dólares por cliente. Solo si cobra menos de 600: "esto funciona para servicios de 1,000 dólares en adelante".',
  '',
  '## Preguntas frecuentes',
  '**Qué hacen exactamente?**',
  'Instalamos un sistema en su LinkedIn.',
  '',
  '**Cuánto cuesta?**',
  'Eso se ve en la llamada.',
  '',
  '## Propuesta de llamada (solo cuando califica)',
  'Ofrezca dos horarios.',
].join('\n');
{
  const f = O.ownerFaq(FAQ);
  check('faq: only the questions go to Max', [f.includes('Instalamos un sistema en su LinkedIn.'), /Siempre de usted|dos horarios|FAQ de prueba|Uso:/.test(f)], [true, false]);
  check('faq: the qualifying section never reaches Max (he repeated the floor to prospects)', /1,000|\b600\b|Calificaci/.test(f), false);
  check('faq: the price answer is the approved range, whatever the FAQ said', [G.PRICE_RANGE_RE.test(f), /Eso se ve en la llamada\./.test(f), (f.match(/Cuánto cuesta\?/g) || []).length], [true, false, 1]);
  check('faq: a FAQ that already carries the range is left as written', O.ownerFaq(`## Preguntas frecuentes\n**Cuánto cuesta?**\nVa ${G.PRICE_RANGE}, según el caso.`), `**Cuánto cuesta?**\nVa ${G.PRICE_RANGE}, según el caso.`);
  check('faq: a plain list with no headings is kept, with the range', [O.ownerFaq(G.DEFAULT_FAQ).includes('Qué hacemos:'), G.PRICE_RANGE_RE.test(O.ownerFaq(G.DEFAULT_FAQ))], [true, true]);
  check('faq: no questions section, the rule sections are still dropped', O.ownerFaq('## Calificación\nDesde 1,000.\n\n## Qué hacemos\nUn sistema.').includes('1,000'), false);

  const thread = [wf(120, 'gracias por escribir'), lead(119, 'Quiero más información'), us(100, 'Hola Marco, cómo le va? A qué se dedica?'), lead(60, 'tengo una agencia de viajes, cuánto cuesta?'), us(50, 'ya le cuento'), lead(5, 'gracias')];
  const L = linesOf(thread);
  const turn = O.leadTurns(L)[1]; // the price question, already answered by a person
  const p = O.buildOwnerPrompt({ lines: L, turn, contactName: 'marco antonio', faq: FAQ, now: NOW });
  check('prompt: the system names every step, the calendar and the range, and no qualifying amount', [O.STEPS.every((s) => p.system.includes(s)), p.system.includes(BOOKING), p.system.includes(G.PRICE_RANGE), /1,000|\b600\b/.test(p.system)], [true, true, true, false]);
  // Live check 2026-12-27: a vendor selling to us has a business, the model said so, and the
  // code refused his close. The field means "a business we could bring clients to".
  check('prompt: the close field is defined for a vendor and for the wrong chat', p.system.includes('también cuando nos escribe para vendernos algo o se equivocó de chat'), true);
  check('prompt: the system is the same for every chat (it is cached)', p.system === O.buildOwnerPrompt({ lines: linesOf([lead(5, 'hola')]), turn: { start: 0, end: 0, text: 'hola', chan: 'whatsapp', lastAt: NOW }, faq: FAQ, now: NOW }).system, true);
  check('prompt: the thread is cut at the turn being answered', [p.user.includes('cuánto cuesta?'), p.user.includes('ya le cuento'), /PROSPECTO: gracias$/m.test(p.user)], [true, false, false]);
  check('prompt: the user turn says channel, first name, register and what we have', [p.user.includes('Canal: Instagram'), p.user.includes('Prospecto: Marco'), p.user.includes('Tratamiento en esta conversación: usted'), p.user.includes('WhatsApp del prospecto: no lo tenemos'), p.user.includes('NO vuelva a saludar')], [true, true, true, true, true]);
  check('prompt: the link line says it cannot go out yet', p.user.includes('NO puede enviarse todavía'), true);
  check('prompt: lines carry who wrote, automatic ones apart', [/NOSOTROS \(automático\): gracias por escribir/.test(p.user), /NOSOTROS: Hola Marco/.test(p.user), /PROSPECTO: Quiero más información/.test(p.user)], [true, true, true]);
  check('prompt: the context for the checks', [p.ctx.chan, p.ctx.reg, p.ctx.gate.ok, p.ctx.phoneKnown, p.ctx.greeted, p.ctx.firstName, p.ctx.priceAsked, p.ctx.callDiscussed, p.ctx.maxMessages], ['instagram', 'usted', false, false, true, 'Marco', true, false, 0]);
  const L2 = linesOf([lead(9, 'hola', { messageType: 'TYPE_WHATSAPP' })]);
  const p2 = O.buildOwnerPrompt({ lines: L2, turn: lastTurn(L2), contactName: '', faq: FAQ, now: NOW });
  check('prompt: a new chat on WhatsApp', [p2.user.includes('Canal: WhatsApp'), p2.user.includes('Prospecto: sin nombre'), p2.user.includes('ya lo tenemos'), p2.user.includes('Todavía no lo saludamos'), p2.ctx.greeted], [true, true, true, true, false]);
  const L3 = linesOf([us(9, 'le parece si le paso el enlace del calendario?'), lead(5, 'sí por favor, mi número es 8888 7777')]);
  const p3 = O.buildOwnerPrompt({ lines: L3, turn: lastTurn(L3), contactName: 'Ana', faq: FAQ, now: NOW });
  check('prompt: after the yes the link may go out, and a number in the chat is a number we have', [p3.user.includes('PUEDE enviarse ahora'), p3.ctx.gate.ok, p3.ctx.phoneKnown], [true, true, true]);
  check('rewrite note: the rejected draft and the rules it broke go back', (() => { const n = O.rewriteNote({ paso: 'calificar', mensaje: 'Hola' }, ['voseo', 'dos preguntas']); return [n.includes('voseo; dos preguntas'), n.includes('"Hola"'), n.includes(O.FORMAT_RETRY)]; })(), [true, true, true]);
}

// ── The model's answer ──────────────────────────────────────────────────────
{
  const good = '{"ya_sabemos": {"negocio": "agencia de viajes", "vende_a": "null", "cobra": null, "como_llegan": "", "quien_decide": "N/A"}, "tiene_negocio": "Si", "califica": "si", "quiere_llamada": "sin_senal", "confianza": 140, "paso": "calificar", "mensaje": "y a quién le vende?", "razon": "falta a quién"}';
  const a = O.parseOwnerAnswer(`Claro, aquí va:\n${good}\nListo.`);
  check('answer: read out of the prose around it', [a.paso, a.mensaje, a.tiene_negocio, a.confianza], ['calificar', 'y a quién le vende?', 'si', 100]);
  check('answer: "null", empty and N/A are not knowledge', a.ya_sabemos, { negocio: 'agencia de viajes', vende_a: null, cobra: null, como_llegan: null, quien_decide: null });
  check('answer: prose or broken JSON is no answer', [O.parseOwnerAnswer('Le propongo una llamada.'), O.parseOwnerAnswer('{"paso": "calificar", '), O.parseOwnerAnswer('')], [null, null, null]);
  check('answer: a missing confidence is 0', O.parseOwnerAnswer('{"paso": "esperar"}').confianza, 0);
}

// ── Finishing (step 6) ──────────────────────────────────────────────────────
{
  const fin = (raw, o = {}) => O.finalizeOwnerMessage(raw, { firstName: 'Marco', names: new Set(['acme']), ...o }).text;
  check('finish: the opening capital goes down', fin('Hola Marco, cómo le va?'), 'hola Marco, cómo le va?');
  check('finish: a name, ours or a company of the chat keeps its capital', [fin('Marco, le cuento.'), fin('Sebastián le llama hoy.'), fin('Acme suena bien, a quién le vende?'), fin('CRM o agenda, qué usa hoy?')], ['Marco, le cuento.', 'Sebastián le llama hoy.', 'Acme suena bien, a quién le vende?', 'CRM o agenda, qué usa hoy?']);
  check('finish: a capital after every sentence end, not after an abbreviation', fin('perfecto. son 30 min. sin costo. le parece?'), 'perfecto. Son 30 min. sin costo. Le parece?');
  check('finish: opening marks are stripped', fin('¿A qué se dedica?'), 'a qué se dedica?');
  const long = 'Entiendo, una agencia de viajes para grupos corporativos tiene justo el tipo de cliente que se consigue hablando con quien decide. El siguiente paso sería verlo en una llamada corta de 30 minutos, sin costo. Le parece si le paso el enlace del calendario y usted agenda?';
  const out = fin(long);
  check('finish: a long block is split and the closing question stands alone', [out.split('\n\n').length, out.split('\n\n').pop(), out.startsWith('entiendo,')], [2, 'Le parece si le paso el enlace del calendario y usted agenda?', true]);
  check('finish: two short sentences go back in one block', fin('perfecto, gracias.\n\nA quién le vende?'), 'perfecto, gracias. A quién le vende?');
  check('finish: a link keeps its own line, however short the message', fin(`aquí le va el enlace:\n\n${BOOKING}\n\nMe confirma cuando agende?`), `aquí le va el enlace:\n\n${BOOKING}\n\nMe confirma cuando agende?`);
  check('finish: single line breaks become paragraphs when the message is long', fin(`${'a'.repeat(120)}. Sigue.\n${'b'.repeat(120)}. Fin.`).includes('\n\n'), true);
  check('finish: it says what it changed', O.finalizeOwnerMessage('Hola. bien', {}).fixes, { lower: true, capital: true, para: false, joined: false });
  check('thread names: capitals in the middle of a sentence', [...O.threadNames([{ text: 'trabajo en Acme con Lucía, y vendo a Pymes' }])].sort(), ['acme', 'lucía', 'pymes']);
}

// ── Criteria (4a) ───────────────────────────────────────────────────────────
{
  const ctx = (o = {}) => ({ chan: 'instagram', reg: 'usted', gate: { ok: false }, phoneKnown: false, greeted: true, firstName: 'Marco', names: new Set(), priceAsked: false, callDiscussed: false, faq: O.ownerFaq(FAQ), ...o });
  const ans = (paso, mensaje, o = {}) => ({ ya_sabemos: {}, tiene_negocio: 'si', califica: 'si', quiere_llamada: 'sin_senal', confianza: 80, paso, mensaje, razon: 'prueba', ...o });
  const v = (paso, mensaje, o, c) => O.validateOwnerMessage(ans(paso, mensaje, o), ctx(c));
  const has = (problems, text) => problems.some((p) => p.includes(text));
  const ASK = 'el siguiente paso sería verlo en una llamada corta de 30 minutos, sin costo.\n\nLe parece si le paso el enlace del calendario y usted agenda?';

  // Messages that can go out.
  check('ok: a qualifying question', v('calificar', 'entiendo, una agencia de viajes. A quién le vende?'), []);
  check('ok: the first message greets and asks one thing', v('saludar_calificar', 'hola Marco, cómo le va? A qué se dedica?', {}, { greeted: false }), []);
  check('ok: the call proposal with the calendar question', v('proponer_llamada', ASK), []);
  check('ok: the link after the yes', v('enviar_calendario', `perfecto, aquí puede escoger la hora: ${BOOKING}\n\nMe confirma por aquí cuando agende?`, {}, { gate: { ok: true } }), []);
  check('ok: the price when asked, with the range as approved', v('precio', `depende del nivel de acompañamiento que necesite. Para darle una idea, va ${G.PRICE_RANGE}.\n\nA quién le vende hoy?`), []);
  check('ok: the range in another step when the prospect asked the price', v('responder', `va ${G.PRICE_RANGE}, según el nivel de acompañamiento. A quién le vende hoy?`, {}, { priceAsked: true }), []);
  check('ok: tú when the team already used it', v('calificar', 'entiendo, y a quién le vendes hoy?', {}, { reg: 'tú' }), []);
  check('ok: the phone exit', v('pedir_numero', 'me regala su número de WhatsApp y Sebastián, de nuestro equipo, le llama para verlo con usted?'), []);
  check('ok: the honest close, only with no business', v('cierre_no_califica', 'le soy honesto: esto es para quien ya tiene un negocio, y hoy no es su caso. Le deseo lo mejor en su búsqueda!', { tiene_negocio: 'no' }), []);
  check('ok: nothing to say in a silent step', [v('esperar', ''), v('alto', ''), v('pasar_a_sebastian', '')], [[], [], []]);
  check('ok: a closing line in esperar', v('esperar', 'perfecto, quedo pendiente!'), []);

  // Every rule, red on a planted fault.
  check('4a: no answer from the model', O.validateOwnerMessage(null, ctx()), ['sin respuesta del modelo']);
  check('4a: unknown step', has(v('vender', 'hola'), 'paso desconocido'), true);
  check('4a: empty message in a step that writes', v('calificar', '  '), ['mensaje vacío en un paso que escribe']);
  check('4a: a stop writes nothing', has(v('alto', 'entendido, no le escribo más.'), 'escribe en un alto'), true);
  check('4a: the handoff step carries no message', has(v('pasar_a_sebastian', 'ya le paso con Sebastián'), 'no lleva mensaje'), true);
  check('4a: a close for someone with a business', [has(v('cierre_no_califica', 'le soy honesto: hoy no es su caso.'), 'cierra a alguien que tiene negocio'), has(v('cierre_no_califica', 'le soy honesto: hoy no es su caso.', { tiene_negocio: 'no_se_sabe' }), 'cierra a alguien que tiene negocio')], [true, true]);
  check('4a: a close after a call was discussed', has(v('cierre_no_califica', 'le soy honesto: hoy no es su caso.', { tiene_negocio: 'no' }, { callDiscussed: true }), 'después de hablar de una llamada'), true);
  check('4a: over 450 characters', has(v('responder', `${'palabra '.repeat(30).trim()}.\n\n${'palabra '.repeat(30).trim()}.\n\nLe sirve?`), 'más de 450'), true);
  check('4a: over 4 paragraphs', has(v('responder', 'uno.\n\nDos.\n\nTres.\n\nCuatro.\n\nCinco?'), 'más de 4 párrafos'), true);
  check('4a: a paragraph over 260 characters', has(v('responder', `${'palabra '.repeat(34).trim()}.\n\nLe sirve?`), 'párrafo largo'), true);
  check('4a: a long block with no paragraphs', has(v('responder', `${'palabra '.repeat(14).trim()}. ${'palabra '.repeat(14).trim()}. Le sirve?`), 'bloque largo sin párrafos'), true);
  check('4a: a figure outside the approved range', has(v('responder', 'un cliente cobró 71,000 dólares en 42 días. A quién le vende?'), 'cifra fuera del rango'), true);
  check('4a: the prospect\'s own figure is not repeated', has(v('calificar', 'entiendo, cobra 2500 por proyecto. A quién le vende?'), 'cifra fuera del rango'), true);
  check('4a: the range written any other way', has(v('precio', 'va entre 3000 y 7500 dólares. A quién le vende?'), 'rango de precio mal escrito'), true);
  check('4a: the price when nobody asked', has(v('calificar', `va ${G.PRICE_RANGE}. A quién le vende?`), 'gives the price unasked'), true);
  check('4a: a dollar sign', has(v('responder', 'el monto en $ lo vemos en la llamada. A quién le vende?'), 'signo de dólar'), true);
  check('4a: the link outside its step', has(v('proponer_llamada', `agende aquí: ${BOOKING}`, {}, { gate: { ok: true } }), 'enlace fuera del paso'), true);
  check('4a: the link without the prospect\'s yes', has(v('enviar_calendario', `perfecto, aquí agenda: ${BOOKING}`), 'enlace sin el sí'), true);
  check('4a: the calendar step without the link', has(v('enviar_calendario', 'perfecto, ya le paso el calendario.', {}, { gate: { ok: true } }), 'enviar_calendario sin enlace'), true);
  check('4a: the link as the first thing', has(v('enviar_calendario', `${BOOKING} ahí agenda`, {}, { gate: { ok: true } }), 'empieza con el enlace'), true);
  check('4a: another link', has(v('responder', 'mire https://example.com/caso y me cuenta?'), 'unexpected link'), true);
  check('4a: says he looked at the profile', has(v('calificar', 'revisé su perfil y se ve bien. A quién le vende?'), 'revisó su perfil'), true);
  check('4a: says he saw something he cannot open', has(v('responder', 'ya vi el video que me mandó. A quién le vende?'), 'vio algo que no puede abrir'), true);
  check('4a: voseo', has(v('calificar', 'contame, a quién le vendés?'), 'voseo'), true);
  check('4a: tú in a usted chat', has(v('calificar', 'entiendo, y a quién le vendes? tienes clientes hoy'), 'uses tú'), true);
  check('4a: tú and usted mixed', has(v('calificar', 'le soy honesto, tu caso me interesa. Tienes clientes hoy?', {}, { reg: 'tú' }), 'mezcla tú y usted'), true);
  check('4a: Max speaks of himself in masculine', has(v('responder', 'le soy honesta, eso lo ve Sebastián. A quién le vende?'), 'femenino'), true);
  check('4a: nothing about our machinery', has(v('responder', 'disculpe, ese mensaje fue automático. A quién le vende?'), 'mensajes automáticos'), true);
  check('4a: no conditions put to the prospect', [has(v('responder', 'esto funciona solo para quien le vende a empresas. Es su caso?'), 'condiciones'), has(v('responder', 'trabajamos a partir de 2 mil por cliente. Es su caso?'), 'condiciones'), has(v('responder', 'por lo que cuenta, su caso no encaja. Gracias!'), 'condiciones')], [true, true, true]);
  check('4a: Max names no hour, the calendar does', [has(v('proponer_llamada', 'le queda bien mañana a las 3 para la llamada?'), 'propone una hora'), has(v('confirmar_llamada_sebastian', 'perfecto, Sebastián le llama a las 10:30 am.'), 'propone una hora'), has(v('proponer_llamada', ASK), 'propone una hora')], [true, true, false]);
  check('4a: two questions', has(v('calificar', 'a qué se dedica? Y a quién le vende?'), 'dos preguntas'), true);
  check('4a: the greeting question does not count as one', has(v('saludar_calificar', 'hola Marco, cómo le va? A qué se dedica?', {}, { greeted: false }), 'dos preguntas'), false);
  check('4a: asks for a number we have', has(v('pedir_numero', 'me regala su número de WhatsApp y Sebastián le llama?', {}, { phoneKnown: true }), 'número que ya tenemos'), true);
  check('4a: asks for the number in the first message', has(v('saludar_calificar', 'hola Marco, me pasa su número de WhatsApp?', {}, { greeted: false }), 'primer mensaje'), true);
  check('4a: starts with a capital that is not a name', has(v('calificar', 'Entiendo, a quién le vende?'), 'empieza con mayúscula'), true);
  check('4a: a list', has(v('responder', 'le cuento:\n- uno\n- dos'), 'lista o título'), true);
  check('4a: the guardian\'s own rules still apply (opening mark, emoji, banned word, template phrase)', [has(v('calificar', '¿a quién le vende?'), 'opening question mark'), has(v('calificar', 'genial 🙌 a quién le vende?'), 'emoji'), has(v('calificar', 'qué ticket maneja?'), 'banned word'), has(v('responder', 'con gusto le cuento más. A quién le vende?'), 'sounds like a template')], [true, true, true, true]);
}

// ── Decision (table 3.1) ────────────────────────────────────────────────────
{
  const ans = (paso, mensaje = '', o = {}) => ({ ya_sabemos: {}, tiene_negocio: 'si', confianza: 80, paso, mensaje, razon: 'porque sí', ...o });
  const d = (o) => { const r = O.ownerDecision(o); return [r.action, r.exit, r.state]; };
  check('decision: no answer in the format, twice: Sebastián', d({ answer: null }), ['handoff', 'B', 'handoff_sent']);
  check('decision: a stop is never a message, even if the model wrote one', [d({ answer: ans('alto', 'no le escribo más') }), O.ownerDecision({ answer: ans('alto', 'no le escribo más'), problems: ['escribe en un alto'] }).message], [['stop', 'D', 'stopped'], '']);
  check('decision: a message that still breaks a rule goes to Sebastián as a suggestion', (() => { const r = O.ownerDecision({ answer: ans('calificar', 'contame'), problems: ['voseo'] }); return [r.action, r.message, r.reasons]; })(), ['handoff', 'contame', ['voseo']]);
  check('decision: something Max cannot read or answer: Sebastián, no message', d({ answer: ans('pasar_a_sebastian') }), ['handoff', 'B', 'handoff_sent']);
  check('decision: nothing to answer: wait', d({ answer: ans('esperar') }), ['silent', null, 'waiting']);
  check('decision: the second read doubts: Sebastián', (() => { const r = O.ownerDecision({ answer: ans('calificar', 'a quién le vende?'), review: { pass: false, note_es: 'ya lo contestó' } }); return [r.action, r.reasons]; })(), ['handoff', ['segunda lectura: ya lo contestó']]);
  check('decision: a ladder question goes out', d({ answer: ans('calificar', 'a quién le vende?'), review: { pass: true } }), ['write', null, 'qualifying']);
  check('decision: a price answer and a FAQ answer keep qualifying', [d({ answer: ans('precio', 'va de 3,000 a 7,500 dólares') }), d({ answer: ans('responder', 'es un sistema en su LinkedIn') })], [['write', null, 'qualifying'], ['write', null, 'qualifying']]);
  check('decision: exit A, the three moves', [d({ answer: ans('proponer_llamada', 'le paso el calendario?') }), d({ answer: ans('enviar_calendario', 'aquí está') }), d({ answer: ans('confirmar_agenda', 'perfecto, quedó') })], [['write', 'A', 'proposed'], ['write', 'A', 'calendar_sent'], ['write', 'A', 'calendar_sent']]);
  check('decision: exit B, the number and Sebastián', [d({ answer: ans('pedir_numero', 'me regala su número?') }), d({ answer: ans('confirmar_llamada_sebastian', 'Sebastián le llama') })], [['write', 'B', 'proposed'], ['write', 'B', 'handoff_sent']]);
  check('decision: exit C, the close', d({ answer: ans('cierre_no_califica', 'hoy no es su caso', { tiene_negocio: 'no' }) }), ['write', 'C', 'no_fit']);
  check('decision: 12 messages of Max with no exit: Sebastián', [d({ answer: ans('calificar', 'y a quién le vende?'), ctx: { maxMessages: 12 } }), d({ answer: ans('proponer_llamada', 'le paso el calendario?'), ctx: { maxMessages: 12 } }), d({ answer: ans('calificar', 'y a quién le vende?'), ctx: { maxMessages: 11 } })], [['handoff', 'B', 'handoff_sent'], ['write', 'A', 'proposed'], ['write', null, 'qualifying']]);
  check('decision: every step has a state the table allows', O.STEPS.every((s) => ['qualifying', 'proposed', 'calendar_sent', 'booked', 'handoff_sent', 'handed_off', 'no_fit', 'stopped', 'human_took_over', 'waiting'].includes(O.STEP_STATE[s])), true);
}

// ── Second read, owner rules ────────────────────────────────────────────────
{
  const L = linesOf([us(20, 'a qué se dedica?'), lead(10, 'vendo software a clínicas'), us(5, 'después'), lead(1, 'otra cosa')]);
  const turn = O.leadTurns(L)[0];
  const r = O.buildOwnerReviewPrompt({ lines: L, turn, draft: 'entiendo, software para clínicas. Cómo le llegan los clientes hoy?', contactName: 'lucía', reg: 'tú' });
  check('review: the reviewer gets the owner flow, the calendar question and the range', [r.system.includes('preguntando si le pasa el enlace del calendario'), r.system.includes(G.PRICE_RANGE), r.system.includes('no un filtro')], [true, true, true]);
  // Live check 2026-12-27: without this line the reviewer stopped the honest close to a job seeker.
  check('review: the close to someone with no business is a house rule, not an error', [r.system.includes('NO tiene negocio propio'), r.system.includes('Ese cierre no es un error')], [true, true]);
  check('review: it does not get the guardian\'s flow nor any qualifying amount', [/dos horarios|coaching o servicios|REGLAS DE CALIFICACIÓN/.test(r.system), /1,000|\b600\b/.test(r.system)], [false, false]);
  check('review: one system prompt for every chat; the register goes in the user turn', [r.system === O.buildOwnerReviewPrompt({ lines: L, turn, draft: 'x', reg: 'usted' }).system, r.user.includes('Tratamiento en esta conversación: tú'), r.user.includes('Prospecto: Lucía')], [true, true, true]);
  check('review: the thread is cut at the turn and the draft goes last', [r.user.includes('vendo software a clínicas'), r.user.includes('otra cosa'), r.user.trim().endsWith('Cómo le llegan los clientes hoy?')], [true, false, true]);
  check('review: its answer is read by the guardian\'s parser', [G.parseReview('{"ya_sabemos": "vende software", "repite": false, "malinterpreta": false, "palabra_rara": false, "contexto": false, "confianza": "alta", "nota_es": ""}').pass, G.parseReview('{"repite": true, "confianza": "alta"}').pass], [true, false]);
}

// ── Ficha (step 12) and state ───────────────────────────────────────────────
{
  const ficha = { negocio: 'software para clínicas', vende_a: 'clínicas privadas', cobra: 'unos 2,000 por clínica', como_llegan: 'referidos', quien_decide: null };
  const note = O.formatFichaNote(ficha, { now: NOW });
  const parsed = triageFicha.parseFicha(note);
  check('ficha: the note is the layout the leaderboard reads, with what Max knows filled', [!!parsed, parsed && parsed.filled.includes('NEGOCIO'), parsed && parsed.filled.includes('NÚMEROS'), parsed && parsed.complete], [true, true, true, false]);
  check('ficha: nothing known, nothing counted as filled', triageFicha.parseFicha(O.formatFichaNote({}, { now: NOW })).filled, []);
  check('ficha: it says Max filled it from the chat, with the Costa Rica time', note.split('\n')[0], 'FICHA DE TRIAGE v1.2 (prellenada por Max desde el chat, 27/12 12:00; confirmar en la llamada)');
  check('ficha: what was known is never lost to a later null', O.mergeFicha({ negocio: 'software', cobra: '2,000' }, { negocio: null, vende_a: 'clínicas', cobra: '2,500' }), { negocio: 'software', vende_a: 'clínicas', cobra: '2,500', como_llegan: null, quien_decide: null });
  check('ficha: how many ladder fields are known', O.fichaFilled(ficha), 4);

  const turn = { lastAt: NOW - 5 * MIN, lastId: 'm1', text: 'sí', chan: 'instagram' };
  const row = O.nextRow(null, { decision: { action: 'write', exit: 'A', state: 'proposed' }, answer: { ya_sabemos: ficha, confianza: 85 }, turn, now: NOW });
  check('state: the first turn that reaches an exit', [row.mode, row.state, row.exit, row.exit_at, row.max_messages, row.confidence, row.last_lead_message_at, row.last_max_message_at], ['shadow', 'proposed', 'A', new Date(NOW).toISOString(), 1, 85, new Date(NOW - 5 * MIN).toISOString(), new Date(NOW).toISOString()]);
  const row2 = O.nextRow({ ...row, ficha: row.ficha }, { decision: { action: 'silent', exit: null, state: 'waiting' }, answer: { ya_sabemos: {}, confianza: 60 }, turn: { ...turn, lastAt: NOW }, now: NOW + MIN });
  check('state: a silent turn keeps the exit, its time, the count and the ficha', [row2.state, row2.exit, row2.exit_at, row2.max_messages, row2.ficha.negocio, 'last_max_message_at' in row2], ['waiting', 'A', new Date(NOW).toISOString(), 1, 'software para clínicas', false]);
  check('state: a row has only columns of the table', Object.keys(row).sort(), ['confidence', 'exit', 'exit_at', 'ficha', 'last_lead_message_at', 'last_max_message_at', 'max_messages', 'mode', 'state', 'updated_at']);
}

// ── Shadow DM ───────────────────────────────────────────────────────────────
{
  const turn = { lastAt: NOW - 5 * MIN, text: 'vendo software a clínicas <!channel> & más', chan: 'instagram' };
  const answer = { paso: 'proponer_llamada', confianza: 82 };
  const ficha = { negocio: 'software', vende_a: 'clínicas' };
  const write = O.formatShadowTurn({ turn, decision: { action: 'write', message: 'el siguiente paso sería una llamada.\n\nLe paso el calendario?', reasons: [] }, answer, review: { pass: true }, rewritten: true, firstProblems: ['dos preguntas'], ficha });
  check('shadow: what the prospect said and what Max would write', [write.includes('*Prospecto* (27/12 11:55): "vendo software a clínicas'), write.includes('*Max escribiría* · paso `proponer_llamada` · confianza 82'), write.includes('> el siguiente paso sería una llamada.\n> \n> Le paso el calendario?'), write.includes('reescrito una vez (dos preguntas)'), write.includes('Ya sabemos · negocio: software · vende a: clínicas')], [true, true, true, true, true]);
  check('shadow: nothing a prospect types becomes a Slack mention', [write.includes('<!channel>'), write.includes('&lt;!channel&gt; &amp; más')], [false, true]);
  const silent = O.formatShadowTurn({ turn, decision: { action: 'silent', message: '', reasons: ['solo dijo gracias'] }, answer: { paso: 'esperar', confianza: 50 } });
  const handoff = O.formatShadowTurn({ turn, decision: { action: 'handoff', message: 'contame', reasons: ['voseo'] }, answer: { paso: 'calificar', confianza: 70 } });
  const stop = O.formatShadowTurn({ turn, decision: { action: 'stop', message: '', reasons: ['pidió que no le escriban'] }, answer: { paso: 'alto', confianza: 0 } });
  const media = O.formatShadowTurn({ turn, decision: O.MEDIA_ONLY_DECISION });
  check('shadow: silent, handoff, stop and media each say why', [silent.includes('*Max no escribiría nada*') && silent.includes('Por qué: solo dijo gracias'), handoff.includes('*Max se lo pasaría a Sebastián*') && handoff.includes('Por qué: voseo') && handoff.includes('> contame'), stop.includes('alto') && stop.includes('Por qué: pidió que no le escriban'), media.includes('que Max no puede leer')], [true, true, true, true]);
  check('shadow contract: every kind of turn passes', [write, silent, handoff, stop, media].map((t) => O.validateShadowTurn(t).ok), [true, true, true, true, true]);
  check('shadow contract: a blank or broken turn is never posted', [O.validateShadowTurn('').ok, O.validateShadowTurn('*Prospecto* (27/12 11:55): "hola"\n*Max escribiría*').problems, O.validateShadowTurn(write.replace('software', 'undefined')).problems, O.validateShadowTurn(silent.replace(/Por qué: .*/, '')).problems], [false, ['falta el mensaje de Max'], ['texto roto'], ['falta el porqué']]);
  const parent = O.formatShadowParent({ contactName: 'lucía fernández', channel: 'instagram', ghlLink: 'https://app.example.com/c/1' });
  check('shadow parent: first name only, the channel, the link, and that nothing is sent', [parent.split('\n')[0], parent.includes('Al prospecto no se le envía nada.'), parent.includes('🔗 https://app.example.com/c/1'), parent.includes('Fernández')], [`${O.SHADOW_HEAD} · Lucía · Instagram`, true, true, false]);
  check('shadow parent: the last turn in one line', O.formatShadowParent({ contactName: 'Ana', channel: 'whatsapp', ghlLink: 'x', last: { at: NOW, action: 'handoff', step: 'pedir_numero' } }).split('\n')[2], 'Último turno (27/12 12:00): Max se lo pasaría a Sebastián (`pedir_numero`)');
  check('shadow posts are known by their tag, emoji or shortcode', [O.isShadowPost(parent), O.isShadowPost(`:dark_sunglasses: ${O.SHADOW_TAG} · Ana`), O.isShadowPost('CLARITY BRIEF'), O.isShadowPost(null)], [true, true, false, false]);
  check('shadow ficha: shown as it would be written, and it says it is not written', [O.formatShadowFicha(ficha, { now: NOW }).includes('en sombra no se escribe'), O.formatShadowFicha(ficha, { now: NOW }).includes('Vende: software a: clínicas')], [true, true]);
}

// ── Wiring in index.js ──────────────────────────────────────────────────────
{
  const SRC = fs.readFileSync(path.join(__dirname, '..', 'index.js'), 'utf8');
  const start = SRC.indexOf('// ─── GUARDIAN CONVERSATION OWNER');
  const end = SRC.indexOf('// ─── end guardian conversation owner');
  const S = start > 0 && end > start ? SRC.slice(start, end) : '';
  check('index: the owner section exists', S.length > 2000, true);
  check('index: the pass is a cron through the wrapper, every 5 minutes, Costa Rica time', /cron\.schedule\('\*\/5 \* \* \* \*', wrapCronJob\('runGuardianOwnerCheck', [^\n]*\{ timezone: 'America\/Costa_Rica' \}\);/.test(S), true);
  check('index: the liveness audit knows it', /runGuardianOwnerCheck:\s+'\*\/5 \* \* \* \*',/.test(SRC), true);
  check('index: off by default, and the guardian kill switch stops it too', [/const GUARDIAN_OWNER = guardianOwner\.ownerMode\(process\.env\.GUARDIAN_OWNER\);/.test(S), /GUARDIAN_OWNER\.mode !== 'off' && !guardianDisabled\(\)/.test(S), /if \(!guardianOwnerActive\(\)\) return;/.test(S)], [true, true, true]);
  check('index: one pass at a time', /if \(guardianOwnerRunning\) return;/.test(S), true);
  // Shadow: nothing reaches a lead, GHL is only read, and only Ron is told.
  check('index: shadow sends nothing through GHL and writes nothing on the contact', /conversations\/messages['"`]|method:\s*'(POST|PUT|DELETE)'|guardianSendApproved|guardian_claim_send|ghlAddContactTag|writeGhlContactFieldsByName|igGuideAssignInGhl|ghlMoveOpportunityStage|\/notes/.test(S), false);
  check('index: the only place a Slack message starts is Ron\'s DM', [(S.match(/channel: RON_SLACK_ID/g) || []).length >= 2, /GUARDIAN_SETTER_SLACK_ID|AGENT_CHANNEL|postToSlack\(/.test(S)], [true, false]);
  check('index: shadow rows are never open cards and never the guardian\'s kinds', [/kind: 'owner'/.test(S), /status: 'skipped'/.test(S), /mode: 'owner_shadow'/.test(S), /status: '(drafted|signal|approved|sent)'/.test(S)], [true, true, true, false]);
  check('index: the guardian\'s numbers leave owner rows out', /const all = \(rows \|\| \[\]\)\.filter\(\(r\) => r\.kind !== 'owner'\);/.test(SRC), true);
  check('index: the whole conversation is read, and a page that fails is an error, never a shorter chat', [/async function guardianOwnerThread\(/.test(S), /ghlGetFullConversationMessages|ghlGetConversationMessages|THREAD_MAX_MESSAGES/.test(S)], [true, false]);
  check('index: the writer and the reviewer are logged apart from the guardian', [/'guardian_owner_writer'/.test(S), /'guardian_owner_reviewer'/.test(S)], [true, true]);
  check('index: the turn is checked in code before anything is told', [/guardianOwner\.finalizeOwnerMessage\(/.test(S), /guardianOwner\.validateOwnerMessage\(/.test(S), /guardianOwner\.ownerDecision\(/.test(S), /guardianOwner\.validateShadowTurn\(/.test(S)], [true, true, true, true]);
  check('index: the morning brief does not list shadow posts as pending', /guardianOwner\.isShadowPost\(m\.text\)/.test(SRC), true);
  // The section runs only in production, so a name that does not exist would
  // first show up there as a failed pass. Every helper it calls is declared.
  const NAMES = ['guardian', 'guardianVoice', 'guardianVoiceTranscripts', 'GUARDIAN_VOICE_NOTES', 'GUARDIAN_FAQ', 'GUARDIAN_OFF_TAG', 'guardianDisabled', 'guardianLog',
    'hotSearchConversations', 'hotReadKnowledge', 'hotParse', 'hotReplies', 'upsertKnowledge', 'loadActiveClientEmails', 'igGuideHeldConversations', 'ghlGetContact',
    'ghlLocationCustomFields', 'ghlFetchJson', 'ghlContactLink', 'firstTouchAdLib', 'igAdText', 'strikeIsAutomatedBody', 'IG_GUIDE_MAX_GHL_USER_ID', 'PERSONAL_CONTACT_TAG',
    'RON_SLACK_ID', 'slack', 'supabase', 'anthropic', 'MODEL_AGENT', 'THINKING_OFF', 'logLlmFromAnthropicResponse', 'cron', 'wrapCronJob',
    'guardianOwnerThread', 'guardianOwnerSegmentOf', 'guardianOwnerWrite', 'guardianOwnerReview', 'guardianOwnerDecide', 'guardianOwnerTurn', 'guardianOwnerRecord',
    'guardianOwnerRun', 'guardianOwnerFailureState', 'runGuardianOwnerCheck', 'guardianOwnerActive'];
  const declared = (n) => new RegExp(`(^|\\n)\\s*(async function|function|const|let|var) (\\{[^}\\n]*\\b${n}\\b[^}\\n]*\\}|${n})\\b`).test(SRC);
  check('index: every helper the section calls is declared', NAMES.filter((n) => !declared(n)), []);
  const used = [...new Set((S.match(/\bguardianOwner\.(?!js\b)[A-Za-z_]+/g) || []).map((s) => s.split('.')[1]))];
  check('index: the section does call the rules', used.length >= 15, true);
  // One dead GHL conversation must not fail every pass; GHL refusing them all must.
  check('index: a gone conversation is set aside, and several with none read fail the pass',
    [/if \(!guardianOwner\.isGoneConversation\(err\)\) throw err;/.test(S), S.includes("skip('conversation_gone')"), /if \(gone\.length >= 2 && !stats\.read\) \{[\s\S]{0,160}throw new Error\(`GHL refused every conversation read/.test(S)], [true, true, true]);
  check('index: every rule the section calls is exported by the lib', used.filter((n) => !(n in O)), []);
  check('index: the lib functions the section uses from the guardian and the voice notes exist', [typeof G.guardianScreen, typeof G.parseReview, typeof G.reviewMark, typeof G.crDay, typeof require('../lib/voiceNotes').voiceAttachment, typeof require('../lib/voiceNotes').applyTranscripts, typeof require('../lib/firstTouchAd').firstTouchAd, typeof require('../lib/igAdText').isMarked, typeof require('../lib/hotReplies').nextFailureState], Array(9).fill('function'));
  const mig = fs.readFileSync(path.join(__dirname, '..', 'migrations', '029_guardian_conversations.sql'), 'utf8');
  check('migration: the table, RLS on, explicit grants, no delete', [/CREATE TABLE IF NOT EXISTS guardian_conversations/.test(mig), /ENABLE ROW LEVEL SECURITY/.test(mig), /GRANT SELECT, INSERT, UPDATE ON guardian_conversations TO/.test(mig), /\bDELETE\b/.test(mig.replace(/^--.*$/gm, ''))], [true, true, true, false]);
  check('migration: every state the code writes is allowed', Object.values(O.STEP_STATE).every((s) => mig.includes(`'${s}'`)), true);
}

if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
console.log('\nall checks passed');
