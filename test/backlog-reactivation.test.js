// Rules test for the backlog reactivation (WhatsApp templates).  Run:  node test/backlog-reactivation.test.js
// Spec: ~/automations/ops/recipes/backlog-reactivation-whatsapp.md. Every name,
// phone and email is made up (public repo).
const br = require('../lib/backlogReactivation');

let failures = 0;
function check(label, actual, expected) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  if (!ok) { failures++; console.error(`FAIL ${label}\n  expected: ${JSON.stringify(expected)}\n  actual:   ${JSON.stringify(actual)}`); }
  else console.log(`ok   ${label}`);
}

const DAY = 864e5;
const NOW = Date.parse('2026-11-06T15:30:00.000Z');
const S = br.CONFIG.stages;
let n = 0;
const card = (over = {}, ct = {}) => ({
  id: `opp${++n}`, contactId: over.contactId || `ct${n}`, pipelineId: br.CONFIG.pipelineId, status: 'open',
  pipelineStageId: S.STRIKE_1, lastStageChangeAt: new Date(NOW - 40 * DAY).toISOString(), ...over,
  contact: { phone: '+50600000000', email: `p${n}@example.test`, tags: [], ...ct },
});

// Selection
{
  const r = br.selectBacklog([
    card({ lastStageChangeAt: new Date(NOW - 90 * DAY).toISOString(), contactId: 'old' }),
    card({ lastStageChangeAt: new Date(NOW - 20 * DAY).toISOString(), contactId: 'fresh' }),
    card({ lastStageChangeAt: new Date(NOW - 50 * DAY).toISOString(), contactId: 'mid' }),
  ], { now: NOW, limit: 2 });
  check('newest silence first, capped at the daily limit', r.picked.map((o) => o.contactId), ['fresh', 'mid']);
  check('eligible counts everything that could go', r.eligible, 3);
}
{
  const clients = new Set(['client@example.test']);
  const r = br.selectBacklog([
    card({}, { phone: '' }),
    card({ lastStageChangeAt: new Date(NOW - 5 * DAY).toISOString() }),
    card({ pipelineStageId: '93de6a09-78a4-4253-bea4-c1528ed6f2b3' }), // New Lead
    card({ pipelineStageId: '8c01f7d1-bfe4-432d-8791-b85e24372ff0' }), // Hot Strike
    card({}, { tags: ['reactivacion-backlog'] }),
    card({}, { tags: ['Reactivacion-Cerrada'] }),
    card({}, { tags: ['personal'] }),
    card({}, { tags: ['guardian-off'] }),
    card({}, { email: 'client@example.test' }),
    card({ status: 'lost' }),
    card({ contactId: 'dup' }), card({ contactId: 'dup' }),
  ], { now: NOW, limit: 100, clientEmails: clients });
  check('only the one valid duplicate goes', r.picked.length, 1);
  check('skip reasons are counted', r.skips, {
    no_phone: 1, recent: 1, stage_out_of_scope: 2, already_enrolled: 2, personal: 1, blocked_tag: 1, client: 1, not_open: 1, duplicate_or_empty: 1,
  });
}
check('all four stages are in scope', [S.INITIAL_CONTACT, S.STRIKE_1, S.STRIKE_2, S.STRIKE_3].map((s) => br.selectBacklog([card({ pipelineStageId: s })], { now: NOW, limit: 5 }).picked.length), [1, 1, 1, 1]);

// Health
{
  const at = NOW - 30 * 60 * 60 * 1000; // tagged 30 h ago
  const ids = Array.from({ length: 25 }, (_, i) => `h${i}`);
  const enrolled = ids.map((contactId) => ({ contactId, at }));
  const allSent = new Map(ids.map((id) => [id, { at: at + 3600e3, status: 'read' }]));
  check('all delivered is green', br.evaluateHealth(enrolled, allSent, NOW).level, 'green');

  const someFailed = new Map(allSent); ['h0', 'h1', 'h2'].forEach((id) => someFailed.set(id, { at, status: 'failed' }));
  check('12% failed is yellow', br.evaluateHealth(enrolled, someFailed, NOW).level, 'yellow');

  const manyFailed = new Map(allSent); ids.slice(0, 6).forEach((id) => manyFailed.set(id, { at, status: 'failed' }));
  check('24% failed is red', br.evaluateHealth(enrolled, manyFailed, NOW).level, 'red');

  const missing = new Map(allSent); ['h0', 'h1'].forEach((id) => missing.delete(id));
  check('8% with no strike 1 after a day is red', br.evaluateHealth(enrolled, missing, NOW).level, 'red');

  check('a contact tagged 2 h ago is not judged yet', br.evaluateHealth([{ contactId: 'x', at: NOW - 2 * 3600e3 }], new Map(), NOW).checked, 0);
  check('below warmup, a few failures stay green', br.evaluateHealth([{ contactId: 'a', at }, { contactId: 'b', at }], new Map([['a', { at, status: 'failed' }], ['b', { at, status: 'read' }]]), NOW).level, 'green');
  check('below warmup, nothing sent at all is red', br.evaluateHealth([{ contactId: 'a', at }, { contactId: 'b', at }], new Map(), NOW).level, 'red');
}

// Verdict line
{
  const green = br.verdictLine({ mode: 'live', picked: 100, eligible: 1770, health: { level: 'green', checked: 0 }, paused: null });
  check('green line starts with the verdict and has the real numbers', /^✅ ALL GREEN · .*100 etiquetados hoy, 1670 pendientes/.test(green), true);
  const pausedLine = br.verdictLine({ mode: 'live', picked: 0, eligible: 0, health: { level: 'red', checked: 25, delivered: 19, failed: 6, missing: 0, reasons: ['24% de plantillas fallidas'] }, paused: '24% de plantillas fallidas' });
  check('a pause says nobody was tagged', /^⚠️ ISSUES · .*en pausa.*No se etiquetó a nadie hoy\./.test(pausedLine), true);
  check('no em dash in any line', /—/.test(green + pausedLine), false);
}

// Situation pool (Ron, 2026-11-10): the thread decides the message.
{
  const msg = (direction, body, i, type = 'TYPE_WHATSAPP') => ({ direction, body, messageType: type, dateAdded: new Date(NOW - (100 - i) * 3600e3).toISOString() });
  const auto = (b) => /gracias por comunicarte/i.test(b);
  check('no reply from the lead is sin_respuesta', br.ruleSituation([msg('outbound', 'Hola', 1)]), 'sin_respuesta');
  check('only a business auto-reply is still sin_respuesta', br.ruleSituation([msg('outbound', 'Hola', 1), msg('inbound', 'Gracias por comunicarte con Ferretería Ana', 2)], { isAutomatedBody: auto }), 'sin_respuesta');
  check('a price question is pregunto_precio', br.ruleSituation([msg('inbound', 'Info', 1), msg('outbound', 'Claro', 2), msg('inbound', 'Y cuánto cuesta?', 3)]), 'pregunto_precio');
  check('anything else goes to the model', br.ruleSituation([msg('inbound', 'Tengo una agencia de seguros en Heredia', 1)]), null);
  check('activity rows never count as the lead', br.ruleSituation([{ direction: 'inbound', body: 'Opportunity created', messageType: 'TYPE_ACTIVITY_OPPORTUNITY', dateAdded: new Date().toISOString() }]), 'sin_respuesta');
  check('model answer parsed', br.parseSituation('conto_negocio'), 'conto_negocio');
  check('model answer with noise parsed', br.parseSituation(' Etiqueta: respondio_poco.'), 'respondio_poco');
  check('unknown model answer is null, never a guess', br.parseSituation('no sé'), null);
  const prompt = br.buildSituationPrompt([msg('outbound', 'Hola, a qué se dedica?', 1), msg('inbound', 'Vendo seguros', 2)]);
  check('prompt carries the thread with roles', /NOSOTROS: Hola, a qué se dedica\?\nPROSPECTO: Vendo seguros/.test(prompt), true);
  check('prompt has no em dash', /—/.test(prompt), false);
  const dry = br.verdictLine({ mode: 'dry_run', picked: 100, eligible: 1583, health: { level: 'green', checked: 0 }, paused: null, situations: { sin_respuesta: 25, respondio_poco: 19, conto_negocio: 20, pregunto_precio: 36 }, closed: 3 });
  check('dry run says what it would do, not what it did', /se etiquetarían 100 hoy, 1483 pendientes\. Situación: sin_respuesta 25, respondio_poco 19, conto_negocio 20, pregunto_precio 36\. Se moverían a Lost: 3\./.test(dry), true);
  check('live run says what it did', /100 etiquetados hoy/.test(br.verdictLine({ mode: 'live', picked: 100, eligible: 200, health: { level: 'green', checked: 0 }, paused: null })), true);
}

// Health is measured from the TAG time (2026-11-17): the run row is logged when
// the run ends, after the workflow already sent strike 1, so the log time read
// every strike 1 as missing and paused the campaign on 2026-11-16.
{
  const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('run row records started_at', /backlog_react_run'[\s\S]{0,200}started_at: new Date\(now\)\.toISOString\(\)/.test(SRC), true);
  check('health reads started_at, falls back a run timeout before the log', /r\.output\?\.started_at \? Date\.parse\(r\.output\.started_at\) : Date\.parse\(r\.created_at\) - BACKLOG_REACT_RUN_TIMEOUT_MS/.test(SRC), true);
}

// Email track (Ron, 2026-11-24): never-replied leads with an email get the
// strikes by email; stop rule on spam complaints and bounces over 2%.
{
  const on = { emailEnabled: true };
  check('email: never replied with an address goes to email', br.pickChannel({ ...on, situation: 'sin_respuesta', email: 'a@example.test' }), 'email');
  check('email: off track stays on WhatsApp', br.pickChannel({ situation: 'sin_respuesta', email: 'a@example.test' }), 'whatsapp');
  check('email: other situations stay on WhatsApp', ['respondio_poco', 'conto_negocio', 'pregunto_precio'].map((s) => br.pickChannel({ ...on, situation: s, email: 'a@example.test' })), ['whatsapp', 'whatsapp', 'whatsapp']);
  check('email: no address stays on WhatsApp', br.pickChannel({ ...on, situation: 'sin_respuesta', email: '  ' }), 'whatsapp');
  check('email: address on DND stays on WhatsApp', br.pickChannel({ ...on, situation: 'sin_respuesta', email: 'a@example.test', emailDndActive: true }), 'whatsapp');
  check('email: paused track holds the lead', br.pickChannel({ ...on, situation: 'sin_respuesta', email: 'a@example.test', emailPaused: true }), 'hold');
  check('email: paused track does not hold other situations', br.pickChannel({ ...on, situation: 'pregunto_precio', email: 'a@example.test', emailPaused: true }), 'whatsapp');
}
{
  check('dnd: unsubscribe link', br.classifyEmailDnd({ status: 'active', message: 'User clicked on the unsubscribe link', code: 105 }), 'unsubscribe');
  check('dnd: no longer want', br.classifyEmailDnd({ status: 'active', message: 'I no longer want to receive these emails', code: 105 }), 'unsubscribe');
  check('dnd: inactive merge is nothing', br.classifyEmailDnd({ status: 'inactive', message: 'Updated by contact merge', code: 103 }), null);
  check('dnd: missing is nothing', br.classifyEmailDnd(undefined), null);
  check('dnd: spam complaint', br.classifyEmailDnd({ status: 'active', message: 'Marked as spam by recipient' }), 'complaint');
  check('dnd: hard bounce', br.classifyEmailDnd({ status: 'active', message: 'Hard bounced' }), 'bounce');
  check('dnd: unknown active reason', br.classifyEmailDnd({ status: 'active', message: 'Set by user' }), 'other');
}
{
  const old = NOW - 2 * DAY;
  const rows = (sent, bounced = 0, extra = {}) => Array.from({ length: sent }, (_, i) => ({ contactId: `e${i}`, at: old, sent: true, dndKind: i < bounced ? 'bounce' : null, ...extra }));
  check('email health: clean run is green', br.evaluateEmailHealth(rows(30), NOW).level, 'green');
  check('email health: 1 bounce of 30 is green', br.evaluateEmailHealth(rows(30, 1), NOW).level, 'green');
  const two = br.evaluateEmailHealth(rows(30, 2), NOW);
  check('email health: 2 bounces of 30 is red', [two.level, two.reasons], ['red', ['2 rebotes de 30 correos']]);
  check('email health: 2 bounces of 120 is green', br.evaluateEmailHealth(rows(120, 2), NOW).level, 'green');
  check('email health: 3 bounces of 120 is red', br.evaluateEmailHealth(rows(120, 3), NOW).level, 'red');
  const spam = rows(30); spam[5].dndKind = 'complaint';
  const s = br.evaluateEmailHealth(spam, NOW);
  check('email health: one spam complaint is red', [s.level, s.complaints, s.reasons], ['red', 1, ['1 quejas de spam']]);
  const unsub = rows(30); for (let i = 0; i < 10; i++) unsub[i].dndKind = 'unsubscribe';
  const u = br.evaluateEmailHealth(unsub, NOW);
  check('email health: unsubscribes are reported, never red', [u.level, u.unsubscribed], ['green', 10]);
  const unsent = rows(30); unsent[0].dndKind = 'bounce'; unsent[0].sent = false; unsent[1].dndKind = 'bounce'; unsent[1].sent = false;
  check('email health: a bounce without a send does not count', br.evaluateEmailHealth(unsent, NOW).bounced, 0);
  // 2026-11-27: GHL silently skipped 2 of 39 addresses; that alone paused the track.
  const missing = [...rows(37), ...Array.from({ length: 2 }, (_, i) => ({ contactId: `m${i}`, at: old, sent: false, dndKind: null }))];
  const m = br.evaluateEmailHealth(missing, NOW);
  check('email health: 2 of 39 missing stays green, counts reported', [m.level, m.missing, m.due, m.sent, m.reasons], ['green', 2, 39, 37, []]);
  const many = [...rows(10), ...Array.from({ length: 20 }, (_, i) => ({ contactId: `n${i}`, at: old, sent: false, dndKind: null }))];
  check('email health: many missing but some sent stays green', br.evaluateEmailHealth(many, NOW).level, 'green');
  const none = Array.from({ length: 39 }, (_, i) => ({ contactId: `z${i}`, at: old, sent: false, dndKind: null }));
  check('email health: every due lead missing is red', br.evaluateEmailHealth(none, NOW).reasons, ['ninguno de 39 contactos recibió el correo 1']);
  const spamPlusMissing = [...rows(37), { contactId: 'x', at: old, sent: false, dndKind: null }]; spamPlusMissing[0].dndKind = 'complaint';
  check('email health: complaint still red with some missing', br.evaluateEmailHealth(spamPlusMissing, NOW).reasons, ['1 quejas de spam']);
  const fresh = Array.from({ length: 30 }, (_, i) => ({ contactId: `f${i}`, at: NOW - 2 * 3600e3, sent: false, dndKind: null }));
  check('email health: unsent inside the grace period is not missing', br.evaluateEmailHealth(fresh, NOW).level, 'green');
  const few = Array.from({ length: 5 }, (_, i) => ({ contactId: `w${i}`, at: old, sent: false, dndKind: null }));
  check('email health: all missing below warmup is red', br.evaluateEmailHealth(few, NOW).reasons, ['ninguno de 5 contactos recibió el correo 1']);
}
{
  const r = br.selectBacklog([card({ contactId: 'mailed' }, { tags: ['reactivacion-email'] }), card({ contactId: 'free' })], { now: NOW, limit: 5 });
  check('email tag counts as already enrolled', [r.picked.map((o) => o.contactId), r.skips.already_enrolled], [['free'], 1]);
  check('email track points at the published GHL email workflow', br.CONFIG.emailWorkflowId, '7cd53bce-2f61-42c7-801d-6e068af703a6');
}
{
  const base = { mode: 'live', picked: 150, eligible: 900, health: { level: 'green', checked: 0 }, paused: null };
  check('verdict without email is unchanged', br.verdictLine(base), '✅ ALL GREEN · Reactivación backlog (live): 150 etiquetados hoy, 750 pendientes.');
  check('verdict with email adds the email part', br.verdictLine({ ...base, email: { tagged: 38, health: { sent: 76, bounced: 1, complaints: 0, unsubscribed: 2, missing: 0 }, paused: null } }),
    '✅ ALL GREEN · Reactivación backlog (live): 150 etiquetados hoy, 750 pendientes. Correo (sin respuesta): 38 etiquetados hoy. Correos: 76 enviados, 1 rebotes, 0 quejas, 2 bajas.');
  check('verdict says when the email track is paused', /Correo en pausa: 1 quejas de spam\.$/.test(br.verdictLine({ ...base, email: { tagged: 0, health: null, paused: '1 quejas de spam' } })), true);
  const SRC = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: email leads get the email tag, not the WhatsApp one', /channel === 'email'\) \{\s*await ghlAddContactTag\(o\.contactId, backlogReact\.CONFIG\.emailTag\)/.test(SRC), true);
  check('index: tagged stays WhatsApp-only, email leads logged apart', /tagged_email: taggedEmail/.test(SRC), true);
  check('index: inCampaign covers the email tag', /t\.includes\(backlogReact\.CONFIG\.emailTag\)/.test(SRC), true);
  check('index: a red email check only writes in live mode', /if \(!emailPaused && emailHealth\.level === 'red'\) \{\s*emailPaused = [^\n]+\n\s*if \(mode === 'live'\)/.test(SRC), true);
  check('index: the run walks candidates with takeUntilCap', /backlogReact\.takeUntilCap\(picked, async \(o\) =>/.test(SRC), true);
  check('index: a held lead returns hold, not a slot', /if \(channel === 'hold'\) \{ emailHeld\+\+; return 'hold'; \}/.test(SRC), true);
  check('index: candidates fetched up to 4x the limit', /selectBacklog\(cards, \{ now, limit: maxExamined,/.test(SRC), true);
}
// Email 1 never left: the lead goes to WhatsApp (Ron, 2026-12-03).
{
  const AT = NOW - 24 * 3600e3;
  const after = new Date(AT + 3600e3).toISOString(), before = new Date(AT - DAY).toISOString();
  const contact = { phone: '+50600000000', email: 'bad@example.test', tags: ['reactivacion-email'] };
  const open = { status: 'open', pipelineStageId: S.STRIKE_1 };
  const v = (over = {}) => br.emailFallbackVerdict({ at: AT, now: NOW, messages: [], contact, card: open, ...over });
  const msg = (o) => ({ dateAdded: after, body: 'x', ...o });
  check('fallback: no Email 1 a day later goes to WhatsApp', v(), 'whatsapp');
  check('fallback: an email that went out stays', v({ messages: [msg({ messageType: 'TYPE_EMAIL', direction: 'outbound', source: 'workflow' })] }), 'sent');
  // GHL flips the whole thread to inbound when the lead answers.
  check('fallback: a lead who answered the email is never messaged', v({ messages: [msg({ messageType: 'TYPE_EMAIL', direction: 'inbound', source: 'workflow' })] }), 'sent');
  check('fallback: a reply on another channel keeps the lead out', v({ messages: [msg({ messageType: 'TYPE_WHATSAPP', direction: 'inbound' })] }), 'in_conversation');
  check('fallback: a person writing keeps the lead out', v({ messages: [msg({ messageType: 'TYPE_WHATSAPP', direction: 'outbound', source: 'app' })] }), 'in_conversation');
  check('fallback: a failed message from a person also counts', v({ messages: [msg({ messageType: 'TYPE_WHATSAPP', direction: 'outbound', source: 'app', status: 'failed' })] }), 'in_conversation');
  check('fallback: old messages do not count', v({ messages: [msg({ messageType: 'TYPE_WHATSAPP', direction: 'inbound', dateAdded: before })] }), 'whatsapp');
  check('fallback: an activity row does not count', v({ messages: [msg({ messageType: 'TYPE_ACTIVITY_OPPORTUNITY', direction: 'outbound', source: 'app' })] }), 'whatsapp');
  check('fallback: a failed read is unknown, not unsent', [v({ messages: null }), v({ contact: null })], ['unread', 'unread']);
  check('fallback: waits half a day', v({ at: NOW - 3600e3 }), 'too_soon');
  check('fallback: already on WhatsApp or closed', [v({ contact: { ...contact, tags: ['reactivacion-email', 'reactivacion-backlog'] } }), v({ contact: { ...contact, tags: ['reactivacion-email', 'reactivacion-cerrada'] } })], ['already', 'already']);
  check('fallback: tags that block', [v({ contact: { ...contact, tags: ['reactivacion-email', 'personal'] } }), v({ contact: { ...contact, tags: ['reactivacion-email', 'won-deal'] } }), v({ contact: { ...contact, tags: [] } })], ['blocked_tag', 'blocked_tag', 'not_in_track']);
  check('fallback: no phone, client, DND', [v({ contact: { ...contact, phone: '' } }), v({ clientEmails: new Set(['bad@example.test']) }), v({ contact: { ...contact, dnd: true } }), v({ contact: { ...contact, dndSettings: { WhatsApp: { status: 'active' } } } })], ['no_phone', 'client', 'dnd', 'dnd']);
  check('fallback: needs an open card in a campaign stage', [v({ card: null }), v({ card: { ...open, status: 'lost' } }), v({ card: { ...open, pipelineStageId: 'other' } })], ['no_open_card', 'no_open_card', 'no_open_card']);
  const run = (at, n, miss) => Array.from({ length: n }, (_, i) => ({ contactId: `${at}-${i}`, at, sent: i >= miss }));
  check('fallback candidates: only the missing ones', br.emailFallbackCandidates(run(AT, 145, 13), NOW).length, 13);
  check('fallback candidates: a broken day falls back nobody', br.emailFallbackCandidates(run(AT, 100, 60), NOW).length, 0);
  check('fallback candidates: one broken day does not stop another', br.emailFallbackCandidates([...run(AT, 100, 60), ...run(AT - DAY, 39, 2)], NOW).length, 2);
  check('fallback candidates: today is too soon', br.emailFallbackCandidates(run(NOW - 3600e3, 40, 2), NOW).length, 0);
  check('verdict reports the fallback', / 13 con correo inválido pasaron a WhatsApp\.$/.test(br.verdictLine({ mode: 'live', picked: 150, eligible: 900, health: { level: 'green', checked: 0 }, paused: null, email: { tagged: 59, health: null, paused: null, fallback: 13 } })), true);
  const SRC2 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  const block = SRC2.slice(SRC2.indexOf('const emailToWhatsapp = []'), SRC2.indexOf('const walk = await backlogReact.takeUntilCap'));
  check('index: leaves the email workflow before the WhatsApp tag', block.indexOf("method: 'DELETE'") > 0 && block.indexOf("method: 'DELETE'") < block.indexOf('CONFIG.enrolTag'), true);
  check('index: a failed removal stops the move', /if \(!res\.ok\) throw/.test(block), true);
  check('index: fallback writes only in live mode', /verdict === 'whatsapp' && mode === 'live'/.test(block), true);
  check('index: fallback leads use slots of the limit', /\}, limit - emailToWhatsapp\.length, maxExamined\)/.test(SRC2), true);
}
// Email 1's own delivery status (Ron, 2026-12-08: the DND flag alone missed bounces).
{
  check('record: delivered, opened, clicked are fine', ['delivered', 'opened', 'clicked', 'sent', ''].map((s) => br.classifyEmailRecord(s)), [null, null, null, null, null]);
  check('record: bounce-like statuses', ['bounced', 'undelivered', 'failed', 'rejected', 'dropped'].map((s) => br.classifyEmailRecord(s)), ['bounce', 'bounce', 'bounce', 'bounce', 'bounce']);
  check('record: lack of funds is the account, not the address', br.classifyEmailRecord('failed', 'Insufficient funds to send email'), 'account');
  check('record: spam complaint', [br.classifyEmailRecord('complained'), br.classifyEmailRecord('delivered', { reason: 'marked as spam' })], ['complaint', 'complaint']);
  const old = NOW - 3 * DAY;
  const rows = (n, kind) => Array.from({ length: n }, (_, i) => ({ contactId: `${kind || 'ok'}${i}`, at: old, sent: true, dndKind: null, recordKind: kind || null }));
  check('health: two record bounces under 50 sent is red', br.evaluateEmailHealth([...rows(28), ...rows(2, 'bounce')], NOW).reasons, ['2 rebotes de 30 correos']);
  check('health: 1 record bounce of 30 stays green', br.evaluateEmailHealth([...rows(29), ...rows(1, 'bounce')], NOW).level, 'green');
  check('health: a record complaint is red', br.evaluateEmailHealth([...rows(29), ...rows(1, 'complaint')], NOW).reasons, ['1 quejas de spam']);
  const acct = br.evaluateEmailHealth([...rows(30), ...rows(20, 'account')], NOW);
  check('health: account refusals are reported, not bounces, not sent', [acct.level, acct.bounced, acct.sent, acct.accountRefused], ['green', 0, 30, 20]);
  const both = [...rows(28), { contactId: 'x', at: old, sent: true, dndKind: 'bounce', recordKind: 'bounce' }];
  check('health: DND and record on the same lead count once', br.evaluateEmailHealth(both, NOW).bounced, 1);
  const T = NOW - DAY;
  const recs = [
    { id: 'r3', direction: 'outbound', status: 'opened', dateAdded: new Date(T + 2 * DAY).toISOString() },
    { id: 'r0', direction: 'outbound', status: 'delivered', dateAdded: new Date(T - 30 * DAY).toISOString() },
    { id: 'r1', direction: 'outbound', status: 'bounced', dateAdded: new Date(T + 1000).toISOString() },
    { id: 'r2', direction: 'inbound', status: '', dateAdded: new Date(T + 3600e3).toISOString() },
  ];
  check('first outbound record: earliest after the tag, any order', br.firstOutboundRecord(recs, T).id, 'r1');
  check('first outbound record: none', br.firstOutboundRecord([], T), null);
  check('verdict reports account refusals apart', / 3 rechazados por la cuenta de GHL \(no son rebotes\)\./.test(br.verdictLine({ mode: 'live', picked: 150, eligible: 900, health: { level: 'green', checked: 0 }, paused: null, email: { tagged: 40, health: { sent: 50, bounced: 0, complaints: 0, unsubscribed: 0, missing: 0, accountRefused: 3 }, paused: null } })), true);
  const SRC3 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: email health reads the record status', /row\.recordKind = first && first\.record \? backlogReact\.classifyEmailRecord\(first\.record\.status, first\.record\.error\)/.test(SRC3), true);
  check('index: a failed record read is unknown, not a bounce', /catch \(err\) \{ return null; \}/.test(SRC3.slice(SRC3.indexOf('async function backlogReactEmailRecord'))), true);
}
// Meta refusing a recipient is not a failure (Ron, 2026-12-10: 20 of the 26
// failures that paused the campaign on 12-09 were Meta's per-person cap).
{
  const at = NOW - 2 * DAY;
  const ECO = 'In order to maintain a healthy ecosystem engagement, the message failed to be delivered.';
  const NOWA = 'Message Undeliverable - Unable to deliver message. Reasons can include: 1. The recipient phone number is not a WhatsApp phone number.';
  const EXP = "Failed to send message because this user's phone number is part of an experiment";
  const FUNDS = 'Agency has insufficient funds';
  check('classify: per-person cap', br.classifyWaFailure(ECO), 'limite_por_persona');
  check('classify: second ecosystem wording', br.classifyWaFailure('This message was not delivered to maintain healthy ecosystem engagement.'), 'limite_por_persona');
  check('classify: not on WhatsApp', br.classifyWaFailure(NOWA), 'sin_whatsapp');
  check('classify: experiment', br.classifyWaFailure(EXP), 'experimento_meta');
  check('classify: funds is ours', br.classifyWaFailure(FUNDS), null);
  check('classify: unknown or empty is ours', [br.classifyWaFailure('Template paused'), br.classifyWaFailure(null)], [null, null]);
  const batch = (spec) => {
    const enrolled = [], sends = new Map(); let i = 0;
    for (const [n, val] of spec) for (let k = 0; k < n; k++) { const id = `c${i++}`; enrolled.push({ contactId: id, at }); if (val) sends.set(id, { at, ...val }); }
    return [enrolled, sends];
  };
  // The 12-07 cohort: 119 checked, 90 delivered, 20 cap, 4 not on WhatsApp, 2 experiment, 3 missing.
  const [e1, s1] = batch([[90, { status: 'read' }], [20, { status: 'failed', error: ECO }], [4, { status: 'failed', error: NOWA }], [2, { status: 'failed', error: EXP }], [3, null]]);
  const h1 = br.evaluateHealth(e1, s1, NOW);
  check('12-07 cohort is green, refusals counted apart', [h1.level, h1.failed, h1.declined, h1.declinedBy, h1.missing], ['green', 0, 26, { limite_por_persona: 20, sin_whatsapp: 4, experimento_meta: 2 }, 3]);
  const [e2, s2] = batch([[26, { status: 'delivered' }], [4, { status: 'failed', error: FUNDS }]]);
  check('4 funds failures of 30 is yellow as before', br.evaluateHealth(e2, s2, NOW).level, 'yellow');
  const [e3, s3] = batch([[22, { status: 'delivered' }], [8, { status: 'failed', error: FUNDS }]]);
  check('8 funds failures of 30 is red as before', [br.evaluateHealth(e3, s3, NOW).level, br.evaluateHealth(e3, s3, NOW).reasons], ['red', ['27% de plantillas fallidas']]);
  const [e4, s4] = batch([[40, { status: 'delivered' }], [60, { status: 'failed', error: ECO }]]);
  const h4 = br.evaluateHealth(e4, s4, NOW);
  check('60% refused by Meta is red with its own reason', [h4.level, h4.failed, h4.reasons], ['red', 0, ['Meta rechazó el 60% de las plantillas por destinatario (el número puede estar limitado)']]);
  const [e5, s5] = batch([[70, { status: 'delivered' }], [20, { status: 'failed', error: ECO }], [10, { status: 'failed', error: 'Template paused by Meta' }]]);
  const h5 = br.evaluateHealth(e5, s5, NOW);
  check('mix: our 10% is not over the yellow line, refusals apart', [h5.level, h5.failed, h5.declined], ['green', 10, 20]);
  const [e6, s6] = batch([[70, { status: 'delivered' }], [10, { status: 'failed', error: ECO }], [20, { status: 'failed', error: 'unknown error' }]]);
  check('mix: our 20 of 100 failing still reaches red past 20%', br.evaluateHealth([...e6, { contactId: 'x', at }], new Map([...s6, ['x', { at, status: 'failed' }]]), NOW).level, 'red');
  const line = br.verdictLine({ mode: 'live', picked: 150, eligible: 500, health: h1, paused: null });
  check('verdict shows the refusals apart', / Meta rechazó 26 por destinatario \(límite por persona 20, sin WhatsApp 4, experimento de Meta 2\), no cuentan como fallos\./.test(line), true);
  const SRC3 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: the first send carries its error', /return \{ at, status: m\.status \|\| null, error: m\.error \|\| null \}/.test(SRC3), true);
}
// "backlog now" DM from Ron (2026-12-10).
{
  check('backlog now: exact phrases', ['backlog now', 'Backlog ahora', 'reactivación ahora', 'reactivacion now!', 'backlog now\n*Sent using* Claude'].map(br.isBacklogNowCommand), [true, true, true, true, true]);
  check('backlog now: a sentence about it goes to the chat model', ['how is the backlog now', 'backlog', 'run backlog now please'].map(br.isBacklogNowCommand), [false, false, false]);
  const SRC3 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: only Ron, top level, can trigger it', /userId === RON_SLACK_ID && !dmThreadTs && backlogReact\.isBacklogNowCommand\(message\.text\)/.test(SRC3), true);
  check('index: cron and DM share one run guard', /if \(backlogReactRunning\) \{ console\.log/.test(SRC3) && /backlogReactRunning = true;\s*try \{ return await runBacklogReactivationOnce/.test(SRC3), true);
}
// Daily cap counts tagged leads only (2026-12-01: held leads ate the cap, 150 fell to 49).
(async () => {
  const cands = Array.from({ length: 300 }, (_, i) => ({ id: i, kind: i % 3 === 0 ? 'hold' : 'tag' }));
  const seen = [];
  const r = await br.takeUntilCap(cands, async (c) => { seen.push(c.id); return c.kind; }, 150, 600);
  check('cap: held leads do not reduce the number tagged', [r.taken, r.held, r.examined], [150, 75, 225]);
  check('cap: stops as soon as the limit is met', seen.length, 225);
  const allHeld = Array.from({ length: 1000 }, () => ({ kind: 'hold' }));
  const h = await br.takeUntilCap(allHeld, async (c) => c.kind, 150, 600);
  check('cap: maxExamined stops a walk of held leads', [h.taken, h.examined, h.held], [0, 600, 600]);
  const mixed = [{ kind: 'skip' }, { kind: 'tag' }, { kind: 'skip' }, { kind: 'tag' }];
  const k = await br.takeUntilCap(mixed, async (c) => c.kind, 5);
  check('cap: skips do not use a slot, short list ends early', [k.taken, k.skipped, k.examined], [2, 2, 4]);
  check('cap: default maxExamined is 4x the limit', (await br.takeUntilCap(allHeld, async (c) => c.kind, 10)).examined, 40);
  // Stranded email leads go to WhatsApp (Ron, 2026-12-31).
  {
    const T = Date.parse('2026-12-31T15:30:00Z'), D = 24 * 3600 * 1000;
    const at = T - 28 * D;
    const S3 = 'e639662d-6b1b-42b5-a89d-7ebd70ca97e3';
    const ct = (over = {}) => ({ tags: ['intake-done', 'Reactivacion-Email'], phone: '+50600000000', email: 'a@example.test', ...over });
    const cardOk = { status: 'open', pipelineStageId: S3 };
    const mail = (dir, daysAfter) => ({ messageType: 'TYPE_EMAIL', source: 'workflow', direction: dir, dateAdded: new Date(at + daysAfter * D).toISOString() });
    const v = (o = {}) => br.emailFallbackVerdict({ at, now: T, messages: [mail('outbound', 0), mail('outbound', 3)], contact: ct(), card: cardOk, stranded: true, ...o });
    check('stranded: emails went out, no close after 21 days, goes to WhatsApp', v(), 'whatsapp');
    check('stranded: the same lead is NOT a fallback (email did leave)', v({ stranded: false }), 'sent');
    check('stranded: under 21 days waits', v({ at: T - 20 * D, messages: [] }), 'too_soon');
    check('stranded: a lead who answered the email stays with a person', v({ messages: [mail('inbound', 2)] }), 'in_conversation');
    check('stranded: a WhatsApp from the lead stays with a person', v({ messages: [mail('outbound', 0), { messageType: 'TYPE_WHATSAPP', direction: 'inbound', dateAdded: new Date(at + 5 * D).toISOString() }] }), 'in_conversation');
    check('stranded: closed, already on WhatsApp, blocked, no phone, no card',
      [v({ contact: ct({ tags: ['reactivacion-email', 'reactivacion-cerrada'] }) }), v({ contact: ct({ tags: ['reactivacion-email', 'reactivacion-backlog'] }) }),
        v({ contact: ct({ tags: ['reactivacion-email', 'guardian-off'] }) }), v({ contact: ct({ phone: '' }) }), v({ card: { status: 'abandoned', pipelineStageId: S3 } })],
      ['already', 'already', 'blocked_tag', 'no_phone', 'no_open_card']);
    check('stranded: an unread thread is never moved', v({ messages: null }), 'unread');
    const run = (daysAgo, out) => ({ created_at: new Date(T - daysAgo * D).toISOString(), output: { mode: 'live', started_at: new Date(T - daysAgo * D).toISOString(), ...out } });
    const rows = br.emailStrandedRows([
      run(28, { tagged_email: ['a', 'b'] }), run(22, { tagged_email: ['c', 'a'] }), run(20, { tagged_email: ['young'] }),
      run(5, { tagged_email: [], email_to_whatsapp: ['b'] }), { created_at: new Date(T - 30 * D).toISOString(), output: { mode: 'dry_run', tagged_email: ['dry'] } }, null,
    ], T);
    check('stranded rows: 21 days or more, live runs, not already moved, one a lead, oldest first', rows.map((r) => r.contactId), ['a', 'c']);
    check('stranded rows: marked stranded with the first tag time', [rows[0].stranded, rows[0].at], [true, T - 28 * D]);
    check('stranded rows: nothing in, nothing out', br.emailStrandedRows(null, T), []);
    check('precheck: no card, closed card, other column, closed tag, already on WhatsApp, not in the track',
      [br.strandedPrecheck(undefined), br.strandedPrecheck({ status: 'abandoned', pipelineStageId: S3, contact: ct() }), br.strandedPrecheck({ status: 'open', pipelineStageId: '8eff3fbb-3cc0-474f-bbe7-df4704e0a668', contact: ct() }),
        br.strandedPrecheck({ ...cardOk, contact: ct({ tags: ['reactivacion-email', 'reactivacion-cerrada'] }) }), br.strandedPrecheck({ ...cardOk, contact: ct({ tags: ['reactivacion-email', 'reactivacion-backlog'] }) }), br.strandedPrecheck({ ...cardOk, contact: ct({ tags: [] }) })],
      ['no_open_card', 'no_open_card', 'no_open_card', 'already', 'already', 'not_in_track']);
    check('precheck: a stranded lead goes on to the thread read', br.strandedPrecheck({ ...cardOk, contact: ct() }), null);
    const SRC5 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
    check('index: stranded leads use the fallback door and its daily limit', /for \(const row of paused \? \[\] : \[\.\.\.emailFallbackRows, \.\.\.emailStrandedRows\]\) \{\s*if \(emailToWhatsapp\.length >= limit\) break;/.test(SRC5), true);
    check('index: the verdict knows the row is stranded', /stranded: !!row\.stranded \}\)/.test(SRC5), true);
    check('index: the run log counts them', /email_stranded_to_whatsapp: strandedToWhatsapp/.test(SRC5), true);
  }

  // Struck-out cards close as abandoned, never lost (Ron, 2026-12-30).
  check('struck out: closes as abandoned', [br.struckOutStatus(['intake-done', 'reactivacion-cerrada']), br.struckOutStatus(undefined)], ['abandoned', 'abandoned']);
  check('struck out: a held call keeps the card open', br.struckOutStatus(['Call-Showed', 'reactivacion-cerrada']), null);
  const SRC4 = require('fs').readFileSync(require('path').join(__dirname, '..', 'index.js'), 'utf8');
  check('index: the Lost move passes the struck-out status', /ghlMoveOpportunityStage\(o\.id, backlogReact\.CONFIG\.lostStageId, STRIKE_PIPELINE_ID, \{ status: backlogReact\.struckOutStatus\(o\.contact\?\.tags\) \}\)/.test(SRC4), true);
  check('index: a stage move sends a status only when given one', /pipelineStageId: stageId, \.\.\.\(status \? \{ status \} : \{\}\)/.test(SRC4), true);
  check('index: nothing sets status lost on a struck-out card', /struckOutStatus[\s\S]{0,400}'lost'/.test(require('fs').readFileSync(require('path').join(__dirname, '..', 'lib', 'backlogReactivation.js'), 'utf8')), false);
  if (failures > 0) { console.error(`\n${failures} check(s) failed`); process.exit(1); }
  console.log('\nall checks passed');
})();
