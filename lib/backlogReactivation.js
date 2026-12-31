// Backlog reactivation over WhatsApp templates (plan-of-record UPDATE 2026-10-29,
// scope and channel ruled by Ron 2026-11-04/05). Pure: no I/O, so the rules are
// tested without GHL. index.js reads GHL, calls these, and writes the tags.
//
// Max picks up to N silent Appointment Setting cards a weekday and tags the
// contact `reactivacion-backlog`; the GHL workflow "Reactivación backlog ·
// WhatsApp (3 strikes)" sends the three approved templates and tags
// `reactivacion-cerrada` at the end. A reply stops the workflow (Stop on
// response) and the guardian takes the lead. Spec:
// ~/automations/ops/recipes/backlog-reactivation-whatsapp.md

const DAY = 24 * 60 * 60 * 1000;

const CONFIG = {
  enrolTag: 'reactivacion-backlog',
  closedTag: 'reactivacion-cerrada',
  // Email track (Ron, 2026-11-24, strategy repo #161): backlog leads whose
  // situation is sin_respuesta and who have an email get the same three strikes
  // by email. Max tags emailTag, which triggers the GHL email workflow, instead
  // of enrolTag. Set emailWorkflowId to null to turn the email track off.
  emailTag: 'reactivacion-email',
  emailWorkflowId: '7cd53bce-2f61-42c7-801d-6e068af703a6', // GHL "Reactivación backlog · Email sin respuesta (3 strikes)", published 2026-11-24
  emailSituation: 'sin_respuesta',
  emailBounceRed: 0.02,
  emailMinSent: 50,
  emailWindowDays: 14,
  // A lead whose Email 1 never left goes to WhatsApp (Ron, 2026-12-03). GHL skips
  // addresses it finds invalid ("Invalid email" in the execution log). Email 1
  // goes out minutes after the tag, so half a day is proof enough; the next run
  // is 24 h later. When more than half of a day's email leads are missing, the
  // workflow is the problem, not the addresses: nobody falls back.
  emailFallbackMs: 12 * 60 * 60 * 1000,
  emailFallbackMaxShare: 0.5,
  // Stranded in the email track (Ron, 2026-12-31): tagged for email this long
  // ago and still without the closing tag. The sequence takes 14 days, so by day
  // 21 the workflow either finished without closing or the lead was pulled out
  // when the track paused (192 leads sat in Strike 3 that way). They get the
  // WhatsApp strikes instead. Runs older than strandedLookbackDays are not read.
  emailStrandedMs: 21 * 24 * 60 * 60 * 1000,
  emailStrandedLookbackDays: 75,
  minSilenceDays: 14,
  // Only these stages (Ron, 2026-11-05): Initial Contact, Strike 1, 2, 3.
  stages: {
    INITIAL_CONTACT: '4b936528-794e-40ab-812d-144b9d5e8128',
    STRIKE_1: '92245916-0622-4f46-aabc-6091b8af5fc0',
    STRIKE_2: '6274c958-8252-4698-acc6-c6818d43a99f',
    STRIKE_3: 'e639662d-6b1b-42b5-a89d-7ebd70ca97e3',
  },
  pipelineId: 'KH1IQuaN8aNB1lfRpvP4',
  lostStageId: '8eff3fbb-3cc0-474f-bbe7-df4704e0a668',
  // GHL contact field "Reactivación · situación" (single option). The workflow
  // branches on it to pick the template; Max writes it before tagging.
  situationFieldId: 'gV0AMCwTirvQ4WqUGIwz',
  // Contacts that never enter, besides clients and the personal tag.
  blockTags: ['guardian-off', 'cliente', 'won-deal', 'no-fit'],
  // Health (spec 4b). A strike 1 that never shows up in the thread a full day
  // after the tag is a missing send; a template Meta did not deliver is failed.
  sendGraceMs: 26 * 60 * 60 * 1000,
  warmup: 20,
  failedYellow: 0.10,
  failedRed: 0.20,
  missingRed: 0.05,
  // Meta refusing one recipient (its per-person cap on marketing messages, a test
  // group, a number not on WhatsApp) says nothing about our setup, so it is not a
  // failure. Only when most of a batch is refused like that is the number itself
  // being throttled (Ron, 2026-12-10: 20 of the 26 failures that paused the
  // campaign on 12-09 were Meta's per-person cap).
  declinedRed: 0.50,
};
const STAGE_IDS = new Set(Object.values(CONFIG.stages));

const lowerTags = (tags) => (Array.isArray(tags) ? tags : []).map((t) => String(t || '').toLowerCase().trim());
const touched = (o) => Date.parse(o.lastStageChangeAt || o.updatedAt || o.createdAt || '') || 0;

// Cards to tag today. Newest silence first: a lead quiet for 3 weeks is warmer
// than one quiet for 5 months. One card per contact.
function selectBacklog(cards, { now, limit, clientEmails = null, personalTag = 'personal' }) {
  const skips = {};
  const skip = (r) => { skips[r] = (skips[r] || 0) + 1; };
  const seen = new Set();
  const eligible = [];
  for (const o of cards || []) {
    if (!o || !o.contactId || seen.has(o.contactId)) { skip('duplicate_or_empty'); continue; }
    seen.add(o.contactId);
    if (o.pipelineId && o.pipelineId !== CONFIG.pipelineId) { skip('other_pipeline'); continue; }
    if (String(o.status || 'open').toLowerCase() !== 'open') { skip('not_open'); continue; }
    if (!STAGE_IDS.has(o.pipelineStageId)) { skip('stage_out_of_scope'); continue; }
    const ct = o.contact || {};
    const tags = lowerTags(ct.tags);
    if (tags.includes(CONFIG.enrolTag) || tags.includes(CONFIG.closedTag) || tags.includes(CONFIG.emailTag)) { skip('already_enrolled'); continue; }
    if (tags.includes(String(personalTag).toLowerCase())) { skip('personal'); continue; }
    if (CONFIG.blockTags.some((t) => tags.includes(t))) { skip('blocked_tag'); continue; }
    if (!String(ct.phone || '').trim()) { skip('no_phone'); continue; }
    const email = String(ct.email || '').toLowerCase().trim();
    if (email && clientEmails && clientEmails.has(email)) { skip('client'); continue; }
    if (now - touched(o) < CONFIG.minSilenceDays * DAY) { skip('recent'); continue; }
    eligible.push(o);
  }
  eligible.sort((a, b) => touched(b) - touched(a));
  return { picked: eligible.slice(0, limit), eligible: eligible.length, skips };
}

// enrolled: [{ contactId, at }] from earlier runs. sends: Map contactId → { at, status }
// of the first strike-1 template found after the tag (null when none).
// Why Meta refused one recipient, or null when the failure is ours (account,
// funds, template, auth, unknown) and counts against the campaign.
function classifyWaFailure(error) {
  const e = String(error || '').toLowerCase();
  if (!e || /insufficient funds|balance|wallet/.test(e)) return null;
  if (/healthy ecosystem|ecosystem engagement|131049|per.?user|marketing message limit/.test(e)) return 'limite_por_persona';
  if (/experiment/.test(e)) return 'experimento_meta';
  if (/not a whatsapp|undeliverable|131026|unable to deliver/.test(e)) return 'sin_whatsapp';
  return null;
}

function evaluateHealth(enrolled, sends, now) {
  const due = (enrolled || []).filter((e) => now - e.at >= CONFIG.sendGraceMs);
  let delivered = 0, failed = 0, missing = 0, declined = 0;
  const declinedBy = {};
  for (const e of due) {
    const s = sends.get(e.contactId);
    if (!s) missing++;
    else if (String(s.status || '').toLowerCase() === 'failed') {
      const kind = classifyWaFailure(s.error);
      if (kind) { declined++; declinedBy[kind] = (declinedBy[kind] || 0) + 1; } else failed++;
    } else delivered++;
  }
  const n = due.length;
  const failedShare = n ? failed / n : 0;
  const missingShare = n ? missing / n : 0;
  const declinedShare = n ? declined / n : 0;
  let level = 'green';
  const reasons = [];
  if (n >= CONFIG.warmup) {
    if (failedShare > CONFIG.failedRed) { level = 'red'; reasons.push(`${Math.round(failedShare * 100)}% de plantillas fallidas`); }
    else if (failedShare > CONFIG.failedYellow) { level = 'yellow'; reasons.push(`${Math.round(failedShare * 100)}% de plantillas fallidas`); }
    if (missingShare > CONFIG.missingRed) { level = 'red'; reasons.push(`${missing} contactos sin strike 1 un día después`); }
    if (declinedShare > CONFIG.declinedRed) { level = 'red'; reasons.push(`Meta rechazó el ${Math.round(declinedShare * 100)}% de las plantillas por destinatario (el número puede estar limitado)`); }
  } else if (n && missing === n) {
    // Below warmup a run where nothing at all went out is still a broken workflow.
    level = 'red'; reasons.push(`ninguno de ${n} contactos recibió el strike 1`);
  }
  return { level, checked: n, delivered, failed, missing, declined, declinedBy, failedShare, missingShare, declinedShare, reasons };
}

// ── Situation (Ron, 2026-11-10): Max reads the whole thread and picks the
// message that fits; only the strike order is fixed. Four situations, each with
// its own approved strike-1 template; strike 2 is "llamada" for leads we already
// know something about, "calificar" for the rest; strike 3 is the same for all.
const SITUATIONS = ['sin_respuesta', 'respondio_poco', 'conto_negocio', 'pregunto_precio'];
const REAL_TYPES = new Set(['TYPE_WHATSAPP', 'TYPE_INSTAGRAM', 'TYPE_FACEBOOK', 'TYPE_SMS', 'TYPE_EMAIL']);
const norm = (s) => String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
const PRICE_RE = /\b(precio|precios|cuanto cuesta|cuanto vale|cuanto cobran|costo|costos|inversion|tarifa|cuanto seria)\b/;

// The lead's own words, oldest first: real channels, inbound, not an automated
// reply (their business auto-reply, or ours echoed back).
function leadWords(messages, { isAutomatedBody = () => false } = {}) {
  return (messages || [])
    .filter((m) => m && REAL_TYPES.has(m.messageType) && m.direction === 'inbound' && String(m.body || '').trim() && !isAutomatedBody(m.body))
    .sort((a, b) => (Date.parse(a.dateAdded || 0) || 0) - (Date.parse(b.dateAdded || 0) || 0))
    .map((m) => String(m.body).trim());
}

// Decided without a model when the thread is clear; null means ask Haiku.
function ruleSituation(messages, opts = {}) {
  const said = leadWords(messages, opts);
  if (!said.length) return 'sin_respuesta';
  if (said.some((s) => PRICE_RE.test(norm(s)))) return 'pregunto_precio';
  return null;
}

function buildSituationPrompt(messages, opts = {}) {
  const lines = (messages || [])
    .filter((m) => m && REAL_TYPES.has(m.messageType) && String(m.body || '').trim())
    .sort((a, b) => (Date.parse(a.dateAdded || 0) || 0) - (Date.parse(b.dateAdded || 0) || 0))
    .slice(-30)
    .map((m) => `${m.direction === 'inbound' ? 'PROSPECTO' : 'NOSOTROS'}: ${String(m.body).replace(/\s+/g, ' ').slice(0, 300)}`);
  return [
    'Lee esta conversación entre NeuroGrowth (NOSOTROS) y un prospecto que dejó de responder. NeuroGrowth vende un sistema para conseguir clientes por LinkedIn sin pagar anuncios.',
    'Clasifica al prospecto en UNA de estas etiquetas:',
    '- conto_negocio: el prospecto nos dijo a qué se dedica, qué vende o a quién le vende.',
    '- pregunto_precio: el prospecto preguntó por el precio, la inversión o el costo.',
    '- respondio_poco: el prospecto respondió algo (un saludo, "info", "gracias", una pregunta general) pero no contó de su negocio ni preguntó precio.',
    'Las respuestas automáticas de un negocio ("Gracias por comunicarte...") no cuentan como respuesta del prospecto.',
    'Responde SOLO con la etiqueta, sin nada más.',
    '',
    ...lines,
  ].join('\n');
}

// Which channel a picked lead gets. Email only for the never-replied situation,
// with an address that is not on email DND, while the email track is on and not
// paused. A paused email track holds those leads (not tagged, still eligible)
// instead of sending them to WhatsApp, so the ruling stays "never replied gets email".
function pickChannel({ situation, email, emailDndActive = false, emailEnabled = false, emailPaused = false } = {}) {
  if (!emailEnabled) return 'whatsapp';
  if (situation !== CONFIG.emailSituation) return 'whatsapp';
  if (!String(email || '').trim() || emailDndActive) return 'whatsapp';
  if (emailPaused) return 'hold';
  return 'email';
}

// GHL contact.dndSettings.Email → why the address stopped receiving, or null.
function classifyEmailDnd(dndEmail) {
  if (!dndEmail || String(dndEmail.status || '').toLowerCase() !== 'active') return null;
  const m = String(dndEmail.message || '');
  if (/spam|complain|abuse|queja/i.test(m)) return 'complaint';
  if (/bounc|invalid|undeliver|rebot|hard/i.test(m)) return 'bounce';
  if (/unsubscrib|no longer want|baja|opt.?out/i.test(m)) return 'unsubscribe';
  return 'other';
}

// The delivery status GHL keeps on each email record (GET
// /conversations/messages/email/{id}): delivered, opened and clicked are fine.
// A refusal for lack of funds is the account, not the address (2026-11-20 to
// 11-24): reported apart, never a bounce. Returns 'bounce', 'complaint',
// 'account' or null.
function classifyEmailRecord(status, error) {
  const s = String(status || '').toLowerCase();
  const e = typeof error === 'string' ? error : (error ? JSON.stringify(error) : '');
  if (/insufficient funds/i.test(e)) return 'account';
  if (/spam|complain|abuse/.test(s) || /spam|complain|abuse/i.test(e)) return 'complaint';
  if (/bounc|undeliver|reject|fail|drop|invalid/.test(s)) return 'bounce';
  return null;
}

// rows: [{ contactId, at, sent, dndKind, recordKind }] for email leads tagged in
// the last emailWindowDays. recordKind comes from Email 1's own record
// (classifyEmailRecord); dndKind from the contact's email DND, a second signal.
// Stop rule (Ron, 2026-11-24): any spam complaint, or bounces over 2% of the
// emails sent (2 or more while fewer than emailMinSent went out). The only other
// stop is "nothing went out at all" (every due lead is missing Email 1: the
// workflow itself is broken). A few missing emails are reported, never a stop:
// on 2026-11-27 GHL silently skipped 2 of 39 addresses and a share rule paused
// the whole track for days. Unsubscribes and account refusals are reported,
// never a stop.
function evaluateEmailHealth(rows, now) {
  const all = rows || [];
  const due = all.filter((r) => now - r.at >= CONFIG.sendGraceMs);
  const sentRows = all.filter((r) => r.sent && r.recordKind !== 'account');
  const sent = sentRows.length;
  const bounced = sentRows.filter((r) => r.dndKind === 'bounce' || r.recordKind === 'bounce').length;
  const complaints = all.filter((r) => r.dndKind === 'complaint' || r.recordKind === 'complaint').length;
  const unsubscribed = all.filter((r) => r.dndKind === 'unsubscribe').length;
  const accountRefused = all.filter((r) => r.recordKind === 'account').length;
  const missing = due.filter((r) => !r.sent).length;
  const n = due.length;
  const reasons = [];
  let level = 'green';
  if (complaints > 0) { level = 'red'; reasons.push(`${complaints} quejas de spam`); }
  const bounceRed = sent >= CONFIG.emailMinSent ? bounced / sent > CONFIG.emailBounceRed : bounced >= 2;
  if (bounceRed) { level = 'red'; reasons.push(`${bounced} rebotes de ${sent} correos`); }
  if (n && missing === n) { level = 'red'; reasons.push(`ninguno de ${n} contactos recibió el correo 1`); }
  return { level, sent, bounced, complaints, unsubscribed, accountRefused, missing, due: n, reasons };
}

// The record of Email 1 among a thread's records: the earliest outbound one at
// or after the tag. records: [{ id, direction, status, error, dateAdded }] in
// any order (GHL does not list them by date).
function firstOutboundRecord(records, sinceMs) {
  return (records || [])
    .filter((r) => r && r.direction === 'outbound' && (Date.parse(r.dateAdded || 0) || 0) >= sinceMs - 60 * 1000)
    .sort((a, b) => (Date.parse(a.dateAdded) || 0) - (Date.parse(b.dateAdded) || 0))[0] || null;
}

// GHL keeps an email thread as ONE message that turns inbound when the lead
// answers (source stays 'workflow'). An inbound one is a reply to our email, so
// Email 1 did go out. Reading only outbound ones took 3 repliers for unsent.
function isWorkflowEmailThread(m) {
  return !!m && m.messageType === 'TYPE_EMAIL' && String(m.source || '') === 'workflow';
}

// Should this email lead go to WhatsApp because Email 1 never left? Returns
// 'whatsapp' or the reason it stays out. messages: the whole thread, or null when
// the read failed (unknown is never "not sent"). Anything the lead or a person
// wrote since the tag keeps the lead out: that is a live conversation.
// stranded: the lead did get emails and the sequence is over or was cut (see
// emailStrandedMs), so a sent email no longer keeps it out; a reply still does.
function emailFallbackVerdict({ at, now, messages, contact, card, clientEmails = null, personalTag = 'personal', isAutomatedBody = () => false, stranded = false } = {}) {
  if (now - at < (stranded ? CONFIG.emailStrandedMs : CONFIG.emailFallbackMs)) return 'too_soon';
  if (!Array.isArray(messages) || !contact) return 'unread';
  const since = messages.filter((m) => (Date.parse(m.dateAdded || m.createdAt || 0) || 0) >= at - 60 * 1000
    && (REAL_TYPES.has(m.messageType) || m.messageType === 'TYPE_CALL'));
  if (stranded && since.some((m) => m.direction === 'inbound')) return 'in_conversation';
  if (!stranded && since.some(isWorkflowEmailThread)) return 'sent';
  if (since.some((m) => m.direction === 'inbound')) return 'in_conversation';
  if (since.some((m) => m.direction === 'outbound' && String(m.source || '') !== 'workflow' && !isAutomatedBody(m.body))) return 'in_conversation';
  const tags = lowerTags(contact.tags);
  if (!tags.includes(CONFIG.emailTag)) return 'not_in_track';
  if (tags.includes(CONFIG.enrolTag) || tags.includes(CONFIG.closedTag)) return 'already';
  if (tags.includes(String(personalTag).toLowerCase()) || CONFIG.blockTags.some((t) => tags.includes(t))) return 'blocked_tag';
  if (!String(contact.phone || '').trim()) return 'no_phone';
  const email = String(contact.email || '').toLowerCase().trim();
  if (email && clientEmails && clientEmails.has(email)) return 'client';
  if (contact.dnd === true || String(contact.dndSettings?.WhatsApp?.status || '').toLowerCase() === 'active') return 'dnd';
  if (!card || String(card.status || 'open').toLowerCase() !== 'open' || !STAGE_IDS.has(card.pipelineStageId)) return 'no_open_card';
  return 'whatsapp';
}

// Candidate rows for the fallback: not sent, old enough, and from a day whose
// email leads mostly did get Email 1.
function emailFallbackCandidates(rows, now) {
  const byRun = new Map();
  for (const r of rows || []) { if (!byRun.has(r.at)) byRun.set(r.at, []); byRun.get(r.at).push(r); }
  const out = [];
  for (const group of byRun.values()) {
    const missing = group.filter((r) => !r.sent);
    if (!missing.length || missing.length / group.length > CONFIG.emailFallbackMaxShare) continue;
    out.push(...missing.filter((r) => now - r.at >= CONFIG.emailFallbackMs));
  }
  return out;
}

// Email leads to recover by WhatsApp: tagged for email emailStrandedMs ago or
// more, in a live run, and not already passed to WhatsApp. runs: agent_activity
// rows of the backlog run ({ output, created_at }). Oldest first, one row a lead.
function emailStrandedRows(runs, now, { runTimeoutMs = 0 } = {}) {
  const moved = new Set((runs || []).flatMap((r) => r?.output?.email_to_whatsapp || []));
  const byId = new Map();
  for (const r of runs || []) {
    if (r?.output?.mode !== 'live') continue;
    const at = r.output.started_at ? Date.parse(r.output.started_at) : Date.parse(r.created_at) - runTimeoutMs;
    if (!Number.isFinite(at) || now - at < CONFIG.emailStrandedMs) continue;
    for (const id of r.output.tagged_email || []) {
      if (!id || moved.has(id)) continue;
      if (!byId.has(id) || at < byId.get(id).at) byId.set(id, { contactId: id, at, stranded: true });
    }
  }
  return [...byId.values()].sort((a, b) => a.at - b.at);
}

// Cheap first look at a stranded row, from the card the run already read (its
// contact tags included). Returns the reason to skip, or null to read the thread.
function strandedPrecheck(card) {
  if (!card || String(card.status || 'open').toLowerCase() !== 'open' || !STAGE_IDS.has(card.pipelineStageId)) return 'no_open_card';
  const tags = lowerTags(card.contact?.tags);
  if (!tags.includes(CONFIG.emailTag)) return 'not_in_track';
  if (tags.includes(CONFIG.enrolTag) || tags.includes(CONFIG.closedTag)) return 'already';
  return null;
}

// Walk the eligible cards in order and decide each one until the daily limit of
// leads actually tagged is met. decide(card) resolves to 'tag' (counts toward the
// limit), 'hold' (never-replied lead while the email track is paused: skipped,
// does NOT use a slot) or 'skip' (no situation, failed read: skipped). Stops at
// maxExamined candidates so a long pause cannot make one run classify hundreds of
// held leads. Before 2026-12-01 held leads used slots and, being the newest
// silences, were picked again every day: 150 a day fell to 99, 71 and 49.
async function takeUntilCap(candidates, decide, limit, maxExamined = limit * 4) {
  let taken = 0, examined = 0, held = 0, skipped = 0;
  for (const c of candidates || []) {
    if (taken >= limit || examined >= maxExamined) break;
    examined++;
    const verdict = await decide(c);
    if (verdict === 'tag') taken++;
    else if (verdict === 'hold') held++;
    else skipped++;
  }
  return { taken, examined, held, skipped };
}

function emailVerdictPart(email) {
  if (!email) return '';
  if (email.paused) return ` Correo en pausa: ${email.paused}.`;
  const h = email.health;
  const hp = h && (h.sent || h.missing)
    ? ` Correos: ${h.sent} enviados, ${h.bounced} rebotes, ${h.complaints} quejas, ${h.unsubscribed} bajas.${h.accountRefused ? ` ${h.accountRefused} rechazados por la cuenta de GHL (no son rebotes).` : ''}`
    : '';
  const fb = email.fallback ? ` ${email.fallback} con correo inválido pasaron a WhatsApp.` : '';
  return ` Correo (sin respuesta): ${email.tagged || 0} etiquetados hoy.${hp}${fb}`;
}

// Ron's on-demand trigger, by DM to Max (Ron, 2026-12-10: a paused or lost day
// can be sent the same afternoon). Exact phrases only; the footer a message sent
// from Ron's account through Claude carries ("*Sent using* Claude") is ignored.
function isBacklogNowCommand(text) {
  const t = String(text || '').replace(/\s*\*?sent using\*?\s+claude\s*$/i, '');
  return /^\s*(backlog|reactivaci[oó]n)\s+(now|ahora)\s*[.!]?\s*$/i.test(t);
}

function parseSituation(text) {
  const t = norm(text);
  return ['conto_negocio', 'pregunto_precio', 'respondio_poco'].find((s) => t.includes(s)) || null;
}

function verdictLine({ mode, picked, eligible, health, paused, situations = null, closed = 0, email = null }) {
  return verdictCore({ mode, picked, eligible, health, paused, situations, closed }) + emailVerdictPart(email);
}

const DECLINED_LABELS = { limite_por_persona: 'límite por persona', sin_whatsapp: 'sin WhatsApp', experimento_meta: 'experimento de Meta' };
function declinedPart(health) {
  if (!health || !health.declined) return '';
  const by = Object.entries(health.declinedBy || {}).map(([k, v]) => `${DECLINED_LABELS[k] || k} ${v}`).join(', ');
  return ` Meta rechazó ${health.declined} por destinatario${by ? ` (${by})` : ''}, no cuentan como fallos.`;
}

function verdictCore({ mode, picked, eligible, health, paused, situations = null, closed = 0 }) {
  const h = health && health.checked
    ? ` Revisión de días anteriores: ${health.delivered} entregados, ${health.failed} fallidos, ${health.missing} sin enviar.${declinedPart(health)}`
    : '';
  const dry = mode === 'dry_run';
  const tagged = dry ? `se etiquetarían ${picked} hoy` : `${picked} etiquetados hoy`;
  const sit = situations && Object.keys(situations).length
    ? ` Situación: ${SITUATIONS.map((s) => `${s} ${situations[s] || 0}`).join(', ')}${situations.sin_clasificar ? `, sin clasificar ${situations.sin_clasificar}` : ''}.`
    : '';
  const lost = closed ? (dry ? ` Se moverían a Lost: ${closed}.` : ` Movidos a Lost: ${closed}.`) : '';
  if (paused) return `⚠️ ISSUES · Reactivación backlog en pausa: ${paused}.${h} No se etiquetó a nadie hoy.`;
  if (health && health.level !== 'green') return `⚠️ ISSUES · Reactivación backlog (${mode}): ${health.reasons.join('; ')}.${h} Hoy ${tagged}. Pendientes: ${eligible - picked}.${sit}${lost}`;
  return `✅ ALL GREEN · Reactivación backlog (${mode}): ${tagged}, ${eligible - picked} pendientes.${sit}${lost}${h}`;
}


// Status a struck-out card takes when it moves to Lost (Ron, 2026-12-30):
// abandoned, so it leaves the open count without firing the Lost workflows.
// A lead who held a call keeps its status (null), so the outcome loop still
// asks the closer what happened.
function struckOutStatus(tags) {
  const held = (Array.isArray(tags) ? tags : []).some((t) => String(t).toLowerCase() === 'call-showed');
  return held ? null : 'abandoned';
}

module.exports = {
  struckOutStatus, emailStrandedRows, strandedPrecheck, isBacklogNowCommand, CONFIG, STAGE_IDS, SITUATIONS, selectBacklog, evaluateHealth, classifyWaFailure, verdictLine, leadWords, ruleSituation, buildSituationPrompt, parseSituation, pickChannel, classifyEmailDnd, evaluateEmailHealth, classifyEmailRecord, firstOutboundRecord, isWorkflowEmailThread, emailFallbackVerdict, emailFallbackCandidates, takeUntilCap };
