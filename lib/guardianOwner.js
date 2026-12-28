'use strict';
// Pipeline guardian, conversation owner (pilot: Instagram DM ad leads).
// Spec: tasks/specs/guardian-conversation-owner.md. Decision: strategy repo
// plan-of-record UPDATE 2026-12-18 (Max carries the whole pre-qualification chat
// for Instagram DM ad leads; Sebastián moves to the calls) and Ron's rulings of
// the same day (section 12 of the spec).
//
// The pure half: what Max reads, what he is told, and what his answer must pass
// before it could go out. No GHL, no Slack, no model call: index.js does the I/O.
// The prompt, the calendar gate, the finishing and the checks are the ones
// replayed on 462 real lead turns in step 0 (third pass, section 10).
//
// Build step 2 (2026-12-27): SHADOW only. What Max would write goes to Ron's DM
// and nothing reaches a lead. `live` is not built: ownerMode() never returns it.
// Tested in test/guardian-owner.test.js.

const hotReplies = require('./hotReplies');
const voiceNotes = require('./voiceNotes');
const G = require('./pipelineGuardian');

const MIN = 60 * 1000;
const H = 60 * MIN;
const CR_OFFSET_MS = 6 * H;
const msgTime = hotReplies.msgTime;
const msgBody = (m) => String((m && (m.body || m.message)) || '').trim();
const BOOKING = G.APPROVED_URLS.booking;
const BOOKING_RE = /widget\/bookings?\//;

const CONFIG = {
  campaign: 'Final Boss Campaign - IG DM',
  settleMs: 2 * MIN,          // let a burst of lead messages finish before reading it
  turnMaxAgeMs: 24 * H,       // an older lead turn is not replayed: no backfill
  maxTurnsPerPass: 4,
  maxTurnsPerDay: 150,        // a spend guard, not a target (about 1 cent a turn)
  maxChars: 450,
  maxParagraphs: 4,
  paraMin: 200,               // from here a block with two sentences is split
  paraMax: 260,
  shortBlock: 160,            // one or two short sentences stay in one block
  minConfidence: 70,
  maxMessagesNoExit: 12,
  humanPauseMs: 24 * H,
  humanResumeMs: 1 * H,
  lineMaxChars: 3000,
  maxLines: 400,              // the longest chat of step 0 had 72 messages
  markWaitMs: 48 * H,         // the hourly sweep can still mark an Instagram ad lead this long
};

// ── Switches ────────────────────────────────────────────────────────────────
// GUARDIAN_OWNER=off (default) | shadow | live. `live` is in the spec and not
// built: asking for it runs shadow and says so, it never sends.
function ownerMode(raw) {
  const v = String(raw == null ? '' : raw).trim().toLowerCase();
  if (v === 'shadow') return { mode: 'shadow', note: null };
  if (v === 'live') return { mode: 'shadow', note: 'GUARDIAN_OWNER=live is not built yet: running shadow, nothing is sent' };
  return { mode: 'off', note: v && v !== 'off' ? `GUARDIAN_OWNER="${v}" is not a mode: off` : null };
}

// The go-live date of the segment: "2026-12-27" is that Costa Rica day at 00:00,
// a full ISO time is taken as written. null when missing or unreadable, and
// then the pass does nothing (no date, no segment).
function parseSince(raw) {
  const v = String(raw == null ? '' : raw).trim();
  if (!v) return null;
  const day = v.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  const ms = day ? Date.UTC(Number(day[1]), Number(day[2]) - 1, Number(day[3])) + CR_OFFSET_MS : Date.parse(v);
  return Number.isFinite(ms) ? ms : null;
}

// A conversation deleted or merged in GHL: its messages read answers 400, 404,
// 410 or 422 for ever (the error ghlFetchJson throws is "GHL <status> on
// <conversation id>/messages"). Only that read, and only those statuses: a 429,
// a 5xx, a 401 or a network failure is GHL having a bad moment, not a dead chat.
function isGoneConversation(err) {
  return /^GHL (400|404|410|422) on [^/\s]+\/messages$/.test(String((err && err.message) || err || ''));
}

// ── Segment (step 1) ────────────────────────────────────────────────────────
// A lead belongs to the pilot when it came from an Instagram DM ad and the
// contact was created on or after the go-live date (new leads only: no chat
// with a history). Three ways to know the ad, in this order:
//   ad      firstTouchAd(contact): GHL kept the ad, with its campaign.
//   adField the GHL field "Anuncio de origen" ("ad | campaign | ad set"), for a
//           contact that no longer carries the attribution record.
//   marked  igAdText.isMarked(contact): GHL kept no ad, and the chat opened
//           with the button text of one of our Instagram DM ads. Measured
//           2026-12-27 over 14 days: 24 leads with the ad (all of this
//           campaign) and 22 with only the mark, so the campaign test alone
//           would leave out half of the segment. The mark says "an Instagram
//           DM ad", not which campaign: today there is one.
// A contact with no ad yet may be marked minutes later (the intake mark and the
// hourly sweep), so `final` says whether the answer can still change.
const norm = (s) => String(s || '').trim().toLowerCase();
function inSegment({ ad = null, adField = '', marked = false, createdAt = null } = {}, { campaign = CONFIG.campaign, sinceMs = null, now = Date.now() } = {}) {
  if (!Number.isFinite(sinceMs)) return { in: false, reason: 'no_since_date', final: false };
  const born = typeof createdAt === 'number' ? createdAt : Date.parse(createdAt);
  if (!Number.isFinite(born)) return { in: false, reason: 'no_created_date', final: false };
  if (born < sinceMs) return { in: false, reason: 'before_since', final: true };
  const want = norm(campaign);
  const fromAd = !!ad && norm(ad.campaign) === want;
  const fromField = !fromAd && String(adField || '').split('|').some((p) => norm(p) === want);
  const fromMark = !ad && !!marked;
  if (fromAd || fromField || fromMark) return { in: true, reason: null, final: true, by: fromAd ? 'ad' : fromField ? 'field' : 'mark' };
  if (ad) return { in: false, reason: 'other_campaign', final: true };
  return { in: false, reason: 'no_ad', final: now - born > CONFIG.markWaitMs };
}

// ── The conversation as lines (step 3) ──────────────────────────────────────
// The WHOLE conversation, oldest first (Ron, 2026-12-18). `messages` already
// carry their voice notes as text (voiceNotes.applyTranscripts). An audio that
// was not transcribed, an image or a file stays in the line as a mark, so Max
// knows something arrived and does not guess what it says.
const CHAT_TYPES = new Set(['TYPE_WHATSAPP', 'TYPE_INSTAGRAM', 'TYPE_FACEBOOK', 'TYPE_SMS']);
const UNREAD_AUDIO = '[audio sin transcribir]';
const ATTACHMENT = '[adjunto]';
function ownerLines(messages, { isAutomatedBody = () => false, maxUserId = null } = {}) {
  const out = [];
  for (const m of messages || []) {
    if (!m || !CHAT_TYPES.has(m.messageType)) continue;
    const inbound = m.direction === 'inbound';
    if (!inbound && m.direction !== 'outbound') continue;
    if (!inbound && hotReplies.isFailedSend(m)) continue;
    let text = msgBody(m).replace(/\s+/g, ' ').trim();
    let audio = !!m.voiceNote;
    let media = false;
    const atts = Array.isArray(m.attachments) ? m.attachments : [];
    if (atts.length) {
      if (inbound && voiceNotes.voiceAttachment(m)) { audio = true; text = UNREAD_AUDIO; }
      else { media = true; text = `${text} ${ATTACHMENT}`.trim(); }
    }
    if (!text) {
      if (!inbound) continue;
      media = true; text = ATTACHMENT;
    }
    const auto = !inbound && (G.AUTOMATED_SOURCES.has(String(m.source || '').toLowerCase()) || isAutomatedBody(text));
    out.push({
      id: m.id || null, t: msgTime(m), who: inbound ? 'LEAD' : auto ? 'AUTO' : 'NOS', text,
      chan: G.CHANNEL_KEY[m.messageType] || 'sms', audio, media,
      byMax: !inbound && !auto && !!maxUserId && String(m.userId || '').toLowerCase() === String(maxUserId).toLowerCase(),
    });
  }
  out.sort((a, b) => a.t - b.t);
  return out.length > CONFIG.maxLines ? out.slice(-CONFIG.maxLines) : out;
}

// Each run of consecutive lead lines is one turn. `answered`: one of ours follows.
function leadTurns(lines) {
  const L = lines || [];
  const out = [];
  for (let i = 0; i < L.length; i++) {
    if (L[i].who !== 'LEAD' || (L[i + 1] && L[i + 1].who === 'LEAD')) continue;
    let s = i;
    while (s > 0 && L[s - 1].who === 'LEAD') s--;
    const burst = L.slice(s, i + 1);
    out.push({
      start: s, end: i, text: burst.map((l) => l.text).join(' / '), chan: L[i].chan,
      hasAudio: burst.some((l) => l.audio), hasMedia: burst.some((l) => l.media && !l.audio),
      unreadAudio: burst.some((l) => l.text.includes(UNREAD_AUDIO)),
      mediaOnly: burst.every((l) => l.text === ATTACHMENT || l.text === UNREAD_AUDIO),
      lastId: L[i].id, lastAt: L[i].t, answered: i + 1 < L.length,
    });
  }
  return out;
}

// The turns a shadow pass still owes: newer than the last one it read, inside
// the pilot's dates, settled (the burst is over), and not older than a day.
// Shadow reads a turn even when a person already answered it, with the thread
// cut at that turn: the point is to see what Max would have written.
function pendingTurns(lines, { afterMs = 0, sinceMs = 0, now = Date.now(), settleMs = CONFIG.settleMs, maxAgeMs = CONFIG.turnMaxAgeMs } = {}) {
  return leadTurns(lines).filter((t) => t.lastAt > (afterMs || 0) && t.lastAt >= (sinceMs || 0)
    && now - t.lastAt <= maxAgeMs && (t.answered || now - t.lastAt >= settleMs));
}
// The lead is still typing: the newest turn is theirs and younger than the
// settle time, so the conversation is read again on the next pass.
function hasUnsettledTurn(lines, { afterMs = 0, now = Date.now(), settleMs = CONFIG.settleMs } = {}) {
  return leadTurns(lines).some((t) => t.lastAt > (afterMs || 0) && !t.answered && now - t.lastAt < settleMs);
}
// A turn that is only an image, a file or an audio nobody could transcribe:
// Max cannot read it, so it is Sebastián's without a model call (table 3.1).
const MEDIA_ONLY_DECISION = Object.freeze({ action: 'handoff', step: 'pasar_a_sebastian', exit: 'B', state: 'handoff_sent', message: '', reasons: ['mandó una imagen, un archivo o un audio que Max no puede leer'] });

// ── Human takeover (step 2) ─────────────────────────────────────────────────
// A person (not Max, not a workflow) wrote after Max's last message: Max stays
// out of that chat for 24 hours, and comes back before that only if the lead
// writes and nobody answers in 1 hour. Used by the live mode; in shadow every
// answer is a person's, so the pass does not apply it.
function humanTookOver(lines, { now = Date.now(), pauseMs = CONFIG.humanPauseMs, resumeMs = CONFIG.humanResumeMs } = {}) {
  const L = lines || [];
  let lastMax = -1;
  let lastHuman = -1;
  L.forEach((l, i) => { if (l.who === 'NOS') { if (l.byMax) lastMax = i; else lastHuman = i; } });
  if (lastHuman < 0 || lastHuman < lastMax) return { took: false, paused: false, at: null, reason: null };
  const at = L[lastHuman].t;
  const after = L.slice(lastHuman + 1);
  const leadAfter = after.filter((l) => l.who === 'LEAD');
  const waited = leadAfter.length ? now - leadAfter[leadAfter.length - 1].t : 0;
  if (leadAfter.length && waited >= resumeMs) return { took: true, paused: false, at, reason: 'lead_waited_an_hour' };
  if (now - at >= pauseMs) return { took: true, paused: false, at, reason: 'pause_over' };
  return { took: true, paused: true, at, reason: 'person_in_chat' };
}

// ── Register ────────────────────────────────────────────────────────────────
// Usted by default; the form the team already used when Max takes over a chat
// (Ron, 2026-12-18). A rough count over our own hand-written messages.
const TU_FORMS = /(^|[^a-záéíóúñü])(tú|tu|te|ti|tienes|puedes|quieres|contame|cuéntame|cuentame|comentame|coméntame|decime|dime|regálame|regalame|podés|querés|tenés|vos|gustas|pudieses|has|estás|vas)([^a-záéíóúñü]|$)/gi;
const USTED_FORMS = /(^|[^a-záéíóúñü])(usted|le|su|sus|tiene|puede|quiere|cuénteme|coménteme|dígame|regáleme|gusta|está|va)([^a-záéíóúñü]|$)/gi;
function register(lines) {
  const ours = (lines || []).filter((l) => l.who === 'NOS').map((l) => l.text).join(' \n ');
  if (!ours) return 'usted';
  const tu = (ours.match(TU_FORMS) || []).length;
  const us = (ours.match(USTED_FORMS) || []).length;
  return tu > us ? 'tú' : 'usted';
}

// ── The yes before the calendar link (Ron, 2026-12-18) ──────────────────────
// The link goes out only after the prospect said yes to "may I send you the
// calendar link so you book?", or asked for it himself ("Sí, de una vez"), or
// when it was already sent in this thread. Interest, or a yes to "a call", is
// not that yes. Step 0: looking for our question by its question mark missed
// real ones, and accepting any mention of a link matched the word inside a
// document URL (3 links on a false yes), so our LAST message must ask or offer
// the calendar link, and a deferral is never a yes.
const YES_RE = /(^|[^a-záéíóúñ])(s[ií]+|sip|claro|dale|de acuerdo|perfecto|ok(ay|ey)?|oki|va|vale|listo|por favor|porfa|por supuesto|adelante|me parece|est[aá] bien|bueno|correcto|con gusto|encantad[oa]|excelente|genial|h[aá]g[aá]moslo|yes|sale)([^a-záéíóúñ]|$)/i;
const NOT_YET_RE = /^\s*no([^a-záéíóúñ]|$)|todav[ií]a no|(te|le|les|yo) a(vi|bu)so|(luego|despu[eé]s|ma[ñn]ana|ahorita) (le|te|les) (aviso|digo|escribo|confirmo)|m[aá]s tarde|m[aá]s adelante|otro d[ií]a|d[eé]je(me|ame)|d[eé]jame|lo (voy a )?(pens|revis|consult)|voy a (ver|revisar|consultar|pensar)|ahorita no|en este momento no/i;
const ASKS_LINK_RE = /(p[aá]s[ae]|m[aá]nd[ae]|env[ií][ae]|comp[aá]rt[ae]|d[aé]me|me (pasa|pasas|manda|mandas|env[ií]a|env[ií]as|comparte|compartes|puede pasar|puedes pasar))[^.?!]{0,40}(?<![a-záéíóúñ])(link|enlace|calendario)(?![a-záéíóúñ])|(?<![a-záéíóúñ])(link|enlace|calendario)(?![a-záéíóúñ])[^.?!]{0,40}\?|c[oó]mo (agendo|agendamos|reservo|hago para agendar|puedo agendar)|d[oó]nde (agendo|reservo|puedo agendar)|quiero agendar/i;
const BOOK_WORD = /(agend|reserv|llamada|reuni[oó]n|cita(?![a-záéíóúñ])|sesi[oó]n)/i;
const OFFER_RE = /(le|te|les) (paso|env[ií]o|mando|comparto|dejo)|(pasarle|enviarle|mandarle|compartirle|pasarte|enviarte|mandarte|compartirte)|(se|te) lo (paso|env[ií]o|mando)/i;
const noUrl = (t) => String(t).replace(/https?:\/\/\S+/g, ' ');
// Our message asks or offers the calendar link: it names the calendar (or a
// link, in a sentence about booking) as a question or as an offer.
function asksCalendar(text) {
  return noUrl(text).split(/(?<=[.!?])\s+|\n+/).some((x) => {
    const names = /(?<![a-záéíóúñ])calendario(?![a-záéíóúñ])/i.test(x) || (/(?<![a-záéíóúñ])(enlace|link)(?![a-záéíóúñ])/i.test(x) && BOOK_WORD.test(x));
    return names && (x.trim().endsWith('?') || OFFER_RE.test(x));
  });
}
// `calendarAskedAt`: in a chat Max owns from the start the question is read
// from state first, set by his own proposal (live mode). In shadow his proposal
// was never sent, so the thread is all there is.
function calendarGate(lines, turn, { calendarAskedAt = null } = {}) {
  const L = lines || [];
  const before = L.slice(0, turn.start);
  const ours = [];
  for (let k = before.length - 1; k >= 0 && before[k].who !== 'LEAD'; k--) ours.push(before[k]);
  const fromThread = ours.length > 0 && asksCalendar(ours[0].text) && !BOOKING_RE.test(ours[0].text); // our LAST message, the one the prospect answers
  const fromState = Number.isFinite(calendarAskedAt) && calendarAskedAt > 0 && ours.length > 0 && ours[0].t >= calendarAskedAt - MIN
    && !L.slice(0, turn.start).some((l) => l.who === 'LEAD' && l.t > calendarAskedAt);
  const askedCal = fromThread || fromState;
  const said = turn.text;
  const leadYes = YES_RE.test(said) && !NOT_YET_RE.test(said);
  const leadAsks = ASKS_LINK_RE.test(said);
  const alreadySent = before.some((l) => l.who !== 'LEAD' && BOOKING_RE.test(l.text));
  return { askedCal, leadYes, leadAsks, alreadySent, ok: (askedCal && leadYes) || leadAsks || alreadySent };
}

// A call was already proposed, agreed or booked with this lead: from there on
// the no-fit close is blocked in code (step 0: 6 closes after a call was discussed).
const CALL_TALK_RE = /(llamada|videollamada|reuni[oó]n)(?![a-záéíóúñ])|(?<![a-záéíóúñ])calendario(?![a-záéíóúñ])|agend(ar|amos|emos|e|a|ó|o)(?![a-záéíóúñ])/i;
const LEAD_BOOKED_RE = /(ya )?(agend[eé]|reserv[eé])(?![a-záéíóúñ])|qued[oó] agendad/i;
function callDiscussed(lines, turn, { state = null } = {}) {
  if (['proposed', 'calendar_sent', 'booked', 'handoff_sent', 'handed_off'].includes(String(state || ''))) return true;
  const upTo = (lines || []).slice(0, turn ? turn.end + 1 : undefined);
  return upTo.some((l) => (l.who === 'NOS' && (CALL_TALK_RE.test(noUrl(l.text)) || BOOKING_RE.test(l.text))) || (l.who === 'LEAD' && LEAD_BOOKED_RE.test(l.text)));
}

// ── Prompt (step 4) ─────────────────────────────────────────────────────────
// What Max may state: the FAQ's questions only. The "Calificación" section is
// NOT passed: in the first run of the third pass it was, and Max repeated the
// floor to 5 prospects and told 10 that this is for those who sell to companies.
const PRICE_ANSWER = `Depende del nivel de acompañamiento que necesite. Para darle una idea, va ${G.PRICE_RANGE}; el monto exacto lo vemos en la llamada con su caso.`;
const DROPPED_SECTIONS = /^(reglas de voz|calificaci[oó]n|propuesta de llamada|lo que el guardi[aá]n no responde)/i;
function ownerFaq(faq) {
  const sections = [];
  let cur = { head: null, body: [] };
  for (const l of String(faq || '').split(/\r?\n/)) {
    const h = l.trim().match(/^#{1,6}\s+(.*)$/);
    if (h) { sections.push(cur); cur = { head: h[1].trim(), body: [] }; } else cur.body.push(l);
  }
  sections.push(cur);
  const asked = sections.filter((s) => s.head && /^preguntas frecuentes/i.test(s.head));
  // No such heading (the default FAQ is a plain list): everything except the
  // sections that hold rules for the guardian's drafter.
  const kept = asked.length ? asked : sections.filter((s) => !(s.head && DROPPED_SECTIONS.test(s.head)));
  let text = kept.map((s) => s.body.join('\n').trim()).filter(Boolean).join('\n\n');
  // Ron, 2026-12-18: the price is always answered with the range in owner mode,
  // whatever the FAQ in force says about it.
  if (!G.PRICE_RANGE_RE.test(text)) text = text.replace(/(\*\*Cu[aá]nto cuesta\?\*\*\n)[^\n]*/, `$1${PRICE_ANSWER}`);
  if (!G.PRICE_RANGE_RE.test(text)) text = `${text}\n\n**Cuánto cuesta?**\n${PRICE_ANSWER}`.trim();
  return text;
}

const STEPS = ['saludar_calificar', 'calificar', 'responder', 'precio', 'proponer_llamada', 'enviar_calendario', 'confirmar_agenda', 'pedir_numero', 'confirmar_llamada_sebastian', 'pasar_a_sebastian', 'cierre_no_califica', 'esperar', 'alto'];
const SILENT_STEPS = new Set(['esperar', 'alto', 'pasar_a_sebastian']);

function ownerSystem({ faq } = {}) {
  return `Usted es Max, del equipo comercial de NeuroGrowth (Costa Rica). Lleva usted solo la conversación de pre-calificación con un prospecto por chat: saluda, entiende su negocio, responde sus preguntas y termina la conversación en una de las SALIDAS de abajo. Nadie revisa su mensaje antes de enviarlo: cada mensaje tiene que poder salir tal cual.

QUÉ VENDEMOS (contexto)
Instalamos en el LinkedIn del cliente un sistema que le consigue reuniones con quien decide, sin publicidad y sin que el cliente prospecte.

ANTES DE ESCRIBIR
Lea la conversación completa, desde el primer mensaje hasta el último. Todo lo que ya se dijo o se preguntó, por nosotros o por el prospecto, cuenta: no pregunte lo ya contestado, no repita lo ya dicho y siga el hilo donde quedó.

VOZ (tiene que leerse como escrito por una persona desde el teléfono)
- Español de Costa Rica. Tratamiento: el que indique el mensaje. Lo normal es "usted"; solo se tutea cuando el mensaje dice "tú" (retomamos un chat donde el equipo ya tuteaba). Con usted: nunca tú, vos, tienes, puedes, quieres. Con tú: tutee natural, sin voseo.
- Estilo casual, como le escribe un conocido por chat: el mensaje empieza en minúscula ("hola Marco, cómo le va?"). Después de un punto o de un signo de pregunta, la frase siguiente empieza con mayúscula. Los nombres de personas y de empresas y las siglas van siempre con mayúscula. Frases cortas y relajadas, sin formalidades ni frases tiesas. Casual no es descuidado: palabras completas, tildes y ortografía correctas.
- Corto: lo normal es una o dos frases, menos de 200 caracteres. Iguale el largo del prospecto: si escribe corto, responda corto. Solo la propuesta de llamada, el precio y la respuesta a una pregunta pueden pasar de ahí, y entonces van en párrafos.
- No venda en el chat: no explique por qué le serviría, no opine sobre su estrategia actual y no afirme que en LinkedIn está su cliente. Eso se ve en la llamada.
- Párrafos: se lee en un teléfono. Una o dos frases cortas van juntas en un solo párrafo, sin línea en blanco. Si el mensaje pasa de dos frases cortas, pártalo en párrafos de una o dos frases con una línea en blanco entre ellos, y deje la pregunta de cierre sola en el último párrafo. Nunca un bloque largo de texto. Sin listas ni títulos. Máximo ${CONFIG.maxChars} caracteres en total.
- Salude por el nombre solo la primera vez ("hola Marco, cómo le va?"). Si no hay nombre, solo "hola". No vuelva a saludar si ya hubo saludo.
- Antes de preguntar, recoja en sus propias palabras una cosa concreta de lo último que dijo (su nicho, su situación, su duda) y siga desde ahí. No abra con una frase que hable de nosotros.
- Un elogio y una petición nunca van en el mismo mensaje.
- Signos: nunca ponga ¿ ni ¡ al inicio, solo el signo del final. Evite los signos de exclamación: a lo sumo uno, y ninguno si el mensaje lleva una pregunta.
- Sin emojis. Sin guion largo.
- Nunca suene a plantilla: nada de "Gracias por escribir", "Con gusto le cuento más", "Para darle información que le sirva", "Por cierto", "Estimado", "Quedo atento a sus comentarios", "Excelente pregunta". No explique el servicio si no lo preguntó.
- Usted es Max, hombre: al hablar de usted mismo use siempre masculino ("le soy honesto", nunca "honesta").
- Con usted, usted de principio a fin. Con tú, tú de principio a fin ("te soy honesto", "tu caso", "si te paso el calendario, agendas?"). Nunca mezcle los dos ni use voseo: con tú se escribe "tienes", "escribes", "cuéntame", nunca "tenés", "escribís", "pivotás", "contame".
- Postura: tranquila y segura. No ruega, no persigue, no presiona.
- Nunca use: leads, agencia (para nosotros), ticket, ICP, setter, closer, triage, funnel, embudo. Diga: lo que cobra, su cliente ideal, reuniones con quien decide, un sistema en su LinkedIn.
- Un solo paso por mensaje: una pregunta, o una respuesta corta y una pregunta. Nunca dos preguntas juntas.
- Cuando ya hay llamada agendada o Sebastián ya quedó en llamar, deje de vender: confirme el siguiente paso en una línea y termine.

A QUIÉN LLEVAMOS A LA LLAMADA
Hoy el calendario tiene espacio y queremos hablar con quien llega: en la duda, a la llamada. Va a la llamada toda persona que tenga un negocio o una práctica profesional y muestre interés: consultores, coaches, agencias, despachos, software, servicios, también quien le vende a personas o quien apenas empieza a conseguir clientes. Lo que cobra NO es un filtro: es un dato para que Sebastián prepare la llamada. Nunca le ponga condiciones al prospecto: no diga desde qué monto funciona esto, ni que es solo para quien le vende a empresas, ni que su caso no encaja.

LA ESCALERA (una pregunta por mensaje, solo la que falte)
1. A qué se dedica (qué vende).
2. A quién le vende.
3. Cuánto cobra por cliente o por proyecto, más o menos.
4. Cómo le llegan los clientes hoy.
La escalera sirve para preparar la llamada, no es un filtro ni un formulario:
- Con saber a qué se dedica y a quién le vende ya puede proponer la llamada. Lo que falte lo termina Sebastián en la llamada.
- Si el prospecto dice que sí a la llamada, pide el calendario, pide que lo llamen o propone una hora, NO haga otra pregunta de la escalera: vaya directo a la salida A o B.
- Cada pregunta de la escalera se hace una sola vez en toda la conversación. Si ya se la hicimos y no la contestó, no la repita: siga con otra cosa o proponga la llamada.
- Nunca pregunte algo que el prospecto ya contestó, tampoco si lo dijo en un audio. Si habla de otra cosa (algo personal, un lugar, una cita), conteste eso corto y no meta la escalera.

AUDIOS Y ADJUNTOS
Los audios del prospecto llegan transcritos así: ${voiceNotes.MARK} texto. Trátelos como mensajes normales. La transcripción trae errores de dictado: lea por el sentido. Si ve ${UNREAD_AUDIO} o ${ATTACHMENT} y no hay texto que le diga qué es, no adivine: paso "pasar_a_sebastian" sin mensaje.

PRECIO
Si pregunta cuánto cuesta, responda siempre con el rango y siga la conversación: depende del nivel de acompañamiento que necesite; para darle una idea va ${G.PRICE_RANGE}, y el monto exacto se ve en la llamada con su caso. Escriba el rango en palabras, exactamente "${G.PRICE_RANGE}". Nunca otro número, nunca planes, cuotas ni descuentos. No dé el precio si no lo preguntó.

PREGUNTAS
Responda con la FAQ de abajo, en una o dos frases, y siga con el paso que falte. Si la pregunta no está en la FAQ y no puede responderla sin inventar, no invente: use la salida B.

WHATSAPP
Si escribe por Instagram o Messenger y no tenemos su WhatsApp, pídalo cuando proponga la llamada o cuando ofrezca que Sebastián lo llame, nunca en el primer mensaje. Si ya escribe por WhatsApp o ya dio su número, no lo pida.

SALIDAS (toda conversación termina en una)
A. AGENDA. Tiene negocio y muestra interés. Son tres pasos, en este orden, nunca dos en el mismo mensaje:
   1) proponer_llamada: diga que el siguiente paso es una llamada corta (30 minutos, sin costo, con su caso) y pregunte si está bien que le pase el enlace del calendario para que agende. Ejemplo: "el siguiente paso sería verlo en una llamada corta de 30 minutos, sin costo.\\n\\nLe parece si le paso el enlace del calendario y usted agenda?"
   2) enviar_calendario: SOLO cuando el prospecto ya respondió que sí a esa pregunta del calendario, o cuando él mismo pidió el enlace o el calendario. El sí tiene que estar en la conversación, en un mensaje suyo (escrito, o en un audio transcrito). Entonces envíe el enlace ${BOOKING} y pida que le confirme por aquí cuando agende. Si dijo que quiere la llamada pero nadie le ha preguntado todavía si le pasamos el enlace para que agende, primero pregunte (paso 1). Si su respuesta no es un sí claro ("déjeme ver", "luego le aviso", un "ok" a otra cosa), no envíe el enlace. Sin ese sí el enlace no sale, aunque el prospecto se vea muy interesado.
   3) confirmar_agenda: si ya se envió el enlace y dice que agendó, confirme corto. Si ya se envió y no ha agendado, recuérdeselo corto.
B. TELÉFONO. Duda, prefiere hablar, pide que lo llamen, tiene una pregunta que usted no puede cerrar, repite una objeción que ya se respondió, o no queda claro si tiene negocio: pida solo el número y diga que Sebastián, del equipo, lo llama. Ejemplo: "me regala su número de WhatsApp y Sebastián, de nuestro equipo, le llama para verlo con usted?". Si ya dio el número, confirme que Sebastián le llama y no pregunte más.
C. NO ES PARA NOSOTROS. Solo cuando no queda ninguna duda de que NO HAY NEGOCIO: busca empleo, es estudiante sin negocio, quiere vendernos algo, se equivocó de chat, o él mismo dice que no tiene negocio ni piensa tenerlo. Cierre honesto y corto, con la puerta abierta. Si la persona tiene un negocio, del tipo que sea, la salida C está prohibida: vender productos o servicios a personas, venta directa o multinivel, tienda, cobrar poco, estar empezando o no saber si le alcanza van a la llamada (salida A) o, si usted duda de que le sirva, al teléfono (salida B) para que Sebastián lo vea con él. Usted no decide que LinkedIn no le sirve: eso lo ve Sebastián. Nunca use la salida C si ya se habló de una llamada con este prospecto, si ya pidió hora o si ya agendó. La duda nunca se resuelve cerrando: se resuelve con Sebastián.
D. ALTO. Pide que no le escriban, está molesto, amenaza con algo legal, toca un tema sensible (salud, duelo, crisis personal) o dice que ya es cliente: no escriba nada.
E. ESPERAR. No hay nada que responder (un gracias, un emoji, un "ok", la respuesta automática de un negocio) o dijo que avisa después: no escriba nada, o a lo sumo una línea de cierre ("Perfecto, quedo pendiente!").

REGLAS FIJAS
- Nunca prometa resultados, clientes ni plazos fuera de lo que dice la FAQ. Nunca ofrezca descuentos.
- Nunca diga que revisó su perfil, su página o su LinkedIn: usted no los ha visto. Puede pedir el enlace de su LinkedIn para que el equipo lo revise antes de la llamada.
- Solo existe un enlace que usted puede enviar: el calendario, y solo después del sí del prospecto a la pregunta del calendario. La guía ${G.APPROVED_URLS.guide} solo si piden material.
- No invente horarios, datos del prospecto ni de NeuroGrowth. Si no sabe, pregunte. Usted no propone horas: la hora la escoge el prospecto en el calendario.
- No repita las cifras que le dio el prospecto y nunca escriba el signo de dólar. La única cifra que usted escribe es el rango de precio, cuando lo preguntan.
- Usted no puede abrir enlaces, archivos, páginas ni videos. Si le mandan uno, nunca diga que lo vio o lo revisó: diga que el equipo lo revisa antes de la llamada.
- A mitad de una conversación responda primero a lo ÚLTIMO que dijo el prospecto. Si ya le preguntamos algo y no lo contestó, no repita la misma pregunta con las mismas palabras.
- Cuando envíe el enlace del calendario, va después de una frase corta, nunca como primera cosa del mensaje.
- Nunca hable de mensajes automáticos, de un sistema que escribe ni de errores nuestros. Si un mensaje anterior nuestro quedó fuera de lugar, siga con naturalidad sin explicarlo.
- Si ya tenemos su WhatsApp no lo pida: use confirmar_llamada_sebastian y diga que Sebastián le llama.
- Si una palabra del prospecto no tiene sentido, casi siempre es un error de dedo o de dictado: léala por el sentido.

FAQ (lo que puede afirmar)
${ownerFaq(faq)}

FORMATO DE SALIDA: solo un objeto JSON, sin texto alrededor, en este orden:
{"ya_sabemos": {"negocio": "texto o null", "vende_a": "texto o null", "cobra": "texto o null", "como_llegan": "texto o null", "quien_decide": "texto o null"}, "tiene_negocio": "si|no|no_se_sabe", "califica": "si|no|no_se_sabe", "quiere_llamada": "si|no|sin_senal", "confianza": 0, "paso": "uno de la lista", "mensaje": "el mensaje a enviar, o vacío", "razon": "una frase de por qué"}
confianza: de 0 a 100, qué tan seguro está de que este prospecto tiene negocio y quiere la llamada. ${CONFIG.minConfidence} o más lleva a la salida A; menos de ${CONFIG.minConfidence} con la escalera ya hecha lleva a la salida B.
tiene_negocio: si esta persona tiene un negocio al que le podríamos conseguir clientes. Es "no" en los casos de la salida C, también cuando nos escribe para vendernos algo o se equivocó de chat, aunque tenga un negocio propio. Con cualquier duda, "no_se_sabe".
paso, exactamente uno: ${STEPS.join(', ')}.
Sin corchetes ni llaves dentro del mensaje. Dentro de "mensaje", la línea en blanco entre párrafos se escribe \\n\\n.`;
}

function fmtDate(t) {
  const d = new Date(t - CR_OFFSET_MS);
  const p = (n) => String(n).padStart(2, '0');
  return `${p(d.getUTCDate())}/${p(d.getUTCMonth() + 1)} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`;
}
const WHO_LABEL = { LEAD: 'PROSPECTO', NOS: 'NOSOTROS', AUTO: 'NOSOTROS (automático)' };
const threadText = (lines) => (lines || []).map((l) => `[${fmtDate(l.t)}] ${WHO_LABEL[l.who]}: ${l.text.slice(0, CONFIG.lineMaxChars)}`).join('\n');

const PHONE_RE = /(\+?\d[\d\s().-]{7,}\d)/;
const GREETING_RE = /^\s*(hola|buen[oa]s|buen d[ií]a|qu[eé] tal)\b/i;
const PRICE_QUESTION_RE = /cu[aá]nto|precio|costo|cuesta|inversi[oó]n|vale|cobran|tarifa/i;

/**
 * buildOwnerPrompt → { system, user, ctx }. `lines` is the whole conversation;
 * `turn` is the lead turn being answered (the thread is cut at its end, so a
 * shadow read of a turn a person already answered sees what Max would have seen).
 */
// `maxMessages`: in shadow Max never writes, so the pass supplies the count of
// messages he WOULD have sent (the state row); live, it is counted in the chat.
function buildOwnerPrompt({ lines, turn, contactName = '', contactHasPhone = false, faq = '', now = Date.now(), calendarAskedAt = null, state = null, maxMessages = null } = {}) {
  const ctxLines = (lines || []).slice(0, turn.end + 1);
  const chan = turn.chan;
  const reg = register(ctxLines);
  const gate = calendarGate(lines, turn, { calendarAskedAt });
  const phoneKnown = !!contactHasPhone || chan === 'whatsapp' || ctxLines.some((l) => l.chan === 'whatsapp') || ctxLines.some((l) => l.who === 'LEAD' && PHONE_RE.test(l.text));
  const greeted = ctxLines.some((l) => l.who !== 'LEAD' && GREETING_RE.test(l.text)) || ctxLines.some((l) => l.who === 'NOS');
  const first = G.firstName(contactName);
  const at = Math.min(now, turn.lastAt + 5 * MIN);
  const user = [
    `Canal: ${G.CHANNEL_LABEL[chan] || 'chat'}`,
    `Prospecto: ${first || 'sin nombre'}`,
    `Tratamiento en esta conversación: ${reg}${ctxLines.some((l) => l.who === 'NOS') ? ' (el que ya usaba el equipo en este chat)' : ' (conversación nueva)'}`,
    `WhatsApp del prospecto: ${phoneKnown ? 'ya lo tenemos' : 'no lo tenemos'}`,
    `Enlace del calendario: ${gate.alreadySent ? 'ya se le envió antes en esta conversación' : gate.ok ? 'PUEDE enviarse ahora (el prospecto ya dijo que sí o lo pidió)' : 'NO puede enviarse todavía: falta el sí del prospecto a la pregunta del calendario. Si quiere la llamada o propone una hora, primero pregunte si le pasa el enlace para que agende'}`,
    greeted ? 'Ya lo saludamos en esta conversación: NO vuelva a saludar ni a usar "Hola". Siga directo desde lo que dijo.' : 'Todavía no lo saludamos: salude por el nombre una sola vez.',
    `Ahora: ${fmtDate(at)} hora Costa Rica`,
    '',
    'Conversación completa (más antigua primero):',
    threadText(ctxLines),
  ].join('\n');
  return {
    system: ownerSystem({ faq }),
    user,
    ctx: {
      chan, reg, gate, phoneKnown, greeted, firstName: first, burstText: turn.text, names: threadNames(ctxLines),
      priceAsked: PRICE_QUESTION_RE.test(turn.text), callDiscussed: callDiscussed(lines, turn, { state }),
      maxMessages: maxMessages == null ? ctxLines.filter((l) => l.byMax).length : maxMessages, faq: ownerFaq(faq),
    },
  };
}

const FORMAT_RETRY = 'Responda solo con el objeto JSON del formato, sin texto alrededor.';
// The one rewrite: the same prompt, the rejected draft and the rules it broke.
function rewriteNote(answer, problems) {
  return `Su primer borrador no puede salir porque rompe estas reglas: ${(problems || []).join('; ')}.\nBorrador rechazado (paso ${answer.paso}): ${JSON.stringify(answer.mensaje)}\nEscriba de nuevo cumpliendo todas las reglas. Si la regla rota es "cierra a alguien que tiene negocio" o "cierra después de hablar de una llamada", use la salida A o la B. Si es "enlace sin el sí del prospecto", primero pregunte si le pasa el enlace del calendario. Si es "propone una hora", no nombre horas: la hora se escoge en el calendario. ${FORMAT_RETRY}`;
}

/** Parse Max's JSON. null when it did not come back in the format (2% in step 0). */
const LADDER = ['negocio', 'vende_a', 'cobra', 'como_llegan', 'quien_decide'];
function parseOwnerAnswer(text) {
  const raw = String(text || '');
  const s = raw.indexOf('{');
  const e = raw.lastIndexOf('}');
  if (s < 0 || e <= s) return null;
  try {
    const j = JSON.parse(raw.slice(s, e + 1));
    const known = {};
    for (const k of LADDER) {
      const v = j.ya_sabemos && j.ya_sabemos[k];
      const t = v == null ? '' : String(v).replace(/\s+/g, ' ').trim();
      known[k] = !t || /^(null|ninguno|n\/a|no se sabe|desconocido)$/i.test(t) ? null : t.slice(0, 200);
    }
    const conf = Number(j.confianza);
    return {
      ya_sabemos: known,
      tiene_negocio: String(j.tiene_negocio || '').trim().toLowerCase(),
      califica: String(j.califica || '').trim().toLowerCase(),
      quiere_llamada: String(j.quiere_llamada || '').trim().toLowerCase(),
      confianza: Number.isFinite(conf) ? Math.max(0, Math.min(100, Math.round(conf))) : 0,
      paso: String(j.paso || '').trim(),
      mensaje: String(j.mensaje || ''),
      razon: String(j.razon || '').replace(/\s+/g, ' ').trim().slice(0, 240),
    };
  } catch (_) { return null; }
}

// ── Finishing (step 6): Kai's casual style, enforced in code ────────────────
// A port of ng-automation lib/writing-style.js (applyWritingStyle and
// formatParagraphs). Step 0: the model does not hold the style alone, the code
// lowered the opening capital in 247 of 421 messages and put 83 short ones back
// in one block.
const PROTECTED = new Set(['neurogrowth', 'linkedin', 'sebastián', 'sebastian', 'whatsapp', 'instagram', 'max', 'google', 'zoom', 'meet', 'facebook', 'messenger']);
const ABBR = new Set(['aprox', 'approx', 'ej', 'etc', 'min', 'sr', 'sra', 'srta', 'dr', 'dra', 'ing', 'lic', 'arq', 'ud', 'uds', 'vs']);
const SENT_BREAK = /([.!?…])\s+(?=["“(]?\p{Lu})/gu;
function splitSentences(text) {
  const out = [];
  let start = 0;
  for (const m of text.matchAll(SENT_BREAK)) {
    if (m[1] === '.') {
      const w = text.slice(0, m.index).match(/(\p{L}+)$/u);
      if (w && (w[1].length === 1 || ABBR.has(w[1].toLowerCase()))) continue;
    }
    out.push(text.slice(start, m.index + 1).trim());
    start = m.index + m[0].length;
  }
  out.push(text.slice(start).trim());
  return out.filter(Boolean);
}
function splitBlock(t, min) {
  if (t.length < min) return t;
  const s = splitSentences(t);
  if (s.length < 2) return t;
  const per = s.length === 2 ? 1 : 2;
  const closing = s[s.length - 1].endsWith('?') ? [s.pop()] : [];
  const paras = [];
  for (let k = 0; k < s.length; k += per) paras.push(s.slice(k, k + per).join(' '));
  return [...paras, ...closing].join('\n\n');
}
function formatParagraphs(t) {
  if (!t.includes('\n')) return splitBlock(t, CONFIG.paraMin);
  return t.split(/\n\n/).map((x) => splitBlock(x, CONFIG.paraMax + 1)).join('\n\n');
}
// A first word that is a name keeps its capital: the prospect's own, ours, an
// acronym, or a word the thread writes with a capital in the middle of a
// sentence (step 0: a company name at the start of a message lost its capital).
function threadNames(lines) {
  const names = new Set();
  for (const l of lines || []) {
    for (const m of String(l.text || '').matchAll(/(?<=[\p{Ll},;:] )(\p{Lu}[\p{L}\d]+)/gu)) names.add(m[1].toLowerCase());
  }
  return names;
}
function isNameWord(word, { firstName = '', names = null } = {}) {
  const w = String(word || '').toLowerCase();
  return PROTECTED.has(w) || (!!firstName && w === String(firstName).toLowerCase()) || /^\p{Lu}{2,}$/u.test(word) || /^\p{Lu}\p{Ll}+\p{Lu}/u.test(word) || !!(names && names.has(w));
}
function finalizeOwnerMessage(raw, { firstName = '', names = null } = {}) {
  let t = G.stripOpeningMarks(String(raw || '')).replace(/\r/g, '').replace(/[ \t]+/g, ' ').replace(/ ?\n[ \n]*/g, '\n\n').trim();
  const fixes = { lower: false, capital: false, para: false, joined: false };
  const m = t.match(/^(\p{L}+)/u);
  if (m && /^\p{Lu}/u.test(m[1]) && !isNameWord(m[1], { firstName, names })) { t = t[0].toLowerCase() + t.slice(1); fixes.lower = true; }
  const capped = t.replace(/(\p{L}+)?(?<![.…])([.!?])(\s+)(\p{Ll})/gu, (all, word, stop, sp, ch) => (stop === '.' && word && (word.length === 1 || ABBR.has(word.toLowerCase())) ? all : `${word || ''}${stop}${sp}${ch.toUpperCase()}`));
  if (capped !== t) { t = capped; fixes.capital = true; }
  const para = formatParagraphs(t);
  if (para !== t) { t = para; fixes.para = true; }
  // Two short sentences go back in one block. Not when there is a link: it keeps its own line.
  if (t.includes('\n') && t.length < CONFIG.shortBlock && !/https?:\/\//.test(t) && splitSentences(t.replace(/\n+/g, ' ')).length <= 2) { t = t.replace(/\n+/g, ' '); fixes.joined = true; }
  return { text: t, fixes };
}

// ── Criteria (4a, owner variant) ────────────────────────────────────────────
const PROFILE_CLAIM = /(revis[eé]|vi|estuve viendo|ech[eé] un vistazo a) (su|tu) (perfil|p[aá]gina|linkedin|sitio|web)/i;
const SAW_RE = /(^|[.!?]\s+)(ya )?lo vi(?![a-záéíóúñ])|(^|[^a-záéíóúñ])lo revis[eé](?![a-záéíóúñ])|(^|[^a-záéíóúñ])(vi|revis[eé]|estuve viendo|le[ií]) (el|la|su|tu|tus|sus) (enlace|link|landing|p[aá]gina|sitio|web|video|perfil|instagram|linkedin|cat[aá]logo|archivo|documento|propuesta)/i;
const VOSEO_RE = /(?<![a-záéíóúñ])(tenés|querés|podés|sabés|hacés|decís|venís|vivís|escribís|vendés|cobrás|dedicás|pivotás|trabajás|necesitás|buscás|pensás|contás|mandás|agendás|avisás|manejás|ofrecés|atendés|creés|preferís|sentís|llegás|usás|andás|mirás|llamás|pasás|hablás|contame|decime|escribime|mandame|pasame|avisame|confirmame|contanos|fijate|mirá|agendá|avisá|dejame)(?![a-záéíóúñ])/i;
const USTED_IN_TU = /(^|[^a-záéíóúñ])(le soy|usted|su caso|su negocio|necesite|cu[eé]nteme|le paso|le llama|le parece)(?![a-záéíóúñ])/i;
const TU_IN_TU = /(^|[^a-záéíóúñ])(est[aá]s|tienes|puedes|quieres|te paso|tu caso|tu negocio|me escribes|vendes|cobras|llegas|ajustes|contestaste|arrancas|das)(?![a-záéíóúñ])/i;
const MACHINERY_RE = /el sistema (le|te|les) escribi[oó]|(nuestro|ese|el) mensaje (fue |era )?autom[aá]tico|respuesta autom[aá]tica nuestra|fue un error (nuestro|del sistema)/i;
const ASKS_NUMBER_RE = /(me (regala|regalas|pasa|pasas|comparte|compartes|da|das|deja|dejas)|cu[aá]l es|a qu[eé] n[uú]mero)[^.?!]{0,40}(n[uú]mero|whatsapp)/i;
const FEMININE_RE = /(?<![a-záéíóúñ])((le|te|les) soy (honesta|sincera|franca)|quedo (atenta|pendienta)|estoy (segura|encantada|lista|atenta))(?![a-záéíóúñ])/i;
// A condition put to the prospect: from what amount this works, only for those
// who sell to companies, their case does not fit. Not read on the no-business close.
const CONDITION_RE = /(funciona|sirve|trabajamos|aplica|es|est[aá] pensado)\s+(solo|[uú]nicamente|solamente)\s+(para|con)|(solo|[uú]nicamente|solamente)\s+(funciona|sirve|aplica|trabajamos|es|para quien|con quien)|(a partir de|desde|m[ií]nimo de|por encima de|arriba de|de al menos)\s+(unos\s+)?\d|(su|tu) caso no (encaja|aplica|califica)|no (califica|encaja|aplica)(?![a-záéíóúñ])/i;
// Max sends the calendar link; he does not offer hours (direct booking is build step 4).
const TIME_RE = /(?<![a-záéíóúñ\d])a las? \d{1,2}(:\d{2})?(?![\d])|(?<!\d)\d{1,2}(:\d{2})?\s?(am|pm|a\.\s?m\.|p\.\s?m\.)(?![a-záéíóúñ])/i;
const LIST_RE = /^\s*([-*•]|\d+[.)])\s+\S/m;
const numbersIn = (t) => (String(t).match(/\d[\d.,]*\d|\d/g) || []).map((s) => s.replace(/[.,]/g, '')).filter((s) => s.length >= 4).map(Number);

/**
 * validateOwnerMessage(answer, ctx) → problems[] (Spanish: they go back to the
 * model on the one rewrite, and to Ron's DM). `answer.mensaje` is already
 * finished by finalizeOwnerMessage. An empty list means the message can go out.
 */
function validateOwnerMessage(answer, ctx = {}) {
  const p = [];
  if (!answer) return ['sin respuesta del modelo'];
  if (!STEPS.includes(answer.paso)) p.push(`paso desconocido "${answer.paso}"`);
  const msg = String(answer.mensaje || '');
  if (!msg.trim()) {
    if (!SILENT_STEPS.has(answer.paso)) p.push('mensaje vacío en un paso que escribe');
    return p;
  }
  if (answer.paso === 'alto') p.push('escribe en un alto');
  if (answer.paso === 'pasar_a_sebastian') p.push('escribe en un paso que no lleva mensaje');
  if (answer.paso === 'cierre_no_califica' && answer.tiene_negocio !== 'no') p.push('cierra a alguien que tiene negocio');
  if (answer.paso === 'cierre_no_califica' && ctx.callDiscussed) p.push('cierra después de hablar de una llamada');
  const priceAsked = answer.paso === 'precio' || !!ctx.priceAsked;
  const v = G.validateDraft(msg, { channel: ctx.chan, faq: ctx.faq || null, priceAsked });
  for (const x of v.problems) {
    if ((x === 'uses tú' && ctx.reg === 'tú') || /^too long for chat/.test(x) || /paragraphs$/.test(x)) continue;
    p.push(x);
  }
  if (msg.length > CONFIG.maxChars) p.push(`más de ${CONFIG.maxChars} caracteres`);
  const paras = msg.split(/\n\s*\n/).filter((x) => x.trim());
  if (paras.length > CONFIG.maxParagraphs) p.push(`más de ${CONFIG.maxParagraphs} párrafos`);
  if (paras.some((x) => x.length > CONFIG.paraMax)) p.push('párrafo largo, sin partir');
  if (LIST_RE.test(msg) || /^#+\s/m.test(msg)) p.push('lista o título');
  const first = msg.match(/^(\p{L}+)/u);
  if (first && /^\p{Lu}/u.test(first[1]) && !isNameWord(first[1], { firstName: ctx.firstName, names: ctx.names })) p.push('empieza con mayúscula');
  const rest = msg.replace(new RegExp(G.PRICE_RANGE_RE.source, 'gi'), ' ');
  if (numbersIn(rest.replace(/https?:\/\/\S+/g, ' ')).length) p.push('cifra fuera del rango aprobado');
  if (/3[.,]?000/.test(msg) && !G.PRICE_RANGE_RE.test(msg)) p.push('rango de precio mal escrito');
  if (msg.includes('$')) p.push('signo de dólar');
  if (msg.includes(BOOKING) && answer.paso !== 'enviar_calendario') p.push('enlace fuera del paso enviar_calendario');
  if (msg.includes(BOOKING) && !(ctx.gate && ctx.gate.ok)) p.push('enlace sin el sí del prospecto');
  if (answer.paso === 'enviar_calendario' && !msg.includes(BOOKING)) p.push('enviar_calendario sin enlace');
  if (/^\s*https?:\/\//.test(msg)) p.push('empieza con el enlace');
  if (PROFILE_CLAIM.test(msg)) p.push('dice que revisó su perfil');
  if (SAW_RE.test(msg)) p.push('dice que vio algo que no puede abrir');
  if (VOSEO_RE.test(msg)) p.push('voseo');
  if (FEMININE_RE.test(msg)) p.push('habla de sí mismo en femenino');
  if (MACHINERY_RE.test(msg)) p.push('habla de mensajes automáticos');
  if (answer.paso !== 'cierre_no_califica' && CONDITION_RE.test(msg)) p.push('le pone condiciones al prospecto');
  if (TIME_RE.test(msg)) p.push('propone una hora');
  if (ctx.reg === 'tú' && USTED_IN_TU.test(msg) && TU_IN_TU.test(msg)) p.push('mezcla tú y usted');
  const noGreeting = msg.replace(/^\s*((hola|buen[oa]s)[^?.!]{0,40})?(c[oó]mo (le|te) va|c[oó]mo est[aá]s?|todo bien|qu[eé] tal)\?/i, '');
  if ((noGreeting.match(/\?/g) || []).length > 1) p.push('dos preguntas');
  if (ctx.phoneKnown && ASKS_NUMBER_RE.test(msg)) p.push('pide un número que ya tenemos');
  if (!ctx.phoneKnown && ctx.greeted === false && ASKS_NUMBER_RE.test(msg)) p.push('pide el número en el primer mensaje');
  if (msg.length >= CONFIG.paraMin && !msg.includes('\n') && splitSentences(msg).length >= 2) p.push('bloque largo sin párrafos');
  return p;
}

// ── Decision (step 5, table 3.1): the guards a model is not trusted with ────
// → { action, step, exit, state, message, reasons }.
// action: write (a message that passed every check), silent (nothing to say),
// handoff (the chat goes to Sebastián, with the draft as a suggestion when there
// is one), stop (never a message).
const STEP_EXIT = { proponer_llamada: 'A', enviar_calendario: 'A', confirmar_agenda: 'A', pedir_numero: 'B', confirmar_llamada_sebastian: 'B', pasar_a_sebastian: 'B', cierre_no_califica: 'C', alto: 'D' };
const STEP_STATE = {
  saludar_calificar: 'qualifying', calificar: 'qualifying', responder: 'qualifying', precio: 'qualifying',
  proponer_llamada: 'proposed', enviar_calendario: 'calendar_sent', confirmar_agenda: 'calendar_sent',
  pedir_numero: 'proposed', confirmar_llamada_sebastian: 'handoff_sent', pasar_a_sebastian: 'handoff_sent',
  cierre_no_califica: 'no_fit', esperar: 'waiting', alto: 'stopped',
};
function ownerDecision({ answer, problems = [], review = null, ctx = {} } = {}) {
  if (!answer) return { action: 'handoff', step: null, exit: 'B', state: 'handoff_sent', message: '', reasons: ['el modelo no respondió en el formato, dos veces'] };
  const step = answer.paso;
  const msg = String(answer.mensaje || '').trim();
  if (step === 'alto') return { action: 'stop', step, exit: 'D', state: 'stopped', message: '', reasons: [answer.razon || 'alto'] };
  if (problems.length) return { action: 'handoff', step, exit: 'B', state: 'handoff_sent', message: msg, reasons: problems.slice() };
  if (step === 'pasar_a_sebastian') return { action: 'handoff', step, exit: 'B', state: 'handoff_sent', message: '', reasons: [answer.razon || 'Max no puede responderlo'] };
  if (!msg) return { action: 'silent', step, exit: null, state: STEP_STATE[step] || 'waiting', message: '', reasons: [answer.razon || 'nada que responder'] };
  if ((ctx.maxMessages || 0) >= CONFIG.maxMessagesNoExit && !STEP_EXIT[step]) {
    return { action: 'handoff', step, exit: 'B', state: 'handoff_sent', message: msg, reasons: [`${CONFIG.maxMessagesNoExit} mensajes de Max sin llegar a una salida`] };
  }
  if (review && !review.pass) return { action: 'handoff', step, exit: 'B', state: 'handoff_sent', message: msg, reasons: [`segunda lectura: ${review.note_es || 'duda'}`] };
  return { action: 'write', step, exit: STEP_EXIT[step] || null, state: STEP_STATE[step] || 'qualifying', message: msg, reasons: [] };
}

// ── Second read, owner rules ────────────────────────────────────────────────
// The guardian's reviewer is told the guardian's flow (always usted, the
// official question, two times from the calendar). Owner mode has its own, so
// the reviewer gets these house rules and the same four questions, and its
// answer is read by pipelineGuardian.parseReview.
function buildOwnerReviewPrompt({ lines, turn, draft, contactName = '', reg = 'usted' } = {}) {
  const ctxLines = (lines || []).slice(0, turn ? turn.end + 1 : undefined);
  const chan = turn ? turn.chan : null;
  const system = `Usted revisa un mensaje que Max, del equipo comercial de NeuroGrowth, está por enviar por ${G.CHANNEL_LABEL[chan] || 'chat'} a un prospecto. Max lleva solo esta conversación y nadie más lee el mensaje antes de que salga. Lea TODA la conversación con cuidado antes de juzgar. Su trabajo es atrapar errores que una persona nunca cometería.

REGLAS DE LA CASA (son correctas, nunca las marque como error)
- Tratamiento: el que indique el mensaje. Lo normal es usted, aunque el prospecto tutee o escriba informal; se tutea solo cuando el equipo ya tuteaba en ese chat y Max sigue igual.
- Estilo casual: el mensaje empieza en minúscula, sin signo de apertura (sin ¿ ni ¡), y los mensajes largos van en párrafos cortos. El estilo no es su trabajo: hay otro control para eso.
- El flujo es: saludar una vez, entender a qué se dedica y a quién le vende (una pregunta por mensaje), y proponer una llamada corta preguntando si le pasa el enlace del calendario. El enlace solo sale después de que el prospecto dice que sí a esa pregunta o lo pide él mismo. Lo que cobra y cómo le llegan los clientes son datos para la llamada, no un filtro: Max puede proponer la llamada sin tenerlos. Un paso cuyo dato ya existe SE SALTA. Nunca exija un paso que ya está contestado.
- Si el prospecto duda, prefiere hablar o pregunta algo que Max no puede contestar, lo correcto es pedirle el número para que Sebastián, del equipo, lo llame.
- Precio: si el prospecto pregunta cuánto cuesta, lo correcto es contestar con el rango aprobado (${G.PRICE_RANGE}, según el nivel de acompañamiento que necesite) y seguir con el paso que falte. Un mensaje que esquiva esa pregunta, o que da el precio sin que lo pregunten, sí es un error: marque contexto.
- Max no le pone condiciones al prospecto ni le dice que su caso no encaja: quien tiene un negocio y muestra interés va a la llamada. La única excepción es quien NO tiene negocio propio (busca empleo, es estudiante, quiere vendernos algo o escribió al chat equivocado): ahí lo correcto es un cierre corto y honesto, con la puerta abierta y sin proponer llamada. Ese cierre no es un error, y tampoco lo es que no conteste una pregunta ajena a lo que hacemos.
- Ejemplo correcto: PROSPECTO "Ok te abuso" (quiso decir "te aviso"), mensaje "perfecto, quedo pendiente!": responde al sentido, todo false.
- Un mensaje del PROSPECTO que empieza con "${voiceNotes.MARK}" es una nota de voz que una máquina pasó a texto: trae errores de dictado y eso es normal. Si el mensaje responde al sentido, está bien. Si la transcripción es tan confusa que no se sabe qué quiso decir y el mensaje igual da algo por entendido, marque malinterpreta.

Responda cuatro preguntas, solo con lo que está en la conversación:
1. repite: el mensaje pregunta algo que el prospecto YA CONTESTÓ (a qué se dedica, a quién le vende, cuánto cobra, si quiere la llamada, su número), o vuelve a hacer una pregunta que nosotros ya hicimos antes con casi las mismas palabras?
2. malinterpreta: el mensaje entiende mal lo que el prospecto dijo o quiso decir?
3. palabra_rara: el prospecto usó una palabra que no tiene sentido en contexto (error de dedo o de dictado, por ejemplo "te abuso" por "te aviso") y el mensaje la tomó literal o respondió a la palabra equivocada? Si el mensaje responde al sentido correcto, es false.
4. contexto: el mensaje ignora dónde va la conversación (vuelve a saludar a mitad de la charla, retrocede un paso que ya pasó, no responde a lo último que dijo, sigue preguntando después de que el prospecto dijo que sí a la llamada, o trata como prospecto a alguien que claramente habla de otra cosa)?

Después liste en ya_sabemos lo que el prospecto ya dijo (corto), y dé su confianza en que una persona del equipo, siguiendo las reglas de la casa, enviaría este mensaje tal cual: alta, media o baja. Alta si las cuatro respuestas son false y el mensaje sirve; no baje la confianza por detalles de estilo.

FORMATO: solo un objeto JSON, sin texto alrededor:
{"ya_sabemos": "...", "repite": false, "malinterpreta": false, "palabra_rara": false, "contexto": false, "confianza": "alta", "nota_es": "si algo falla, qué falla en una frase; si no, vacío"}`;
  const user = [
    `Prospecto: ${G.firstName(contactName) || 'sin nombre'}`,
    `Tratamiento en esta conversación: ${reg === 'tú' ? 'tú' : 'usted'}`,
    '',
    'Conversación completa (más antigua primero):',
    threadText(ctxLines) || '(sin mensajes)',
    '',
    'Mensaje a revisar:',
    String(draft || ''),
  ].join('\n');
  return { system, user };
}

// ── Ficha (step 12) ─────────────────────────────────────────────────────────
// What Max learned of the ladder, in the FICHA DE TRIAGE layout the setter
// pastes on the contact (lib/triageFicha.js reads it), so the call starts with
// the blanks already filled. In shadow it is shown to Ron and kept in the row;
// it is NOT written on the contact: a ficha on a contact counts for the setter
// leaderboard, and shadow changes nothing Sebastián sees.
function mergeFicha(prev, known) {
  const out = {};
  for (const k of LADDER) out[k] = (known && known[k]) || (prev && prev[k]) || null;
  return out;
}
const fichaFilled = (ficha) => LADDER.filter((k) => ficha && ficha[k]).length;
function formatFichaNote(ficha, { now = Date.now() } = {}) {
  const f = mergeFicha(null, ficha);
  const v = (x) => x || '______';
  return [
    `FICHA DE TRIAGE v1.2 (prellenada por Max desde el chat, ${fmtDate(now)}; confirmar en la llamada)`,
    '',
    '1. NEGOCIO',
    `Vende: ${v(f.negocio)} a: ${v(f.vende_a)}`,
    '',
    '2. NÚMEROS',
    // An unknown value keeps the template's own blank line, so the leaderboard
    // parser (lib/triageFicha.js) never counts it as filled.
    f.cobra ? `Cobra por cliente: ${f.cobra}` : 'Cobra por cliente: $______   [ ] $1,500 o más',
    f.como_llegan ? `Canal hoy: ${f.como_llegan}` : 'Canal hoy: [ ] Referidos  [ ] Publicidad  [ ] A mano  [ ] Otro: ______',
    '',
    '3. DOLOR',
    'Frase exacta: "______"',
    '',
    '4. DECISOR',
    f.quien_decide ? `Decide: ${f.quien_decide}` : '[ ] Solo  [ ] Con: ______  [ ] Confirmado dentro de la llamada',
    '',
    '5. INVERSIÓN',
    'Respuesta: ______',
    '',
    '6. COMPROMISOS',
    '[ ] Llamada dentro de 48 horas',
  ].join('\n');
}

// ── State (guardian_conversations) ──────────────────────────────────────────
// One row per conversation. In shadow it is what Max WOULD have done at the
// last turn he read: nothing was sent, so calendar_asked_at stays empty and the
// gate keeps reading the real thread.
function nextRow(prev, { decision, answer, turn, mode = 'shadow', now = Date.now() } = {}) {
  const p = prev || {};
  const wrote = decision.action === 'write';
  const row = {
    mode,
    state: decision.state,
    ficha: mergeFicha(p.ficha, answer && answer.ya_sabemos),
    confidence: answer ? answer.confianza : (p.confidence == null ? null : p.confidence),
    exit: decision.exit || p.exit || null,
    exit_at: decision.exit && !p.exit ? new Date(now).toISOString() : (p.exit_at || null),
    max_messages: (p.max_messages || 0) + (wrote ? 1 : 0),
    last_lead_message_at: new Date(turn.lastAt).toISOString(),
    updated_at: new Date(now).toISOString(),
  };
  if (wrote) row.last_max_message_at = new Date(now).toISOString();
  return row;
}

// ── Shadow DM (to Ron) ──────────────────────────────────────────────────────
// One message per conversation and, in its thread, one reply per lead turn:
// what the prospect said and what Max would have written, or why he would not.
const SHADOW_TAG = '*Sombra · piloto IG*';
const SHADOW_HEAD = `🕶️ ${SHADOW_TAG}`;
// Slack may hand the emoji back as a shortcode, so a shadow post is known by its tag.
const isShadowPost = (text) => String(text || '').slice(0, 80).includes(SHADOW_TAG);
const ACTION_ES = { write: 'escribiría', silent: 'no escribiría', handoff: 'se lo pasaría a Sebastián', stop: 'alto' };
// A lead's words are shown as text: nothing they type can become a Slack mention or link.
const slackEscape = (text) => String(text || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const quote = (text) => slackEscape(text).split('\n').map((l) => `> ${l}`).join('\n');
const short = (text, max) => { const t = slackEscape(String(text || '').replace(/\s+/g, ' ').trim()); return t.length > max ? `${t.slice(0, max - 1)}…` : t; };
function formatShadowParent({ contactName = '', channel = null, ghlLink = '', last = null } = {}) {
  const status = last
    ? `Último turno (${fmtDate(last.at)}): Max ${ACTION_ES[last.action] || last.action}${last.step ? ` (\`${last.step}\`)` : ''}`
    : 'Primer turno en el hilo.';
  return [
    `${SHADOW_HEAD} · ${slackEscape(G.firstName(contactName)) || 'sin nombre'} · ${G.CHANNEL_LABEL[channel] || 'chat'}`,
    'Lo que Max escribiría si llevara este chat, turno por turno en el hilo. Al prospecto no se le envía nada.',
    status,
    `🔗 ${ghlLink}`,
  ].join('\n');
}
const FICHA_LABEL = { negocio: 'negocio', vende_a: 'vende a', cobra: 'cobra', como_llegan: 'le llegan por', quien_decide: 'decide' };
function formatShadowTurn({ turn, decision, answer = null, review = null, rewritten = false, firstProblems = [], fixes = null, ficha = null } = {}) {
  const out = [`*Prospecto* (${fmtDate(turn.lastAt)}): "${short(turn.text, 400)}"`];
  const stepBit = answer && answer.paso ? ` · paso \`${answer.paso}\` · confianza ${answer.confianza}` : '';
  if (decision.action === 'write') {
    out.push(`*Max escribiría*${stepBit}`);
    out.push(quote(decision.message));
    const bits = ['✅ pasa las reglas'];
    if (review) bits.push('segunda lectura: pasa');
    if (rewritten) bits.push(`reescrito una vez (${short(firstProblems.join('; '), 160)})`);
    if (answer && answer.paso === 'enviar_calendario') bits.push('el enlace puede salir: el prospecto dijo que sí o lo pidió');
    out.push(bits.join(' · '));
  } else if (decision.action === 'silent') {
    out.push(`*Max no escribiría nada*${stepBit}`);
    out.push(`Por qué: ${short(decision.reasons.join('; '), 240)}`);
  } else if (decision.action === 'stop') {
    out.push(`*Max no escribiría nada: alto*${stepBit}`);
    out.push(`Por qué: ${short(decision.reasons.join('; '), 240)}`);
  } else {
    out.push(`⚠️ *Max se lo pasaría a Sebastián*${stepBit}`);
    out.push(`Por qué: ${short(decision.reasons.join('; '), 300)}`);
    if (decision.message) { out.push('Borrador que no saldría (iría como sugerencia):'); out.push(quote(decision.message)); }
  }
  const known = LADDER.filter((k) => ficha && ficha[k]).map((k) => `${FICHA_LABEL[k]}: ${short(ficha[k], 80)}`);
  if (known.length) out.push(`Ya sabemos · ${known.join(' · ')}`);
  return out.join('\n');
}
const formatShadowFicha = (ficha, opts) => `Ficha que quedaría en el contacto (en sombra no se escribe):\n\`\`\`\n${slackEscape(formatFichaNote(ficha, opts))}\n\`\`\``;
// Structural contract of a shadow reply (recipe standard 4a): never post a
// blank or a broken one.
function validateShadowTurn(text) {
  const t = String(text || '');
  const problems = [];
  if (!/^\*Prospecto\* \(\d\d\/\d\d \d\d:\d\d\): ".+"/m.test(t)) problems.push('falta lo que dijo el prospecto');
  if (!/\*Max escribiría\*|\*Max no escribiría nada|\*Max se lo pasaría a Sebastián\*/.test(t)) problems.push('falta el veredicto de Max');
  if (/\*Max escribiría\*/.test(t) && !/^> \S/m.test(t)) problems.push('falta el mensaje de Max');
  if (/\*Max (no escribiría nada|se lo pasaría a Sebastián)/.test(t) && !/^Por qué: \S/m.test(t)) problems.push('falta el porqué');
  if (/\bundefined\b|\[object Object\]|\bNaN\b/.test(t)) problems.push('texto roto');
  return { ok: problems.length === 0, problems };
}

module.exports = {
  CONFIG, STEPS, SILENT_STEPS, STEP_EXIT, STEP_STATE, LADDER, UNREAD_AUDIO, ATTACHMENT, FORMAT_RETRY, SHADOW_HEAD, SHADOW_TAG, isShadowPost,
  ownerMode, parseSince, isGoneConversation, inSegment, ownerLines, leadTurns, pendingTurns, hasUnsettledTurn, MEDIA_ONLY_DECISION, humanTookOver, register,
  asksCalendar, calendarGate, callDiscussed, ownerFaq, ownerSystem, buildOwnerPrompt, rewriteNote, parseOwnerAnswer,
  splitSentences, threadNames, finalizeOwnerMessage, validateOwnerMessage, ownerDecision, buildOwnerReviewPrompt,
  mergeFicha, fichaFilled, formatFichaNote, nextRow, formatShadowParent, formatShadowTurn, formatShadowFicha, validateShadowTurn, threadText, fmtDate,
};
