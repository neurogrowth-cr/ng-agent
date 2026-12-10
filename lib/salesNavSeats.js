// Sales Navigator seat watch. Recipe: ~/automations/ops/recipes/sales-nav-seat-watch.md
//
// Ron and Valeria, 2026-12-08: every Sales Navigator seat NeuroGrowth provides
// lasts 27 days from its activation (Ron, 2026-12-09) and is renewed by hand:
// the team asks the provider for a new line, the provider adds a row with a
// new activation link to their Google Sheet, and the team activates it. The
// sheet is the provider's and only grows (one row per renewal), so reading it
// by eye lets seats lapse. On 2026-12-08 four active clients had been without
// a seat for eight days.
//
// This file turns the sheet into one line per person: their latest row decides
// the state. It is read-only on the sheet and on the portal.
//
//   expired   the seat ran out and there is no newer row
//   activate  the provider added a row and nobody activated it yet
//   request   the seat ends within REQUEST_LEAD_DAYS: ask the provider now
//   ok        nothing to do
//   review    a date the code cannot read: a person looks at the sheet
//
// A person is matched to a dash client by LinkedIn profile slug
// (client_dashboards.linkedin_handler / linkedin_handlers). An inactive client
// is never an action: the seat is simply not renewed. A person with no dash
// match is treated as active, so an unknown name still alerts.
//
// A renewal line for someone who never had a seat, untouched for STALE_DAYS,
// leaves the daily DM (a list that never changes stops being read) and stays
// on the channel board for a decision: activate it or stop providing it. A
// client who had a seat and lost it never goes quiet.
//
// Escalation (Ron, 2026-12-10), each step once per seat:
//   1. the weekday DM, every day the action is open;
//   2. a post in the ops channel tagging the owners, when a seat has been
//      expired ESCALATE_EXPIRED_DAYS or a ready line has sat unactivated
//      ESCALATE_UNACTIVATED_DAYS;
//   3. a second DM to Valeria when a client has been without a seat for
//      SECOND_DM_DAYS.
// A seat with a note in the comments column skips steps 2 and 3.
// "Once" is kept without a table: each run logs the keys it escalated in
// agent_activity and the next run reads them back.
//
// Pure logic and the two readers live here so they test without booting the
// Slack app; index.js owns the cron and the posts.

const { notDemoDashboard } = require('./demoClient');

const CR_TZ = 'America/Costa_Rica';
const SEAT_DAYS = 27;
const REQUEST_LEAD_DAYS = 5;
const STALE_DAYS = 14;
const ESCALATE_EXPIRED_DAYS = 2;
const ESCALATE_UNACTIVATED_DAYS = 3;
const SECOND_DM_DAYS = 5;
const ESCALATION_MEMORY_DAYS = 90;
const DEFAULT_SHEET_ID = '1QT7tMiLH3K-PlY7ulgO9w783D2Za25Utqs6bOQ7T2kA';
// Google Sheets serial day 0 is 1899-12-30, which is 25569 days before 1970-01-01.
const SERIAL_EPOCH_OFFSET = 25569;
const DAY_MS = 24 * 3600 * 1000;

const HEADERS = {
  name: /^name$/i,
  linkedin: /^linkedin url$/i,
  email: /^primary email$/i,
  link: /^activation link$/i,
  status: /^status$/i,
  created: /^date created$/i,
  activated: /^activation date$/i,
  // Optional, added by NeuroGrowth (Ron, 2026-12-10): why a seat is blocked or
  // on hold, so the lists carry the context.
  comment: /^(comments?|comentarios?|notas?|notes?|observaciones)$/i,
};
const REQUIRED_HEADERS = ['name', 'linkedin', 'link', 'created', 'activated'];

const MONTHS = {
  jan: 0, ene: 0, feb: 1, mar: 2, apr: 3, abr: 3, may: 4, jun: 5, jul: 6,
  aug: 7, ago: 7, sep: 8, set: 8, oct: 9, nov: 10, dec: 11, dic: 11,
};

const SQL = {
  clients: `
    SELECT d.id, COALESCE(NULLIF(trim(d.client_name), ''), 'UNKNOWN CLIENT') AS client_name,
           COALESCE(d.is_active, false) AS is_active,
           d.linkedin_handler, d.linkedin_handlers
      FROM client_dashboards d
     WHERE ${notDemoDashboard('d')}
       AND (d.linkedin_handler IS NOT NULL OR d.linkedin_handlers IS NOT NULL)`,
  escalated: `
    SELECT output
      FROM agent_activity
     WHERE action = 'runSalesNavSeatWatch'
       AND event_type = 'report'
       AND status = 'ok'
       AND created_at > now() - make_interval(days => $1)`,
};

// The Costa Rica calendar day of `now`, as a Sheets serial number.
function crSerial(now) {
  const parts = new Intl.DateTimeFormat('en-CA', { timeZone: CR_TZ, year: 'numeric', month: '2-digit', day: '2-digit' }).formatToParts(now);
  const get = (t) => Number(parts.find((p) => p.type === t).value);
  return Math.round(Date.UTC(get('year'), get('month') - 1, get('day')) / DAY_MS) + SERIAL_EPOCH_OFFSET;
}

function serialToDate(serial) {
  return new Date((serial - SERIAL_EPOCH_OFFSET) * DAY_MS);
}

function shortDate(serial) {
  return new Intl.DateTimeFormat('es-CR', { timeZone: 'UTC', day: 'numeric', month: 'short' }).format(serialToDate(serial)).replace('.', '');
}

function crDateLabel(now) {
  return new Intl.DateTimeFormat('es-CR', { timeZone: CR_TZ, weekday: 'long', day: 'numeric', month: 'long' }).format(now);
}

// A date cell. The sheet holds real dates (the API returns a serial number);
// a provider who types "8 Oct" or "10 Nov 26" as text is read too, with the
// year taken as the one that puts the date closest to today. Returns
// { serial } for a date, { empty: true } for a blank, { bad: true } otherwise.
function parseSheetDate(value, todaySerial) {
  if (value === null || value === undefined) return { empty: true };
  if (typeof value === 'number') {
    return Number.isFinite(value) && value > 40000 && value < 80000 ? { serial: Math.floor(value) } : { bad: true };
  }
  const text = String(value).trim();
  if (!text) return { empty: true };
  const m = text.match(/^(\d{1,2})[\s\/-]+([A-Za-zÁÉÍÓÚáéíóú]{3,})\.?(?:[\s\/,-]+(\d{2}|\d{4}))?$/);
  if (!m) return { bad: true };
  const month = MONTHS[m[2].slice(0, 3).toLowerCase()];
  const day = Number(m[1]);
  if (month === undefined || day < 1 || day > 31) return { bad: true };
  const toSerial = (year) => {
    const t = Date.UTC(year, month, day);
    if (new Date(t).getUTCMonth() !== month) return null;
    return Math.round(t / DAY_MS) + SERIAL_EPOCH_OFFSET;
  };
  if (m[3]) {
    const year = m[3].length === 2 ? 2000 + Number(m[3]) : Number(m[3]);
    const serial = toSerial(year);
    return serial === null ? { bad: true } : { serial };
  }
  const thisYear = serialToDate(todaySerial).getUTCFullYear();
  const options = [thisYear - 1, thisYear, thisYear + 1].map(toSerial).filter((s) => s !== null);
  if (!options.length) return { bad: true };
  options.sort((a, b) => Math.abs(a - todaySerial) - Math.abs(b - todaySerial));
  return { serial: options[0] };
}

function safeDecode(text) {
  try { return decodeURIComponent(text); } catch { return text; }
}

// "https://www.linkedin.com/in/Laura-Morales-Ure%C3%B1a/?x" -> "laura-morales-ureña"
function linkedinSlug(value) {
  const text = safeDecode(String(value || '')).normalize('NFC').toLowerCase();
  const m = text.match(/linkedin\.com\/in\/([^\/?#\s,"'\]]+)/);
  return m ? m[1] : null;
}

function allLinkedinSlugs(value) {
  const text = safeDecode(String(value || '')).normalize('NFC').toLowerCase();
  const out = [];
  const re = /linkedin\.com\/in\/([^\/?#\s,"'\]]+)/g;
  let m;
  while ((m = re.exec(text))) out.push(m[1]);
  return out;
}

// A person's free text from the sheet, made safe for one Slack line: one
// line, no Slack markup, no em dash, at most 160 characters.
function cleanComment(value) {
  const text = String(value ?? '').replace(/[\r\n\t]+/g, ' ').replace(/[<>`*_~|]/g, '').replace(/\s*—\s*/g, ', ')
    .replace(/"/g, "'").replace(/\s{2,}/g, ' ').trim();
  return text.length > 160 ? `${text.slice(0, 157).trim()}...` : text;
}

function nameKey(value) {
  return String(value || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
}

// Rows of one tab (arrays of raw cell values) -> seat lines. Returns null when
// the tab has no header row this code knows, so the caller can tell "not the
// license tab" from "the license tab is empty".
function parseSeatRows(values, todaySerial, tab = '') {
  const rows = Array.isArray(values) ? values : [];
  let headerAt = -1;
  let cols = null;
  for (let i = 0; i < Math.min(rows.length, 5); i++) {
    const found = {};
    (rows[i] || []).forEach((cell, c) => {
      const label = String(cell ?? '').trim();
      for (const [key, re] of Object.entries(HEADERS)) if (found[key] === undefined && re.test(label)) found[key] = c;
    });
    if (REQUIRED_HEADERS.every((k) => found[k] !== undefined)) { headerAt = i; cols = found; break; }
  }
  if (!cols) return null;

  const lines = [];
  for (let i = headerAt + 1; i < rows.length; i++) {
    const row = rows[i] || [];
    const cell = (key) => (cols[key] === undefined ? null : row[cols[key]]);
    const name = String(cell('name') ?? '').trim();
    const slug = linkedinSlug(cell('linkedin'));
    const email = String(cell('email') ?? '').trim().toLowerCase();
    if (!name) continue;
    const link = String(cell('link') ?? '').trim();
    const created = parseSheetDate(cell('created'), todaySerial);
    const activated = parseSheetDate(cell('activated'), todaySerial);
    // A name with no profile, no email, no link and no dates is a placeholder
    // row ("NA"), not a seat.
    if (!slug && !email && !link && created.empty && activated.empty) continue;
    lines.push({
      tab, rowNumber: i + 1, name, slug, email,
      link: /^https?:\/\//i.test(link) ? link : '',
      status: String(cell('status') ?? '').trim().toLowerCase(),
      created, activated,
      comment: cleanComment(cell('comment')),
    });
  }
  return lines;
}

// slug -> { client_name, is_active }. When two dashboards hold the same
// profile (a retired duplicate card), the active one wins.
function buildClientIndex(clientRows) {
  const bySlug = new Map();
  for (const row of clientRows || []) {
    const slugs = new Set([...allLinkedinSlugs(row.linkedin_handler), ...allLinkedinSlugs(row.linkedin_handlers)]);
    for (const slug of slugs) {
      const current = bySlug.get(slug);
      if (!current || (!current.is_active && row.is_active)) {
        bySlug.set(slug, { client_name: String(row.client_name || '').trim(), is_active: Boolean(row.is_active) });
      }
    }
  }
  return bySlug;
}

function seatState(latest, previous, todaySerial) {
  if (latest.activated.bad || latest.created.bad) {
    return { state: 'review', sortKey: latest.rowNumber, note: `fecha ilegible en la fila ${latest.rowNumber} del sheet` };
  }
  // The seat that is live today, if any: the latest row once activated,
  // otherwise the row before it.
  const priorEnd = previous && previous.activated.serial ? previous.activated.serial + SEAT_DAYS : null;

  if (!latest.activated.serial) {
    const since = latest.created.serial || null;
    const waiting = since ? todaySerial - since : null;
    // Only a line for someone who never had a seat can go stale.
    const stale = priorEnd === null && (waiting === null || waiting > STALE_DAYS);
    const withoutSeat = priorEnd !== null && priorEnd < todaySerial ? todaySerial - priorEnd : null;
    const base = { state: 'activate', since, waiting, priorEnd, withoutSeat, anchor: since ?? 0, sortKey: since ?? 0, stale };
    return latest.link ? { ...base, noLink: false, link: latest.link } : { ...base, noLink: true };
  }

  const end = latest.activated.serial + SEAT_DAYS;
  const left = end - todaySerial;
  // The provider's own "Expired" on the latest row wins over the arithmetic.
  if (left < 0 || latest.status === 'expired') {
    const ago = Math.max(todaySerial - end, 0);
    return { state: 'expired', end, ago, withoutSeat: ago, anchor: end, sortKey: end, stale: false };
  }
  if (left <= REQUEST_LEAD_DAYS) return { state: 'request', end, left, sortKey: end, stale: false };
  return { state: 'ok', end, left, sortKey: end, stale: false };
}

function summarizeSeats({ lines, clientRows, now }) {
  const at = now instanceof Date ? now : new Date(now);
  const today = crSerial(at);
  const index = buildClientIndex(clientRows);

  const groups = new Map();
  for (const l of lines || []) {
    const key = l.slug ? `s:${l.slug}` : l.email ? `e:${l.email}` : `n:${nameKey(l.name)}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(l);
  }

  const people = [];
  for (const [key, rows] of groups.entries()) {
    const latest = rows[rows.length - 1];
    const previous = rows.length > 1 ? [...rows.slice(0, -1)].reverse().find((r) => r.activated.serial) : null;
    const client = latest.slug ? index.get(latest.slug) : null;
    const s = seatState(latest, previous, today);
    const inactive = Boolean(client) && !client.is_active;
    people.push({
      key,
      name: String(client ? client.client_name : latest.name).trim().toUpperCase(),
      matched: Boolean(client),
      inactive,
      rowNumber: latest.rowNumber,
      comment: latest.comment || '',
      ...s,
    });
  }

  const bySort = (a, b) => (a.sortKey - b.sortKey) || a.name.localeCompare(b.name);
  const active = people.filter((p) => !p.inactive);
  const isAction = (p) => ['expired', 'activate', 'request', 'review'].includes(p.state);
  const pick = (state) => active.filter((p) => p.state === state && !p.stale).sort(bySort);

  const expired = pick('expired');
  const activate = pick('activate');
  const request = pick('request');
  const review = pick('review');
  const ok = pick('ok');
  const stale = active.filter((p) => isAction(p) && p.stale).sort(bySort);
  // An inactive client matters only while a seat is still running for them.
  const inactiveLive = people.filter((p) => p.inactive && (p.state === 'ok' || p.state === 'request')).sort(bySort);
  const inactiveDone = people.filter((p) => p.inactive && !(p.state === 'ok' || p.state === 'request'));

  return {
    now: at, today, people, expired, activate, request, review, ok, stale, inactiveLive,
    totals: {
      people: people.length,
      dated: people.filter((p) => p.end !== undefined).length,
      ok: ok.length,
      actions: expired.length + activate.length + request.length + review.length,
      expired: expired.length, activate: activate.length, request: request.length, review: review.length,
      stale: stale.length, inactiveLive: inactiveLive.length, inactiveDone: inactiveDone.length,
      unmatched: people.filter((p) => !p.matched).length,
    },
  };
}

function days(n) {
  return `${n} ${n === 1 ? 'día' : 'días'}`;
}

function whenLeft(left) {
  if (left === 0) return 'hoy';
  if (left === 1) return 'mañana';
  return `en ${days(left)}`;
}

function whenAgo(ago) {
  if (ago === 0) return 'hoy';
  if (ago === 1) return 'ayer';
  return `hace ${days(ago)}`;
}

function tag(p) {
  return p.matched ? '' : ' (sin cliente en el dash)';
}

function priorNote(p, today) {
  if (p.priorEnd === null || p.priorEnd === undefined) return 'nunca tuvo una licencia activa';
  return p.priorEnd < today
    ? `la anterior venció el ${shortDate(p.priorEnd)} (${whenAgo(today - p.priorEnd)})`
    : `la anterior vence el ${shortDate(p.priorEnd)} (${whenLeft(p.priorEnd - today)})`;
}

function noteOf(p) {
  return p.comment ? ` · nota: "${p.comment}"` : '';
}

function seatLine(p, today, opts = {}) {
  return `${seatLineBody(p, today, opts)}${noteOf(p)}`;
}

function seatLineBody(p, today, { links = false } = {}) {
  const who = `• ${p.name}${tag(p)}`;
  if (p.state === 'expired') return `${who} · venció el ${shortDate(p.end)} (${whenAgo(p.ago)}) · sin línea nueva en el sheet`;
  if (p.state === 'request') return `${who} · vence el ${shortDate(p.end)} (${whenLeft(p.left)})`;
  if (p.state === 'ok') return `${who} · vence el ${shortDate(p.end)} (${whenLeft(p.left)})`;
  if (p.state === 'review') return `${who} · ${p.note}`;
  const since = p.since ? `línea creada el ${shortDate(p.since)} (${whenAgo(p.waiting)})` : 'línea sin fecha';
  if (p.noLink) return `${who} · ${since} · el proveedor no ha puesto el link · ${priorNote(p, today)}`;
  const open = links && p.link ? ` · <${p.link}|abrir link>` : '';
  return `${who} · ${since}${open} · ${priorNote(p, today)}`;
}

function actionSections(summary, opts) {
  const { today } = summary;
  const out = [];
  const add = (title, list) => {
    if (!list.length) return;
    out.push('', `\`${title} (${list.length})\``);
    for (const p of list) out.push(seatLine(p, today, opts));
  };
  add('VENCIDAS: PEDIR LÍNEA NUEVA HOY', summary.expired);
  add('LISTAS PARA ACTIVAR', summary.activate);
  add(`VENCEN EN ${REQUEST_LEAD_DAYS} DÍAS O MENOS: PEDIR AL PROVEEDOR`, summary.request);
  add('REVISAR EN EL SHEET', summary.review);
  return out;
}

function sheetFooter(sheetId) {
  return `Cada licencia dura ${SEAT_DAYS} días desde su activación · <https://docs.google.com/spreadsheets/d/${sheetId}/edit|sheet del proveedor>`;
}

// The weekday DM to the person who renews seats. Null when there is nothing
// to do today: a quiet day sends nothing.
function formatSeatDm(summary, sheetId = DEFAULT_SHEET_ID) {
  if (summary.totals.actions === 0) return null;
  const lines = [`\`LICENCIAS SALES NAVIGATOR: PENDIENTES DE HOY (${crDateLabel(summary.now)})\``];
  lines.push(...actionSections(summary, { links: true }));
  lines.push('', sheetFooter(sheetId));
  return lines.join('\n');
}

// The Monday and Thursday channel board: every seat, once. No activation
// links in a channel.
function formatSeatBoard(summary, sheetId = DEFAULT_SHEET_ID) {
  const t = summary.totals;
  if (t.people === 0) return null;
  const { today } = summary;
  const lines = [`\`LICENCIAS SALES NAVIGATOR: ESTADO (${crDateLabel(summary.now)})\``, ''];
  lines.push(`${t.people} ${t.people === 1 ? 'persona' : 'personas'} en el sheet · ${t.ok} al día · ${t.actions} por atender`);
  if (t.actions === 0) lines.push('', 'Nada que pedir ni activar hoy.');
  lines.push(...actionSections(summary, { links: false }));

  lines.push('', `\`AL DÍA (${summary.ok.length})\``);
  if (summary.ok.length) for (const p of summary.ok) lines.push(seatLine(p, today));
  else lines.push('- Ninguna.');

  if (summary.stale.length) {
    lines.push('', `\`LÍNEA SIN ACTIVAR HACE MÁS DE ${STALE_DAYS} DÍAS, NUNCA TUVO LICENCIA: ACTIVAR O DAR DE BAJA (${summary.stale.length})\``);
    for (const p of summary.stale) lines.push(seatLine(p, today));
  }
  if (summary.inactiveLive.length) {
    lines.push('', `\`CLIENTE INACTIVO CON LICENCIA VIGENTE: NO RENOVAR (${summary.inactiveLive.length})\``);
    for (const p of summary.inactiveLive) lines.push(seatLine(p, today));
  }
  lines.push('', sheetFooter(sheetId));
  return lines.join('\n');
}

// Who is past each escalation step today. `channel` and `second` hold every
// seat past the step; `newChannel` and `newSecond` hold the ones no earlier
// run escalated, and a step only fires when its `new` list is not empty.
function seatEscalations(summary, seenKeys = new Set()) {
  // A seat with a note in the sheet is on hold for a known reason (Ron,
  // 2026-12-10): it stays in the daily DM and is not escalated. Deleting the
  // note puts it back.
  const open = summary.people.filter((p) => !p.inactive && !p.stale && !p.comment);
  const onHold = summary.people.filter((p) => !p.inactive && !p.stale && p.comment && (p.state === 'expired' || p.state === 'activate'));
  const channel = open.filter((p) =>
    (p.state === 'expired' && p.ago >= ESCALATE_EXPIRED_DAYS)
    || (p.state === 'activate' && p.waiting !== null && p.waiting >= ESCALATE_UNACTIVATED_DAYS));
  const second = open.filter((p) => (p.state === 'expired' || p.state === 'activate')
    && p.withoutSeat !== null && p.withoutSeat !== undefined && p.withoutSeat >= SECOND_DM_DAYS);
  const keyOf = (step, p) => `${step}|${p.key}|${p.anchor}`;
  const bySort = (a, b) => (a.sortKey - b.sortKey) || a.name.localeCompare(b.name);
  channel.sort(bySort);
  second.sort((a, b) => (b.withoutSeat - a.withoutSeat) || a.name.localeCompare(b.name));
  return {
    onHold,
    channel, second,
    newChannel: channel.filter((p) => !seenKeys.has(keyOf('channel', p))),
    newSecond: second.filter((p) => !seenKeys.has(keyOf('second', p))),
    channelKeys: channel.map((p) => keyOf('channel', p)),
    secondKeys: second.map((p) => keyOf('second', p)),
  };
}

// Step 2: the channel post. `mentions` are Slack user ids.
function formatSeatEscalation(summary, list, mentions = [], sheetId = DEFAULT_SHEET_ID) {
  if (!list.length) return null;
  const tags = mentions.map((id) => `<@${id}>`).join(' ');
  const lines = [`\`LICENCIAS SALES NAVIGATOR: SIN ATENDER (${crDateLabel(summary.now)})\``, ''];
  lines.push(`${tags ? `${tags} ` : ''}${list.length === 1 ? 'esta licencia sigue pendiente' : 'estas licencias siguen pendientes'} después del aviso diario:`);
  for (const p of list) lines.push(seatLine(p, summary.today));
  lines.push('', sheetFooter(sheetId));
  return lines.join('\n');
}

// Step 3: the second DM, clients with no seat for SECOND_DM_DAYS or more.
function formatSeatSecondDm(summary, list, sheetId = DEFAULT_SHEET_ID) {
  if (!list.length) return null;
  const { today } = summary;
  const lines = [`\`LICENCIAS SALES NAVIGATOR: SEGUNDO AVISO (${crDateLabel(summary.now)})\``, ''];
  lines.push(`${list.length === 1 ? 'Este cliente lleva' : 'Estos clientes llevan'} ${SECOND_DM_DAYS} días o más sin licencia:`);
  for (const p of list) {
    const since = `sin licencia desde el ${shortDate(today - p.withoutSeat)} (${whenAgo(p.withoutSeat)})`;
    const next = p.state === 'expired' ? 'falta pedir la línea nueva al proveedor'
      : p.noLink ? 'el proveedor no ha puesto el link'
        : `falta activar${p.link ? ` · <${p.link}|abrir link>` : ''}`;
    lines.push(`• ${p.name}${tag(p)} · ${since} · ${next}${noteOf(p)}`);
  }
  lines.push('', sheetFooter(sheetId));
  return lines.join('\n');
}

// Keys escalated by earlier runs, from the rows this cron logs.
function escalatedKeysFromRows(rows) {
  const seen = new Set();
  for (const row of rows || []) {
    const out = typeof row.output === 'string' ? JSON.parse(row.output) : row.output;
    for (const k of (out && Array.isArray(out.escalated) ? out.escalated : [])) seen.add(String(k));
  }
  return seen;
}

async function readEscalatedKeys(pg) {
  const { rows } = await pg.query(SQL.escalated, [ESCALATION_MEMORY_DAYS]);
  return escalatedKeysFromRows(rows);
}

function countBullets(text) {
  return (String(text).match(/^• /gm) || []).length;
}

// Recipe §4a. `kind` is 'dm', 'board', 'escalation' or 'second'; the last two
// take the number of seats they must list. Returns the broken rules (empty = good).
const POST_HEADERS = {
  dm: /^`LICENCIAS SALES NAVIGATOR: PENDIENTES DE HOY \(/,
  board: /^`LICENCIAS SALES NAVIGATOR: ESTADO \(/,
  escalation: /^`LICENCIAS SALES NAVIGATOR: SIN ATENDER \(/,
  second: /^`LICENCIAS SALES NAVIGATOR: SEGUNDO AVISO \(/,
};
function checkSeatPost(text, summary, kind, listed = null) {
  if (!text) return ['empty text'];
  const t = summary.totals;
  const problems = [];
  const header = POST_HEADERS[kind];
  if (!header) return [`unknown post kind ${kind}`];
  if (!header.test(text)) problems.push('header missing');
  const expected = kind === 'dm' ? t.actions : kind === 'board' ? t.people - t.inactiveDone : listed;
  const bullets = countBullets(text);
  if (bullets !== expected) problems.push(`lines ${bullets} != expected ${expected}`);
  if (kind === 'board' && t.ok + t.actions + t.stale + t.inactiveLive + t.inactiveDone !== t.people) problems.push('sections do not add up to people');
  if (!text.includes(`Cada licencia dura ${SEAT_DAYS} días`)) problems.push('footer missing');
  // Activation links are long opaque tokens; test the words around them only.
  // A note is a person's words and may say anything.
  const words = text.replace(/<https?:\/\/[^|>]+\|/g, '<').replace(/ · nota: "[^"\n]*"$/gm, '');
  if (/undefined|\bnull\b|NaN|\[object Object\]|Invalid Date/.test(words)) problems.push('undefined/null/NaN in text');
  if (/—/.test(words)) problems.push('em dash in text');
  if ((kind === 'board' || kind === 'escalation') && /abrir link/.test(text)) problems.push('activation link in a channel post');
  if (kind === 'escalation' && !/<@[UW][A-Z0-9]+>/.test(text)) problems.push('nobody is tagged');
  return problems;
}

// Recipe §4b: a read that cannot be trusted. Zero seats with a readable
// activation date means the sheet changed shape, not that nobody has a seat.
function checkSeatRead(summary) {
  const problems = [];
  if (summary.totals.people === 0) problems.push('no seat rows read from the sheet');
  else if (summary.totals.dated === 0) problems.push('no row has a readable activation date');
  return problems;
}

// Reads every tab and keeps the ones with the license header row. A sheet with
// no such tab is a broken read and throws.
async function readSeatSheet(sheetsApi, sheetId, now) {
  const today = crSerial(now);
  const meta = await sheetsApi.spreadsheets.get({ spreadsheetId: sheetId, fields: 'sheets.properties.title' });
  const titles = (meta.data.sheets || []).map((s) => s.properties.title);
  const lines = [];
  let tabsRead = 0;
  for (const title of titles) {
    const res = await sheetsApi.spreadsheets.values.get({
      spreadsheetId: sheetId,
      range: `'${title.replace(/'/g, "''")}'!A1:Z2000`,
      valueRenderOption: 'UNFORMATTED_VALUE',
      dateTimeRenderOption: 'SERIAL_NUMBER',
    });
    const parsed = parseSeatRows(res.data.values || [], today, title);
    if (parsed === null) continue;
    tabsRead += 1;
    lines.push(...parsed);
  }
  if (tabsRead === 0) throw new Error(`no tab in the license sheet has the expected header row (tabs: ${titles.join(', ') || 'none'})`);
  return lines;
}

async function readSeatClients(pg) {
  const { rows } = await pg.query(SQL.clients);
  return rows;
}

module.exports = {
  SQL, SEAT_DAYS, REQUEST_LEAD_DAYS, STALE_DAYS, DEFAULT_SHEET_ID,
  ESCALATE_EXPIRED_DAYS, ESCALATE_UNACTIVATED_DAYS, SECOND_DM_DAYS,
  seatEscalations, formatSeatEscalation, formatSeatSecondDm, escalatedKeysFromRows, readEscalatedKeys,
  crSerial, parseSheetDate, linkedinSlug, cleanComment, parseSeatRows, buildClientIndex, seatState,
  summarizeSeats, formatSeatDm, formatSeatBoard, checkSeatPost, checkSeatRead,
  readSeatSheet, readSeatClients,
};
